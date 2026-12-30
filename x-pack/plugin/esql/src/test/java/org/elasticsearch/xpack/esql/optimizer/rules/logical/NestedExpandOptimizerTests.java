/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MergedNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.ValueNestedExpand;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.asLimit;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

/**
 * The logical rules that move other commands past {@code NESTED_EXPAND} or narrow it, and that move it and {@code NESTED_ANY}
 * into the branches of a merge. The index is the one
 * {@link org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests} describes: {@code ne} has {@code id} and a nested
 * {@code items} with {@code sku}, {@code qty} and the {@code geo_point} {@code loc}. The dataset is the {@code ds} of
 * {@link AnalyzerNestedExpandDatasetTests}, whose {@code items} is a list of structs.
 */
public class NestedExpandOptimizerTests extends AbstractLogicalPlanOptimizerTests {
    /** Leaves out the {@code geo_point} child, which the expansion cannot read. */
    private static final String KEEP = " | KEEP id, items.sku, items.qty";

    public NestedExpandOptimizerTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    /**
     * A condition on parent columns holds for every row of a parent, so it filters the parents before they are expanded.
     * {@snippet lang="text" :
     * Project[[id, items.sku, items.qty]]
     * \_Limit[1000[INTEGER],true,false]
     *   \_NestedExpand[items]
     *     \_Limit[1000[INTEGER],false,true]
     *       \_Filter[id{f}#1 == "1"[KEYWORD]]
     *         \_EsRelation[ne]
     * }
     */
    public void testFilterOnParentColumnPushedBelow() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | WHERE id == \"1\"" + KEEP);
        var limit = asLimit(as(plan, Project.class).child(), 1000, true, false);
        var expand = as(limit.child(), NestedExpand.class);
        var local = asLimit(expand.child(), 1000, null, true);
        var filter = as(local.child(), Filter.class);
        assertThat(Expressions.name(as(filter.condition(), Equals.class).left()), equalTo("id"));
        as(filter.child(), EsRelation.class);
    }

    /**
     * A condition on a child column only exists after the expansion. The limit stays above the filter, so nothing copies
     * it below the expansion.
     * {@snippet lang="text" :
     * Project[[id, items.sku, items.qty]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_Filter[items.qty{r}#1 > 1[INTEGER]]
     *     \_NestedExpand[items]
     *       \_EsRelation[ne]
     * }
     */
    public void testFilterOnChildColumnStaysAbove() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | WHERE items.qty > 1" + KEEP);
        var limit = asLimit(as(plan, Project.class).child(), 1000, false);
        var filter = as(limit.child(), Filter.class);
        assertThat(Expressions.name(as(filter.condition(), GreaterThan.class).left()), equalTo("items.qty"));
        var expand = as(filter.child(), NestedExpand.class);
        as(expand.child(), EsRelation.class);
    }

    /**
     * Each side of a conjunction goes where its columns are.
     * {@snippet lang="text" :
     * Project[[id, items.sku, items.qty]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_Filter[items.qty{r}#1 > 1[INTEGER]]
     *     \_NestedExpand[items]
     *       \_Filter[id{f}#2 == "1"[KEYWORD]]
     *         \_EsRelation[ne]
     * }
     */
    public void testConjunctionSplitsAtTheExpansion() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | WHERE id == \"1\" AND items.qty > 1" + KEEP);
        var limit = asLimit(as(plan, Project.class).child(), 1000, false);
        var above = as(limit.child(), Filter.class);
        assertThat(Expressions.name(as(above.condition(), GreaterThan.class).left()), equalTo("items.qty"));
        var expand = as(above.child(), NestedExpand.class);
        var below = as(expand.child(), Filter.class);
        assertThat(Expressions.name(as(below.condition(), Equals.class).left()), equalTo("id"));
        as(below.child(), EsRelation.class);
    }

    /**
     * Each parent gives at least one row, so a limit on the expanded rows also bounds the parents. The copy is local: it stays
     * on the data node with the expansion, which cannot run on the coordinator.
     * {@snippet lang="text" :
     * Project[[id, items.sku, items.qty]]
     * \_Limit[5[INTEGER],true,false]
     *   \_NestedExpand[items]
     *     \_Limit[5[INTEGER],false,true]
     *       \_EsRelation[ne]
     * }
     */
    public void testLimitCopiedBelowAsLocal() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | LIMIT 5" + KEEP);
        var limit = asLimit(as(plan, Project.class).child(), 5, true, false);
        var expand = as(limit.child(), NestedExpand.class);
        var local = asLimit(expand.child(), 5, false, true);
        as(local.child(), EsRelation.class);
    }

    /**
     * A limit after the expansion counts expanded rows, so it does not merge into a smaller limit on the parents before it.
     * {@snippet lang="text" :
     * Project[[id, items.sku, items.qty]]
     * \_Limit[20[INTEGER],true,false]
     *   \_NestedExpand[items]
     *     \_Limit[1[INTEGER],false,false]
     *       \_EsRelation[ne]
     * }
     */
    public void testLimitAfterDoesNotMergeWithLimitBefore() {
        LogicalPlan plan = nestedPlan("FROM ne | LIMIT 1 | NESTED_EXPAND items | LIMIT 20" + KEEP);
        var limit = asLimit(as(plan, Project.class).child(), 20, true);
        var expand = as(limit.child(), AbstractNestedExpand.class);
        var before = asLimit(expand.child(), 1);
        as(before.child(), EsRelation.class);
    }

    public void testPrunesUnreadChildColumns() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | KEEP items.qty");
        var project = as(plan, Project.class);
        var expand = as(asLimit(project.child(), 1000).child(), NestedExpand.class);
        assertThat(names(expand.expanded()), contains("items.qty"));
        assertThat(expand.paths(), contains("qty"));
    }

    /** Without any child column the expansion still repeats each parent once per object, so it stays. */
    public void testPrunesAllChildColumns() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | KEEP id");
        var project = as(plan, Project.class);
        var expand = as(asLimit(project.child(), 1000).child(), NestedExpand.class);
        assertThat(expand.expanded(), empty());
        assertThat(expand.paths(), empty());
    }

    public void testChildOfAnyTypeIsAColumn() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | KEEP items.qty, items.loc");
        var project = as(plan, Project.class);
        var expand = as(asLimit(project.child(), 1000).child(), NestedExpand.class);
        assertThat(names(expand.expanded()), containsInAnyOrder("items.qty", "items.loc"));
    }

    /**
     * A search of a child column stays a search of the child documents, which the operator planned over the expansion runs, so
     * the filter stays directly above the expansion and the search is not a runtime search.
     */
    public void testMatchOnKeywordChildStaysAnIndexSearch() {
        Filter filter = filterAboveExpansion("FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\")" + KEEP);
        Match match = as(filter.condition(), Match.class);
        assertThat(as(match.field(), FieldAttribute.class).name(), equalTo("items.sku"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOnTextChildStaysAnIndexSearch() {
        Filter filter = filterAboveExpansion("FROM ne_text | NESTED_EXPAND items | WHERE MATCH(items.note, \"a\") | KEEP id, items.note");
        Match match = as(filter.condition(), Match.class);
        assertThat(as(match.field(), FieldAttribute.class).name(), equalTo("items.note"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchPhraseOnChildStaysAnIndexSearch() {
        Filter filter = filterAboveExpansion("FROM ne_text | NESTED_EXPAND items | WHERE MATCH_PHRASE(items.note, \"a b\") | KEEP id");
        MatchPhrase match = as(filter.condition(), MatchPhrase.class);
        assertThat(as(match.field(), FieldAttribute.class).name(), equalTo("items.note"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOperatorOnChildStaysAnIndexSearch() {
        Filter filter = filterAboveExpansion("FROM ne_text | NESTED_EXPAND items | WHERE items.note : \"a\" | KEEP id");
        MatchOperator match = as(filter.condition(), MatchOperator.class);
        assertThat(as(match.field(), FieldAttribute.class).name(), equalTo("items.note"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    /** The optimizer removes the rename, so the search names the child itself. */
    public void testMatchOnRenamedChildSearchesTheChild() {
        Filter filter = filterAboveExpansion(
            "FROM ne_text | NESTED_EXPAND items | RENAME items.note AS note | WHERE MATCH(note, \"a\") | KEEP id, note"
        );
        Match match = as(filter.condition(), Match.class);
        assertThat(as(match.field(), FieldAttribute.class).name(), equalTo("items.note"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOnChildInADisjunctionStaysAboveTheExpansion() {
        Filter filter = filterAboveExpansion("FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") OR id == \"1\"" + KEEP);
        List<Match> matches = new ArrayList<>();
        filter.condition().forEachDown(Match.class, matches::add);
        assertThat(matches, hasSize(1));
        assertThat(matches.getFirst().isRuntimeSearch(), is(false));
    }

    /** The parent document is the one the query runs on, so a search of a parent column stays an index search below the expansion. */
    public void testMatchOnParentColumnStaysAnIndexSearchBelowTheExpansion() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | WHERE MATCH(id, \"1\")" + KEEP);
        var limit = asLimit(as(plan, Project.class).child(), 1000, true, false);
        var expand = as(limit.child(), NestedExpand.class);
        var local = asLimit(expand.child(), 1000, null, true);
        Match match = as(as(local.child(), Filter.class).condition(), Match.class);
        assertThat(match.field(), instanceOf(FieldAttribute.class));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    /** The filter reads a column the join adds, so it stays above the join, where the child documents of the rows are not read. */
    public void testSearchOfAChildInAFilterLeftAboveALookupJoinIsRefusedBeforeDispatch() {
        assertThat(
            error(
                "FROM ne | NESTED_EXPAND items | LOOKUP JOIN ne_lookup_rt ON id "
                    + "| WHERE MATCH(items.sku, \"a\") OR items.calc == 1 | KEEP id, items.sku"
            ),
            containsString("only the fields of the NESTED_EXPAND that directly precedes the WHERE can be searched")
        );
    }

    public void testSearchOfAColumnOfAnEarlierExpansionMovesBelowTheLaterExpansion() {
        LogicalPlan plan = nestedPlan("FROM ne | NESTED_EXPAND items | NESTED_EXPAND events | WHERE MATCH(items.sku, \"a\")" + KEEP);
        List<Filter> filters = new ArrayList<>();
        plan.forEachDown(Filter.class, filters::add);
        assertThat(filters, hasSize(1));
        NestedExpand expand = as(filters.get(0).child(), NestedExpand.class);
        assertThat(expand.expanded().stream().anyMatch(column -> column.name().equals("items.sku")), is(true));
    }

    public void testSearchOfAChildInAFilterAboveAnEvalItReadsIsAccepted() {
        nestedPlan("FROM ne | NESTED_EXPAND items | EVAL n = items.qty + 1 | WHERE MATCH(items.sku, \"a\") OR n == 1" + KEEP);
    }

    private Filter filterAboveExpansion(String query) {
        LogicalPlan plan = nestedPlan(query);
        var limit = asLimit(as(plan, Project.class).child(), 1000, false);
        Filter filter = as(limit.child(), Filter.class);
        as(filter.child(), NestedExpand.class);
        return filter;
    }

    /** The filter on a child column keeps the limit from reaching the SORT, so nothing bounds it. */
    public void testUnboundedSortBefore() {
        assertThat(
            error("FROM ne | SORT id | NESTED_EXPAND items | WHERE items.qty > 1" + KEEP),
            containsString(
                "NESTED_EXPAND [NESTED_EXPAND items] cannot yet have an unbounded SORT [SORT id] before it: "
                    + "either move the SORT after it, or add a LIMIT after the SORT"
            )
        );
    }

    /** Only what the command reads is left of the dataset's columns, and the list is always one of them. */
    public void testDatasetKeepsTheListColumn() {
        for (String tail : List.of("KEEP items.sku", "STATS c = COUNT(*) BY items.sku")) {
            LogicalPlan plan = datasetPlan("FROM ds | NESTED_EXPAND items | " + tail);
            DatasetNestedExpand expand = as(expand(plan), DatasetNestedExpand.class);
            assertThat(tail, names(expand.expanded()), contains("items.sku"));
            assertThat(tail, expand.paths(), contains("sku"));
            assertThat(tail, names(relation(plan).output()), contains("items"));
            assertThat(tail, expand.column(), equalTo(relation(plan).output().getFirst()));
        }
    }

    /** Without any element column the expansion still repeats each row once per element, so it stays and reads the list. */
    public void testDatasetKeepsTheListColumnWithoutElementColumns() {
        LogicalPlan plan = datasetPlan("FROM ds | NESTED_EXPAND items | KEEP id");
        assertThat(expand(plan).expanded(), empty());
        assertThat(expand(plan).paths(), empty());
        assertThat(names(relation(plan).output()), contains("id", "items"));

        LogicalPlan count = datasetPlan("FROM ds | NESTED_EXPAND items | STATS c = COUNT(*)");
        assertThat(expand(count).expanded(), empty());
        assertThat(names(relation(count).output()), contains("items"));
    }

    /**
     * The projection a rename leaves below the expansion keeps the list as well.
     * {@snippet lang="text" :
     * Project[[i.sku]]
     * \_Limit[1000[INTEGER],true,false]
     *   \_DatasetNestedExpand[i]
     *     \_Project[[items AS i]]
     *       \_Limit[1000[INTEGER],false,true]
     *         \_ExternalRelation[ds]
     * }
     */
    public void testDatasetKeepsARenamedListColumn() {
        LogicalPlan plan = datasetPlan("FROM ds | RENAME items AS i | NESTED_EXPAND i | KEEP i.sku");
        DatasetNestedExpand expand = as(expand(plan), DatasetNestedExpand.class);
        assertThat(names(expand.expanded()), contains("i.sku"));
        assertThat(names(as(expand.child(), Project.class).output()), contains("i"));
        assertThat(names(relation(plan).output()), contains("items"));
    }

    /**
     * Filters and limits move as they do for an index.
     * {@snippet lang="text" :
     * Project[[id, items.sku]]
     * \_Limit[5[INTEGER],false,false]
     *   \_Filter[items.qty{r}#1 > 1[INTEGER]]
     *     \_DatasetNestedExpand[items]
     *       \_Filter[id{r}#2 == "1"[KEYWORD]]
     *         \_ExternalRelation[ds]
     * }
     */
    public void testDatasetFilterSplitsAtTheExpansion() {
        LogicalPlan plan = datasetPlan(
            "FROM ds | NESTED_EXPAND items | WHERE id == \"1\" AND items.qty > 1 | LIMIT 5 | KEEP id, items.sku"
        );
        var limit = asLimit(as(plan, Project.class).child(), 5, false);
        var above = as(limit.child(), Filter.class);
        assertThat(Expressions.name(as(above.condition(), GreaterThan.class).left()), equalTo("items.qty"));
        var expand = as(above.child(), DatasetNestedExpand.class);
        assertThat(names(expand.expanded()), contains("items.qty", "items.sku"));
        assertThat(expand.paths(), contains("qty", "sku"));
        var below = as(expand.child(), Filter.class);
        assertThat(Expressions.name(as(below.condition(), Equals.class).left()), equalTo("id"));
        assertThat(names(as(below.child(), ExternalRelation.class).output()), contains("id", "items"));
    }

    public void testDatasetLimitCopiedBelowAsLocal() {
        LogicalPlan plan = datasetPlan("FROM ds | NESTED_EXPAND items | LIMIT 5 | KEEP items.sku");
        var limit = asLimit(as(plan, Project.class).child(), 5, true, false);
        var expand = as(limit.child(), DatasetNestedExpand.class);
        assertThat(expand.column().name(), equalTo("items"));
        var local = asLimit(expand.child(), 5, false, true);
        assertThat(names(as(local.child(), ExternalRelation.class).output()), contains("items"));
    }

    /** A limit above is copied, not merged into a smaller one below: each row of that one can give several. */
    public void testDatasetLimitOnBothSides() {
        LogicalPlan plan = datasetPlan("FROM ds | LIMIT 1 | NESTED_EXPAND items | LIMIT 20 | KEEP items.sku");
        var limit = asLimit(as(plan, Project.class).child(), 20, true, false);
        var expand = as(limit.child(), DatasetNestedExpand.class);
        assertThat(as(expand.child(), Limit.class).limit().fold(FoldContext.small()), equalTo(1));
    }

    /** The refusal of datasets is the one error shown for the command, so this asks the check itself. */
    public void testDatasetUnboundedSortBefore() {
        LogicalPlan plan = datasetPlan("FROM ds | SORT id | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 10");
        Failures failures = new Failures();
        plan.collect(OrderBy.class).getFirst().postOptimizationPlanVerification().accept(expand(plan), failures);
        assertThat(
            failures.toString(),
            containsString("NESTED_EXPAND [NESTED_EXPAND items] cannot yet have an unbounded SORT [SORT id] before it")
        );
    }

    /** Refused before a subquery of the query runs. */
    public void testDatasetIsRefused() {
        List<String> tails = new ArrayList<>(
            List.of(
                "",
                " | KEEP id",
                " | STATS c = COUNT(*) BY items.sku",
                " | WHERE id IN (FROM ne_orders | KEEP id)",
                " | LOOKUP JOIN ne_lookup_note ON id"
            )
        );
        if (EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled()) {
            tails.add(" | LEFT OUTER JOIN (FROM ne_orders) ON id");
        }
        for (String tail : tails) {
            LogicalPlan plan = analyzeDataset("FROM ds | NESTED_EXPAND items" + tail);
            VerificationException e = expectThrows(VerificationException.class, () -> optimize(plan));
            assertThat(
                tail,
                e.getMessage(),
                containsString("line 1:11: NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]")
            );
            assertThat(tail, e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
    }

    /** Wherever the command is in the query. */
    public void testDatasetIsRefusedInABranchAndASubquery() {
        List<String> queries = new ArrayList<>(
            List.of(
                "FROM ds | FORK (NESTED_EXPAND items | KEEP id) (WHERE id == \"1\" | KEEP id)",
                "FROM ne_orders | WHERE id IN (FROM ds | NESTED_EXPAND items | KEEP id)"
            )
        );
        if (EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled()) {
            queries.add("FROM ne_orders | LEFT OUTER JOIN (FROM ds | NESTED_EXPAND items | KEEP id) ON id");
        }
        for (String query : queries) {
            LogicalPlan plan = analyzeDataset(query);
            VerificationException e = expectThrows(VerificationException.class, () -> optimize(plan));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND items]"));
        }
    }

    /** The rows of a merge come from its branches, which read their own nested documents, so each branch expands its rows. */
    public void testExpansionAfterForkMovesIntoEveryBranch() {
        LogicalPlan plan = nestedPlan(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id, items.sku, _fork"
        );
        assertThat(names(plan.output()), contains("id", "items.sku", "_fork"));
        assertExpandedInEveryBranch(plan, 2);
    }

    public void testExpansionAfterSubqueryMovesIntoEveryBranch() {
        LogicalPlan plan = nestedPlan("FROM ne, (FROM ne | WHERE id == \"1\") | NESTED_EXPAND items" + KEEP);
        assertThat(names(plan.output()), contains("id", "items.sku", "items.qty"));
        assertExpandedInEveryBranch(plan, 2);
    }

    public void testExpansionMovesPastRenameEvalFilterAndSort() {
        LogicalPlan plan = nestedPlan(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS i | EVAL x = CONCAT(id, \"-\")"
                + " | WHERE x != \"3-\" | SORT x | NESTED_EXPAND i | KEEP x, i.sku"
        );
        assertThat(names(plan.output()), contains("x", "i.sku"));
        assertExpandedInEveryBranch(plan, 2);
    }

    /** A branch without the collection has no objects, so its rows keep null children and only the other branch expands. */
    public void testExpansionAfterAMergeWithABranchWithoutTheCollection() {
        LogicalPlan plan = nestedPlan("FROM ne, (FROM ne_orders) | NESTED_EXPAND items" + KEEP);
        assertThat(names(plan.output()), contains("id", "items.sku", "items.qty"));
        assertThat(plan.collect(AbstractNestedExpand.class), hasSize(1));
        assertThat(plan.collect(AbstractNestedExpand.class).getFirst(), instanceOf(NestedExpand.class));
    }

    public void testExpansionAfterAMergeInsideABranchMovesIntoEveryBranch() {
        LogicalPlan plan = nestedPlan(
            "FROM ne, (FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\")) | NESTED_EXPAND items | KEEP id, items.sku"
        );
        assertThat(names(plan.output()), contains("id", "items.sku"));
        assertThat(plan.collect(AbstractNestedExpand.class), hasSize(3));
        assertThat(plan.collect(AbstractNestedExpand.class), everyItem(instanceOf(NestedExpand.class)));
    }

    /** Each branch filters its own rows with the predicate, so each can run it as a search of its child documents. */
    public void testPredicateAfterForkFiltersEveryBranch() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items, items.sku == \"a\") | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS i | WHERE NESTED_ANY(i.sku == \"a\") | KEEP id",
            "FROM ne, (FROM ne | WHERE id == \"1\") | WHERE NESTED_ANY(items.qty > 1) AND id != \"3\" | KEEP id"
        )) {
            LogicalPlan plan = nestedPlan(query);
            assertThat(query, names(plan.output()), contains("id"));
            assertPredicateInEveryBranch(plan, 2);
            for (LogicalPlan branch : merge(plan).children()) {
                assertThat(query, branch.collect(Filter.class).stream().anyMatch(AbstractNestedPredicate::usedBy), is(true));
            }
        }
    }

    /**
     * The filter on the merged rows moves below the LOOKUP JOIN, whose index has no collection, and then into each branch, which
     * reads its own collection.
     */
    public void testPredicateAfterAMergeAndALookupJoinFiltersEveryBranch() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | LOOKUP JOIN ne_lookup_note ON id"
                + " | WHERE NESTED_ANY(items.qty > 1) | KEEP id, note",
            "FROM ne, (FROM ne | WHERE id == \"1\") | LOOKUP JOIN ne_lookup_note ON id | WHERE NESTED_ANY(items.qty > 1) | KEEP id, note"
        )) {
            LogicalPlan plan = nestedPlan(query);
            assertThat(query, names(plan.output()), contains("id", "note"));
            assertPredicateInEveryBranch(plan, 2);
            for (LogicalPlan branch : merge(plan).children()) {
                assertThat(query, branch.collect(Filter.class).stream().anyMatch(AbstractNestedPredicate::usedBy), is(true));
            }
        }
    }

    public void testPredicateInAnEvalAfterForkMovesIntoEveryBranch() {
        LogicalPlan plan = nestedPlan(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL h = NESTED_ANY(items.qty > 1) | KEEP id, h"
        );
        assertThat(names(plan.output()), contains("id", "h"));
        assertPredicateInEveryBranch(plan, 2);
    }

    /** The branches compute the predicate, and the condition over a column computed after the merge stays above it. */
    public void testPredicateInAConditionOnAComputedColumnMovesIntoEveryBranch() {
        LogicalPlan plan = nestedPlan(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL x = CONCAT(id, \"-\")"
                + " | WHERE NESTED_ANY(items.sku == \"a\") OR x == \"3-\" | KEEP id"
        );
        assertThat(names(plan.output()), contains("id"));
        assertPredicateInEveryBranch(plan, 2);
    }

    /** A branch without the collection has no objects, so the predicate is false for each of its rows. */
    public void testPredicateAfterAMergeWithABranchWithoutTheCollection() {
        LogicalPlan plan = nestedPlan("FROM ne, (FROM ne_orders) | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id");
        assertThat(names(plan.output()), contains("id"));
        assertThat(predicates(plan), hasSize(1));
        assertThat(predicates(plan), everyItem(instanceOf(NestedPredicate.class)));
    }

    /** A branch whose objects lack the searched child has no object that matches the search. */
    public void testFullTextSearchAfterAMergeWithABranchWithoutTheChild() {
        for (String query : List.of(
            "FROM ne_text, (FROM ne) | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | KEEP id",
            "FROM ne_text, (FROM ne) | EVAL h = NESTED_ANY(MATCH_PHRASE(items.note, \"a b\")) | KEEP id, h"
        )) {
            List<LogicalPlan> branches = merge(nestedPlan(query)).children();
            assertThat(query, branches, hasSize(2));
            assertThat(query, predicates(branches.get(0)).getFirst().body(), instanceOf(FullTextFunction.class));
            assertThat(query, predicates(branches.get(1)), hasSize(1));
            assertThat(query, as(predicates(branches.get(1)).getFirst().body(), Literal.class).value(), is(false));
        }
    }

    /**
     * A predicate after a command that keeps each row tied to its document, but selects or repeats rows, is computed in each branch
     * as a column. A condition on it stays above that command.
     */
    public void testPredicateAfterAMergeAndARowSelectingCommandIsComputedInEveryBranch() {
        for (String query : List.of(
            "FROM ne, (FROM ne) | SORT id | LIMIT 10 | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | LIMIT 10 | EVAL h = NESTED_ANY(items.qty > 1) | KEEP id, h",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | LIMIT 10 | WHERE NOT NESTED_ANY(items.qty > 1) | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | MV_EXPAND id | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id"
        )) {
            LogicalPlan plan = nestedPlan(query);
            assertPredicateInEveryBranch(plan, 2);
            for (LogicalPlan branch : merge(plan).children()) {
                assertThat(query, branch.collect(Filter.class).stream().noneMatch(AbstractNestedPredicate::usedBy), is(true));
            }
        }
    }

    /** An expansion repeats the rows, so it cannot move below a LIMIT of the merged rows. */
    /**
     * The rows reach a {@code NESTED_EXPAND} after a {@code LIMIT} on the coordinator, which has no child documents, so it reads the
     * objects from the value of the nested column, which the data node packs.
     * {@snippet lang="text" :
     * ProjectExec[[id, items.sku, items.qty]]
     * \_LimitExec[1000[INTEGER]]
     *   \_NestedExpandExec[items, value=items]
     *     \_LimitExec[10[INTEGER]]
     *       \_ExchangeExec[...]
     *         \_FragmentExec[...]
     * }
     */
    public void testExpansionAfterALimitReadsTheValueOfTheNestedColumn() {
        for (String query : List.of(
            "FROM ne | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "FROM ne | SORT id | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "FROM ne | LIMIT 10 | WHERE id == \"1\" | EVAL n = id | NESTED_EXPAND items" + KEEP,
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "FROM ne, (FROM ne) | SORT id | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "FROM ne | LIMIT 10 | NESTED_EXPAND items | LIMIT 5" + KEEP,
            "FROM ne | LIMIT 10 | NESTED_EXPAND items | LIMIT 10" + KEEP,
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | LIMIT 10 | NESTED_EXPAND items | LIMIT 3" + KEEP
        )) {
            LogicalPlan optimized = optimize(analyze(query, NestedEsField.ESQL_NESTED_VALUE));
            List<ValueNestedExpand> reads = optimized.collect(ValueNestedExpand.class);
            assertThat(query, reads, hasSize(1));
            assertThat(query, reads.getFirst().column().name(), equalTo("items"));
            assertThat(query, names(reads.getFirst().expanded()), hasItem("items.qty"));
            assertThat(query, optimized.collect(NestedExpand.class), empty());
            assertThat(query, optimized.collect(MergedNestedExpand.class), empty());
            NestedExpandExec exec = coordinatorExpansion(optimized);
            assertThat(query, exec.value(), equalTo(reads.getFirst().column()));
        }
    }

    /** A {@code FORK} branch ending in its own {@code LIMIT} reads its rows' objects from their value too. */
    public void testExpansionAfterAForkBranchEndingInALimitReadsTheValueInThatBranch() {
        String query = "FROM ne | FORK (WHERE id == \"1\" | LIMIT 5) (WHERE id == \"2\") | NESTED_EXPAND items" + KEEP;
        LogicalPlan optimized = optimize(analyze(query, NestedEsField.ESQL_NESTED_VALUE));
        MergePlan merge = merge(optimized);
        assertThat(merge.children().get(0).collect(ValueNestedExpand.class), hasSize(1));
        assertThat(merge.children().get(0).collect(NestedExpand.class), empty());
        assertThat(merge.children().get(1).collect(ValueNestedExpand.class), empty());
        assertThat(merge.children().get(1).collect(NestedExpand.class), hasSize(1));
        PhysicalPlan physical = new Mapper().map(new Versioned<>(optimized, NestedEsField.ESQL_NESTED_VALUE));
        List<NestedExpandExec> coordinator = physical.collect(NestedExpandExec.class);
        assertThat(physical.toString(), coordinator, hasSize(1));
        assertThat(coordinator.getFirst().value().name(), equalTo("items"));
    }

    /** Without a coordinator pipeline breaker before it, the expansion reads the child documents on the data node. */
    public void testExpansionWithoutALimitBeforeReadsTheChildDocuments() {
        for (String query : List.of(
            "FROM ne | NESTED_EXPAND items" + KEEP,
            "FROM ne | NESTED_EXPAND items | LIMIT 10" + KEEP,
            "FROM ne | WHERE id == \"1\" | NESTED_EXPAND items | SORT id | LIMIT 3" + KEEP
        )) {
            LogicalPlan optimized = optimize(analyze(query, NestedEsField.ESQL_NESTED_VALUE));
            assertThat(query, optimized.collect(ValueNestedExpand.class), empty());
            assertThat(query, optimized.collect(NestedExpand.class), hasSize(1));
            PhysicalPlan physical = new Mapper().map(new Versioned<>(optimized, NestedEsField.ESQL_NESTED_VALUE));
            assertThat(query, physical.collect(NestedExpandExec.class), empty());
            assertThat(query, physical.collect(FragmentExec.class), hasSize(1));
        }
    }

    /** Where a node can't read the value of a nested column, an expansion after a {@code LIMIT} has nothing to read. */
    public void testExpansionAfterALimitIsRefusedWhereANodeCannotReadTheValue() {
        Map<String, String> queries = Map.of(
            "FROM ne | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "NESTED_EXPAND must run on the data nodes, so it cannot follow [LIMIT 10]",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "NESTED_EXPAND reads each row's nested documents, so it cannot follow [LIMIT 10]",
            "FROM ne, (FROM ne) | SORT id | LIMIT 10 | NESTED_EXPAND items" + KEEP,
            "NESTED_EXPAND reads each row's nested documents, so it cannot follow [SORT id | LIMIT 10]"
        );
        for (Map.Entry<String, String> query : queries.entrySet()) {
            LogicalPlan analyzed = nestedAnalyzer(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE).query(query.getKey());
            VerificationException e = expectThrows(VerificationException.class, () -> {
                LogicalPlan optimized = optimize(analyzed);
                new Mapper().map(new Versioned<>(optimized, DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE));
            });
            assertThat(query.getKey(), e.getMessage(), containsString(query.getValue()));
            assertThat(query.getKey(), e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
    }

    /** A value holds each child as its index maps it, so a child converted from the types of several indices is not read from it. */
    public void testExpansionAfterALimitConvertingAChildIsRefused() {
        String query = "FROM ne_types | LIMIT 10 | NESTED_EXPAND items | EVAL p = TO_LONG(items.v) | KEEP p";
        LogicalPlan optimized = optimize(analyze(query, NestedEsField.ESQL_NESTED_VALUE));
        assertThat(optimized.collect(ValueNestedExpand.class), empty());
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> new Mapper().map(new Versioned<>(optimized, NestedEsField.ESQL_NESTED_VALUE))
        );
        assertThat(e.getMessage(), containsString("NESTED_EXPAND must run on the data nodes, so it cannot follow [LIMIT 10]"));
    }

    /** The objects of a value are no documents, so a full-text search of one of their fields is refused. */
    public void testSearchOfAChildOfAValueReadIsRefused() {
        String query = "FROM ne | LIMIT 10 | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\")" + KEEP;
        VerificationException e = expectThrows(VerificationException.class, () -> analyze(query, NestedEsField.ESQL_NESTED_VALUE));
        assertThat(e.getMessage(), containsString("[MATCH] function cannot be used after LIMIT when it targets an indexed field"));
    }

    /** The one expansion of {@code optimized} once mapped, which runs on the coordinator as no fragment holds it. */
    private static NestedExpandExec coordinatorExpansion(LogicalPlan optimized) {
        PhysicalPlan physical = new Mapper().map(new Versioned<>(optimized, NestedEsField.ESQL_NESTED_VALUE));
        List<NestedExpandExec> expansions = physical.collect(NestedExpandExec.class);
        assertThat(physical.toString(), expansions, hasSize(1));
        return expansions.getFirst();
    }

    public void testLocalOptimizerKeepsAnOrdinaryChild() {
        LogicalPlan local = localPlan(nestedPlan("FROM ne_types | NESTED_EXPAND items | EVAL q = items.small + 1 | WHERE q > 2 | KEEP q"));
        assertThat(fieldNames(local), hasItem("items.small"));
    }

    public void testLocalOptimizerKeepsAChildTheExpansionConverts() {
        LogicalPlan local = localPlan(
            nestedPlan("FROM ne_types | NESTED_EXPAND items | EVAL p = TO_LONG(items.v) + 1 | WHERE p > 2 | KEEP p")
        );
        assertThat(fieldNames(local), hasItem("$$items.v$converted_to$long"));
    }

    public void testLocalOptimizerKeepsAChildNestedAnyReads() {
        assumeTrue("NESTED_ANY needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        LogicalPlan local = localPlan(optimize(analyze("FROM ne | WHERE NESTED_ANY(items.qty > 1) | KEEP id")));
        assertThat(fieldNames(local), hasItem("items.qty"));
    }

    public void testLocalOptimizerKeepsTheNestedParentItReturns() {
        assumeTrue("the nested type needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        for (String query : List.of("FROM ne | KEEP id, items", "FROM ne | EVAL o = items | KEEP id, o")) {
            LogicalPlan local = localPlan(optimize(analyze(query, NestedEsField.ESQL_NESTED_VALUE)));
            List<String> nulled = new ArrayList<>();
            local.forEachExpressionDown(Alias.class, alias -> {
                if (alias.child() instanceof Literal literal && literal.value() == null) {
                    nulled.add(alias.name());
                }
            });
            assertThat(query, nulled, is(empty()));
        }
    }

    /**
     * A data node's stats count neither the parent of nested objects, an object, nor a field of a nested object, which is not
     * extractable from its parent, as a field, so none exists there.
     */
    private static LogicalPlan localPlan(LogicalPlan plan) {
        var stats = new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean exists(FieldAttribute.FieldName field) {
                return field.string().equals("items") == false
                    && field.string().startsWith("items.") == false
                    && field.string().startsWith("$$items.") == false;
            }
        };
        return new LocalLogicalPlanOptimizer(new LocalLogicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), stats))
            .localOptimize(plan);
    }

    private static List<String> fieldNames(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        plan.forEachExpressionDown(FieldAttribute.class, field -> names.add(field.name()));
        return names;
    }

    private LogicalPlan nestedPlan(String query) {
        return optimize(analyze(query));
    }

    private LogicalPlan analyzeDataset(String query) {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        TransportVersion version = minimumVersion.supports(NestedExpand.VERSION) ? minimumVersion : NestedExpand.VERSION;
        return AnalyzerNestedExpandDatasetTests.analyze(query, version);
    }

    /** Verification refuses the plan, so this leaves it out. */
    private LogicalPlan datasetPlan(String query) {
        LogicalPlan analyzed = analyzeDataset(query);
        return new LogicalPlanOptimizer(logicalOptimizerCtx) {
            LogicalPlan withoutVerification() {
                return execute(analyzed);
            }
        }.withoutVerification();
    }

    private static AbstractNestedExpand expand(LogicalPlan plan) {
        return plan.collect(AbstractNestedExpand.class).getFirst();
    }

    private static MergePlan merge(LogicalPlan plan) {
        List<MergePlan> merges = plan.collect(MergePlan.class);
        assertThat(plan.toString(), merges, hasSize(1));
        return merges.getFirst();
    }

    /** Each branch of the one merge of {@code plan} expands its own rows, and nothing above the merge expands. */
    private static void assertExpandedInEveryBranch(LogicalPlan plan, int branches) {
        MergePlan merge = merge(plan);
        assertThat(merge.children(), hasSize(branches));
        for (LogicalPlan branch : merge.children()) {
            assertThat(branch.toString(), branch.collect(NestedExpand.class), hasSize(1));
        }
        assertThat(plan.toString(), plan.collect(AbstractNestedExpand.class), hasSize(branches));
    }

    /** Each branch of the one merge of {@code plan} reads its own rows' nested documents, and nothing above the merge does. */
    private static void assertPredicateInEveryBranch(LogicalPlan plan, int branches) {
        MergePlan merge = merge(plan);
        assertThat(merge.children(), hasSize(branches));
        for (LogicalPlan branch : merge.children()) {
            assertThat(branch.toString(), predicates(branch), hasSize(1));
        }
        assertThat(plan.toString(), predicates(plan), hasSize(branches));
        assertThat(predicates(plan), everyItem(instanceOf(NestedPredicate.class)));
    }

    private static List<AbstractNestedPredicate> predicates(LogicalPlan plan) {
        List<AbstractNestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(AbstractNestedPredicate.class, found::add);
        return found;
    }

    private static ExternalRelation relation(LogicalPlan plan) {
        return plan.collect(ExternalRelation.class).getFirst();
    }

    private String error(String query) {
        LogicalPlan analyzed = analyze(query);
        return expectThrows(VerificationException.class, () -> optimize(analyzed)).getMessage();
    }

    private LogicalPlan analyze(String query) {
        return analyze(query, DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE);
    }

    private LogicalPlan analyze(String query, TransportVersion required) {
        return nestedAnalyzer(minimumVersion.supports(required) ? minimumVersion : required).query(query);
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
