/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain.Step;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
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
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

/**
 * The logical rules that move other commands past {@code NESTED_EXPAND} or narrow it. The index is the one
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
        var expand = as(limit.child(), NestedExpand.class);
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

    /** An unbounded sort before a dataset's expansion is refused by the sort's own check, which this asks directly. */
    public void testDatasetUnboundedSortBefore() {
        LogicalPlan plan = datasetPlan("FROM ds | SORT id | NESTED_EXPAND items | WHERE items.qty > 1 | LIMIT 10");
        Failures failures = new Failures();
        plan.collect(OrderBy.class).getFirst().postOptimizationPlanVerification().accept(expand(plan), failures);
        assertThat(
            failures.toString(),
            containsString("NESTED_EXPAND [NESTED_EXPAND items] cannot yet have an unbounded SORT [SORT id] before it")
        );
    }

    /** The coordinator accepts a dataset expansion with any command after it, and keeps it for the node that reads the dataset. */
    public void testDatasetIsAccepted() {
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
            LogicalPlan plan = optimize(analyzeDataset("FROM ds | NESTED_EXPAND items" + tail));
            assertThat(tail, plan.collect(DatasetNestedExpand.class), hasSize(1));
        }
    }

    /** Wherever the command is in the query. */
    public void testDatasetIsAcceptedInABranchAndASubquery() {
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
            LogicalPlan plan = optimize(analyzeDataset(query));
            assertThat(query, plan.collect(DatasetNestedExpand.class), hasSize(1));
        }
    }

    /**
     * With {@code LIMIT 0} before it, the expansion of an index's nested field or of a dataset's list has no rows to read.
     * It goes with its input, as it could not run on the coordinator.
     */
    public void testNoRowsBeforeTheExpansion() {
        List<LogicalPlan> plans = new ArrayList<>();
        plans.add(nestedPlan("FROM ne | LIMIT 0 | NESTED_EXPAND items | KEEP id, items.sku"));
        if (EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled()) {
            plans.add(optimize(analyzeDataset("FROM ds | LIMIT 0 | NESTED_EXPAND items | KEEP id, items.sku")));
        }
        for (LogicalPlan plan : plans) {
            assertThat(plan.collect(AbstractNestedExpand.class), empty());
            assertThat(plan.collect(LocalRelation.class), hasSize(1));
            assertThat(names(plan.output()), contains("id", "items.sku"));
        }
    }

    /**
     * Every row of {@code ds} gives at least one row, so an aggregate that only sees the set of parent values gets the same
     * answer without the expansion. The plan is then the one of the query without it, and the coordinator accepts it.
     */
    public void testDatasetExpansionUnderSetAggregateIsRemoved() {
        for (String tail : List.of(
            "STATS MIN(id), MAX(id)",
            "STATS m = MAX(id) BY k = LENGTH(id)",
            "STATS COUNT_DISTINCT(id), VALUES(id)",
            "STATS BY id",
            "WHERE id == \"1\" | STATS MIN(id)",
            "EVAL k = CONCAT(id, \"x\") | STATS MIN(k)",
            "DISSECT id \"%{a}-%{b}\" | STATS MIN(a), MAX(b)"
        )) {
            assertRemoved("FROM ds | NESTED_EXPAND items | " + tail, "FROM ds | " + tail);
        }
        // The child column the projection keeps is pruned, and then the expansion goes
        assertRemoved(
            "FROM ds | NESTED_EXPAND items | KEEP id, items.qty | EVAL k = LENGTH(id) | STATS MIN(k)",
            "FROM ds | KEEP id | EVAL k = LENGTH(id) | STATS MIN(k)"
        );
    }

    /** An index's expansion stays under the same aggregates, so plans over an index do not change. */
    public void testIndexExpansionUnderSetAggregateStays() {
        for (String tail : List.of("STATS MIN(id), MAX(id)", "STATS c = COUNT_DISTINCT(id) BY id")) {
            assertThat(tail, nestedPlan("FROM ne | NESTED_EXPAND items | " + tail).collect(NestedExpand.class), hasSize(1));
        }
    }

    /**
     * A count, sum or average sees how often each parent row repeats, a child column only exists after the expansion, and
     * {@code CATEGORIZE} builds its categories from every row it sees.
     */
    public void testExpansionStaysWhenTheAggregateCanTell() {
        for (String tail : List.of(
            "STATS COUNT(*)",
            "STATS MIN(id), COUNT(*)",
            "STATS COUNT(id)",
            "STATS SUM(LENGTH(id))",
            "STATS AVG(LENGTH(id))",
            "STATS MAX(items.qty)",
            "STATS MAX(id) BY items.sku",
            "STATS MIN(id) WHERE items.qty > 1",
            "WHERE items.qty > 1 | STATS MIN(id)",
            "EVAL q = items.qty + LENGTH(id) | STATS MAX(q)",
            "EVAL k = CONCAT(id, items.sku) | STATS MIN(id) BY k",
            "LIMIT 10 | STATS MIN(id)",
            "STATS MIN(id) BY CATEGORIZE(id)"
        )) {
            assertThat(tail, datasetPlan("FROM ds | NESTED_EXPAND items | " + tail).collect(DatasetNestedExpand.class), hasSize(1));
        }
    }

    /** A sampled aggregate keeps the expansion: each copy of a row is sampled on its own. */
    public void testExpansionStaysUnderASampledAggregate() {
        LogicalPlan analyzed = analyzeDataset("FROM ds | NESTED_EXPAND items | STATS MIN(id)");
        PruneNestedExpandUnderSetAggregate rule = new PruneNestedExpandUnderSetAggregate();
        assertThat(rule.apply(analyzed).collect(DatasetNestedExpand.class), empty());
        LogicalPlan sampled = analyzed.transformUp(
            Aggregate.class,
            a -> new SampledAggregate(
                a.source(),
                a.child(),
                a.groupings(),
                a.aggregates(),
                a.aggregates(),
                new Literal(Source.EMPTY, 0.5, DataType.DOUBLE)
            )
        );
        assertThat(rule.apply(sampled).collect(DatasetNestedExpand.class), hasSize(1));
    }

    /** The rule follows what each step answers to {@link Step#sameOnRepeatedRows}, not the step's other answers. */
    public void testRuleFollowsWhetherTheStepIsTheSameOnRepeatedRows() {
        LogicalPlan limited = analyzeDataset("FROM ds | NESTED_EXPAND items | LIMIT 10 | STATS MIN(id)");
        assertThat(new PruneNestedExpandUnderSetAggregate().apply(limited).collect(DatasetNestedExpand.class), hasSize(1));
        PruneNestedExpandUnderSetAggregate limitAsEachRow = new PruneNestedExpandUnderSetAggregate(
            p -> p instanceof Limit ? new Step.EachRow() : DatasetExpansionChain.step(p)
        );
        assertThat(limitAsEachRow.apply(limited).collect(DatasetNestedExpand.class), empty());

        LogicalPlan filtered = analyzeDataset("FROM ds | NESTED_EXPAND items | WHERE id == \"1\" | STATS MIN(id)");
        assertThat(new PruneNestedExpandUnderSetAggregate().apply(filtered).collect(DatasetNestedExpand.class), empty());
        PruneNestedExpandUnderSetAggregate filterAsOther = new PruneNestedExpandUnderSetAggregate(
            p -> p instanceof Filter ? new Step.Other() : DatasetExpansionChain.step(p)
        );
        assertThat(filterAsOther.apply(filtered).collect(DatasetNestedExpand.class), hasSize(1));
    }

    /** Each kind of step answers on its own whether it does the same to every copy of a row. */
    public void testWhichStepsAreTheSameOnRepeatedRows() {
        assertTrue(new Step.PassesColumn(List.of()).sameOnRepeatedRows());
        assertTrue(new Step.EachRow().sameOnRepeatedRows());
        assertTrue(new Step.DropsRows().sameOnRepeatedRows());
        assertFalse(new Step.KeepsFirst(1).sameOnRepeatedRows());
        assertFalse(new Step.Dataset(List.of(), List.of(), Map.of()).sameOnRepeatedRows());
        assertFalse(new Step.AnotherExpansion("items").sameOnRepeatedRows());
        assertFalse(new Step.ThroughView("v").sameOnRepeatedRows());
        assertFalse(new Step.Other().sameOnRepeatedRows());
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
        LogicalPlan local = localPlan(optimize(analyze("FROM ne | WHERE NESTED_ANY(items.qty > 1) | KEEP id", NestedPredicate.VERSION)));
        assertThat(fieldNames(local), hasItem("items.qty"));
    }

    /** A data node's stats count a field of a nested object as not extractable from its parent, so none exists there. */
    private static LogicalPlan localPlan(LogicalPlan plan) {
        var stats = new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean exists(FieldAttribute.FieldName field) {
                return field.string().startsWith("items.") == false && field.string().startsWith("$$items.") == false;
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

    private void assertRemoved(String query, String withoutTheExpansion) {
        LogicalPlan expanded = optimize(analyzeDataset(query));
        assertThat(query, expanded.collect(AbstractNestedExpand.class), empty());
        assertThat(query, fullWithoutIds(expanded), equalTo(fullWithoutIds(optimize(analyzeDataset(withoutTheExpansion)))));
    }

    /** The whole plan, without the ids two analyses of a query give its attributes. */
    private static String fullWithoutIds(LogicalPlan plan) {
        return plan.toString(Node.NodeStringFormat.FULL).replaceAll("#\\d+", "#");
    }

    private LogicalPlan analyzeDataset(String query) {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        TransportVersion version = minimumVersion.supports(DatasetNestedExpand.VERSION) ? minimumVersion : DatasetNestedExpand.VERSION;
        return AnalyzerNestedExpandDatasetTests.analyze(query, version);
    }

    /** Verification refuses the plan, so this leaves it out. */
    private LogicalPlan datasetPlan(String query) {
        return optimizeWithoutVerification(logicalOptimizerCtx, analyzeDataset(query));
    }

    private static AbstractNestedExpand expand(LogicalPlan plan) {
        return plan.collect(AbstractNestedExpand.class).getFirst();
    }

    private static ExternalRelation relation(LogicalPlan plan) {
        return plan.collect(ExternalRelation.class).getFirst();
    }

    private String error(String query) {
        LogicalPlan analyzed = analyze(query);
        return expectThrows(VerificationException.class, () -> optimize(analyzed)).getMessage();
    }

    private LogicalPlan analyze(String query) {
        return analyze(query, NestedExpand.VERSION);
    }

    private LogicalPlan analyze(String query, TransportVersion required) {
        return nestedAnalyzer(minimumVersion.supports(required) ? minimumVersion : required).query(query);
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
