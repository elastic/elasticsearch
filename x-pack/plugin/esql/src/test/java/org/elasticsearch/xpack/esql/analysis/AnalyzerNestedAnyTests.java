/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.BindNestedAny;
import org.elasticsearch.xpack.esql.analysis.rules.MergedNestedReads;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.MergedNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Binding and rejection of {@code NESTED_ANY} during analysis, over the indices {@link AnalyzerNestedExpandTests} describes: nested
 * {@code items} with {@code sku}, {@code qty}, {@code loc} and nested {@code items.parts}, and nested {@code events}.
 */
public class AnalyzerNestedAnyTests extends AnalyzerTestCase {
    public AnalyzerNestedAnyTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /** Every node keeps its input, which is as wide as all the columns below it, so a long chain of commands must not ask for it. */
    public void testNestedFieldReadsOfANodeWithoutNestedAnyDoNotReadItsInput() {
        UnionAllOutputReferencesTests.CountingList output = new UnionAllOutputReferencesTests.CountingList(
            UnionAllOutputReferencesTests.attributes(between(1, 100))
        );
        LogicalPlan relation = UnionAllOutputReferencesTests.relation("a", output);
        Eval eval = new Eval(Source.EMPTY, relation, List.of(new Alias(Source.EMPTY, "x", Literal.TRUE)));
        output.reads = 0;

        assertThat(BindNestedAny.nestedFieldReads(eval), empty());
        assertThat(output.reads, equalTo(0));
    }

    public void testWhereBindsToANestedPredicate() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | WHERE NESTED_ANY(items.sku == \"a\")");
        NestedPredicate predicate = predicate(plan);
        assertThat(predicate.path(), equalTo("items"));
        assertThat(predicate.dataType(), equalTo(DataType.BOOLEAN));
        assertThat(anyUnlowered(plan), is(false));
    }

    public void testEvalBindsToABooleanColumn() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit");
        assertThat(names(plan.output()), contains("id", "hit"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.BOOLEAN));
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testOutputHasNoNestedScope() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | WHERE NESTED_ANY(items.sku == \"a\")");
        assertThat(names(plan.output()), hasItems("id"));
        assertThat(names(plan.output()), everyItem(not(startsWith("$$"))));
        plan.forEachDown(EsRelation.class, relation -> assertThat(names(relation.output()), everyItem(not(startsWith("$$")))));
    }

    public void testDropBeforePredicateIsConsistent() {
        AnalyzerNestedExpandTests.assertConsistent(nestedAnalyzer().query("FROM ne | DROP id | WHERE NESTED_ANY(items.sku == \"a\")"));
    }

    public void testRenameBeforePredicateIsConsistent() {
        AnalyzerNestedExpandTests.assertConsistent(
            nestedAnalyzer().query("FROM ne | RENAME id AS x | WHERE NESTED_ANY(items.sku == \"a\") | KEEP x")
        );
    }

    public void testPredicateInSubqueryIsConsistent() {
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(
            nestedAnalyzer().query("FROM ne, (FROM ne | WHERE NESTED_ANY(items.sku == \"a\"))")
        );
    }

    public void testPredicateInSubqueryNextToIndexWithoutNestedIsConsistent() {
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(
            nestedAnalyzer().query("FROM ne_orders, (FROM ne | WHERE NESTED_ANY(items.sku == \"a\"))")
        );
    }

    public void testPredicateInTwoSubqueriesIsConsistent() {
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(
            nestedAnalyzer().query("FROM (FROM ne | WHERE NESTED_ANY(items.sku == \"a\")), (FROM ne | WHERE NESTED_ANY(items.qty > 1))")
        );
    }

    public void testRenameBeforePredicateInSubqueryIsConsistent() {
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(
            nestedAnalyzer().query("FROM ne, (FROM ne | RENAME id AS x | WHERE NESTED_ANY(items.sku == \"a\") | KEEP x)")
        );
    }

    /** The rows of a merge come from its branches, so a collection after one is read through the children of the branches. */
    public void testPredicateAfterAMerge() {
        for (String query : List.of(
            "FROM ne, (FROM ne | WHERE id == \"1\") | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            "FROM ne, (FROM ne_orders) | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            "FROM ne, (FROM ne_attrs) | WHERE NESTED_ANY(items.sku == \"a\" OR items.attrs.score > 1) | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items, items.sku == \"a\") | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS i | WHERE NESTED_ANY(i.sku == \"a\") | KEEP id"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, names(plan.output()), contains("id"));
            assertThat(query, anyUnlowered(plan), is(false));
        }
    }

    public void testPredicateInAnEvalAfterAMerge() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL h = NESTED_ANY(items.qty > 1) | KEEP id, h"
        );
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.BOOLEAN));
    }

    public void testPredicateAfterAMergeIsCheckedLikeOneOverAnIndex() {
        nestedAnalyzer().error(
            "FROM ne, (FROM ne) | EVAL x = NESTED_ANY(items.qty) | KEEP id, x",
            containsString("first argument of [NESTED_ANY(items.qty)] must be [boolean]")
        );
        nestedAnalyzer().error(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items, items.sku == \"a\", true) | KEEP id",
            containsString("NESTED_ANY takes a predicate, or a collection and a predicate")
        );
        nestedAnalyzer().error(
            "FROM ne, (FROM ne) | WHERE NESTED_ANY(items, items.sku == \"a\", true) | KEEP id",
            containsString("NESTED_ANY takes a predicate, or a collection and a predicate")
        );
    }

    /** A copy of a collection made in the same EVAL as the predicate is the collection the predicate reads. */
    public void testPredicateAfterAMergeReadsACopyMadeInTheSameEval() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id != \"1\")"
                + " | EVAL items = events, hit = NESTED_ANY(items.start > 20) | KEEP id, hit"
        );
        List<MergedNestedPredicate> predicates = new ArrayList<>();
        plan.forEachExpressionDown(MergedNestedPredicate.class, predicates::add);
        assertThat(predicates, hasSize(1));
        assertThat(predicates.getFirst().relativePaths(), contains("start"));
        assertThat(
            predicates.getFirst()
                .branches()
                .stream()
                .map(read -> read instanceof MergedNestedReads.IndexCollection index ? index.path() : read.toString())
                .toList(),
            contains("events", "events")
        );
    }

    public void testExpandedChildAfterAMergeIsOutsideTheScope() {
        for (String query : List.of(
            "FROM ne | NESTED_EXPAND items | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            "FROM ne, (FROM ne) | NESTED_EXPAND items | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | EVAL h = NESTED_ANY(items.qty > 1) | KEEP id"
        )) {
            nestedAnalyzer().error(query, containsString("Field [items.qty] is outside the nested scope"));
        }
        for (String query : List.of(
            "FROM ne | EVAL c = items | NESTED_EXPAND items | WHERE NESTED_ANY(c.qty > 1) | KEEP id",
            "FROM ne, (FROM ne) | EVAL c = items | NESTED_EXPAND items | WHERE NESTED_ANY(c.qty > 1) | KEEP id"
        )) {
            nestedAnalyzer().error(query, containsString("Unknown column [c.qty]"));
        }
    }

    public void testCollectionABranchAlreadyExpandedAfterAMerge() {
        nestedAnalyzer().error(
            "FROM ne | FORK (NESTED_EXPAND items) (WHERE id == \"2\") | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            containsString(
                "NESTED_ANY cannot read [items]: in a branch of the FORK or subquery it is not a nested field of that branch's index rows"
            )
        );
    }

    public void testPredicateAfterAMergeOfChildrenOfDifferentTypes() {
        nestedAnalyzer().error(
            "FROM ne, (FROM ne_qty_keyword) | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            containsString("Column [items.qty] has conflicting data types in subqueries: [long, keyword]")
        );
        LogicalPlan plan = nestedAnalyzer().query("FROM ne, (FROM ne_qty_keyword) | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id");
        assertThat(names(plan.output()), contains("id"));
    }

    /** Subqueries give a child the common type of its types, as they give a column, and each branch reads it as that type. */
    public void testPredicateAfterSubqueriesReadsAChildAsTheCommonType() {
        for (String query : List.of(
            "FROM ne_dates_millis, (FROM ne_dates_nanos) | WHERE NESTED_ANY(items.ts > \"2020-01-01T00:00:00Z\") | KEEP id",
            "FROM ne_dates_nanos, (FROM ne_dates_millis) | WHERE NESTED_ANY(TO_STRING(items.ts) == \"a\") | KEEP id",
            "FROM ne_dates, (FROM ne_dates_millis) | EVAL h = NESTED_ANY(DATE_EXTRACT(\"year\", items.ts) == 2020) | KEEP id, h"
        )) {
            assertBranchesRead(query, DataType.DATE_NANOS);
        }
        assertBranchesRead("FROM ne_counter, (FROM ne) | WHERE NESTED_ANY(items.qty > 1) | KEEP id", DataType.LONG);
    }

    /** A child one index pattern maps as {@code date} and {@code date_nanos} is read after a {@code FORK} as it is without one. */
    public void testPredicateAfterAForkOfADateAndDateNanosChild() {
        assertBranchesRead(
            "FROM ne_dates | FORK (WHERE id == \"1\") (WHERE id == \"2\")"
                + " | WHERE NESTED_ANY(items.ts > \"2020-01-01T00:00:00Z\"::date_nanos) | KEEP id",
            DataType.DATE_NANOS
        );
    }

    private void assertBranchesRead(String query, DataType type) {
        List<MergedNestedPredicate> predicates = new ArrayList<>();
        nestedAnalyzer().query(query).forEachExpressionDown(MergedNestedPredicate.class, predicates::add);
        assertThat(query, predicates, hasSize(1));
        assertThat(query, predicates.getFirst().inputs().stream().map(Attribute::dataType).toList(), contains(type));
        for (MergedNestedReads.BranchCollection branch : predicates.getFirst().branches()) {
            assertThat(query, branch.fields().values().stream().map(Attribute::dataType).toList(), contains(type));
        }
    }

    /** A branch searches a child as the type it maps, so a child read as another type cannot be searched, as over one index pattern. */
    public void testMatchOnAChildReadAsTheCommonTypeIsRejected() {
        for (String query : List.of(
            "FROM ne_dates_millis, (FROM ne_dates_nanos) | WHERE NESTED_ANY(MATCH(items.ts, \"2020-01-01\"))",
            "FROM ne_dates_nanos, (FROM ne_dates_millis) | WHERE NESTED_ANY(MATCH(items.ts, \"2020-01-01\"))"
        )) {
            nestedAnalyzer().error(
                query,
                containsString("NESTED_ANY cannot search [items.ts] with [MATCH]: only a field mapped as one type can be searched")
            );
        }
    }

    /** A {@code FORK} rejects a child its branches give different types, as it rejects a column of different types. */
    public void testPredicateAfterAForkOfChildrenOfDifferentTypes() {
        nestedAnalyzer().error(
            "FROM ne_two | FORK (EVAL items = events) (WHERE id == \"2\") | WHERE NESTED_ANY(items.v IS NOT NULL) | KEEP id",
            containsString("Column [items.v] has conflicting data types in FORK branches: [LONG] and [KEYWORD]")
        );
    }

    public void testChildNamesAreNotColumns() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | KEEP items.sku",
            containsString("Unknown column [items.sku]")
        );
    }

    public void testCollectionFormBindsToANestedPredicate() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL hit = NESTED_ANY(items, true) | KEEP id, hit");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testCollectionFormWithAPredicateOverTheCollection() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | WHERE NESTED_ANY(items, items.sku == \"a\")");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testSeveralCallsOverDifferentCollections() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") AND NESTED_ANY(events.start > 1)");
        List<String> paths = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, p -> paths.add(p.path()));
        assertThat(paths, contains("items", "events"));
    }

    public void testNonBooleanBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL x = NESTED_ANY(items.qty) | KEEP id, x",
            containsString("first argument of [NESTED_ANY(items.qty)] must be [boolean], found value [items.qty] type [long]")
        );
    }

    public void testTwoNestedPathsAreRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\" AND events.start > 1)",
            containsString("NESTED_ANY requires one nested path")
        );
    }

    public void testMoreThanTwoArgumentsAreRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, items.sku == \"a\", true)",
            containsString("NESTED_ANY takes a predicate, or a collection and a predicate")
        );
    }

    public void testInnerNestedAnyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(NESTED_ANY(items.sku == \"a\"))",
            containsString("NESTED_ANY does not allow inner scopes")
        );
    }

    public void testMatchOnAKeywordChildSearchesTheChildField() {
        NestedPredicate predicate = predicate(nestedAnalyzer().query("FROM ne | WHERE NESTED_ANY(MATCH(items.sku, \"a\"))"));
        Match match = as(predicate.body(), Match.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOnATextChildKeepsItsMapping() {
        NestedPredicate predicate = predicate(nestedAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\"))"));
        Match match = as(predicate.body(), Match.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(as(as(match.field(), FieldAttribute.class).field(), TextEsField.class).analyzerName(), equalTo("standard"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchPhraseOnATextChildSearchesTheChildField() {
        NestedPredicate predicate = predicate(nestedAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(MATCH_PHRASE(items.note, \"a b\"))"));
        MatchPhrase match = as(predicate.body(), MatchPhrase.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOperatorOnATextChildSearchesTheChildField() {
        NestedPredicate predicate = predicate(nestedAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(items.note : \"a\")"));
        MatchOperator match = as(predicate.body(), MatchOperator.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testFullTextFunctionIsAcceptedBesideAndInsideBooleanOperators() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_text | WHERE NESTED_ANY((MATCH(items.note, \"a\") OR NOT MATCH(items.note, \"b\")) AND items.note IS NOT NULL)"
        );
        List<Match> matches = new ArrayList<>();
        body(plan).forEachDown(Match.class, matches::add);
        assertThat(matches, hasSize(2));
        assertThat(matches.stream().map(Match::isRuntimeSearch).toList(), contains(false, false));
    }

    public void testFullTextFunctionInTheBodyIsAcceptedWhereverTheNestedAnyIsInWhere() {
        for (String query : List.of(
            "FROM ne_text | WHERE COALESCE(NESTED_ANY(MATCH(items.note, \"a\")), false)",
            "FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) IS NOT NULL",
            "FROM ne_text | WHERE NESTED_ANY(CASE(MATCH(items.note, \"a\"), true, false))",
            "FROM ne_text | MV_EXPAND id | WHERE NESTED_ANY(MATCH(items.note, \"a\"))"
        )) {
            assertThat(query, predicate(nestedAnalyzer().query(query)).body().anyMatch(Match.class::isInstance), is(true));
        }
    }

    public void testFullTextFunctionOutsideTheBodyIsStillCheckedInWhere() {
        nestedAnalyzer().error(
            "FROM ne_text | WHERE COALESCE(MATCH(id, \"a\"), false) AND NESTED_ANY(MATCH(items.note, \"a\"))",
            containsString("[MATCH] function can't be used with COALESCE")
        );
    }

    public void testFullTextFunctionIsAcceptedInEval() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_text | EVAL hit = NESTED_ANY(MATCH(items.note, \"a\")) | KEEP id, hit");
        assertThat(as(body(plan), Match.class).isRuntimeSearch(), is(false));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.BOOLEAN));
    }

    public void testMatchLeavesTheAnalysisOfAnyChildToItsMapping() {
        for (String query : List.of(
            "FROM ne_text | WHERE NESTED_ANY(MATCH(items.legacy, \"a\"))",
            "FROM ne_text | WHERE NESTED_ANY(MATCH(items.gapped, \"a\"))",
            "FROM ne | WHERE NESTED_ANY(MATCH(items.qty, 1))"
        )) {
            Match match = as(body(nestedAnalyzer().query(query)), Match.class);
            assertThat(query, match.isRuntimeSearch(), is(false));
        }
    }

    public void testFullTextFunctionOnAnExpressionOverAChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(MATCH(TO_UPPER(items.sku), \"A\"))",
            containsString("NESTED_ANY can only search a field of the nested objects with [MATCH], not [TO_UPPER(items.sku)]")
        );
    }

    public void testQueryStringInTheBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(QSTR(\"items.sku:a\"))",
            containsString("NESTED_ANY allows MATCH, MATCH_PHRASE and the : operator as its only full-text functions")
        );
    }

    public void testKqlInTheBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(KQL(\"items.sku:a\"))",
            containsString("NESTED_ANY allows MATCH, MATCH_PHRASE and the : operator as its only full-text functions")
        );
    }

    public void testFullTextFunctionOnAParentFieldInTheBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\" AND MATCH(id, \"1\"))",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testFullTextFunctionOutsideTheBodyStillSearchesTheParentField() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE MATCH(id, \"1\") AND NESTED_ANY(MATCH(items.sku, \"a\"))");
        List<Match> matches = new ArrayList<>();
        plan.forEachExpressionDown(Match.class, matches::add);
        assertThat(matches.stream().map(match -> match.field().sourceText()).toList(), contains("id", "items.sku"));
        assertThat(predicate(plan).references().names(), not(hasItem("items.sku")));
    }

    public void testAggregateInTheBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(SUM(items.qty) > 1)",
            containsString("NESTED_ANY takes a predicate; use NESTED for a reduction such as SUM")
        );
    }

    public void testSortIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | SORT NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY is supported in EVAL and WHERE")
        );
    }

    public void testStatsIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | STATS c = COUNT(*) BY hit = NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY is supported in EVAL and WHERE")
        );
    }

    public void testCollectionAndAFieldOfAnotherCollectionAreRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, events.start > 1)",
            containsString("NESTED_ANY cannot read [events.start]: it is a field of [events], not of [items]")
        );
    }

    public void testCollectionThatIsNotTheOwnerOfAFieldIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, items.parts.pn == \"x\")",
            containsString("NESTED_ANY cannot read [items.parts.pn]: it is a field of [items.parts], not of [items]")
        );
    }

    public void testNotNestedCollectionIsRejected() {
        nestedAnalyzer().error("FROM ne | WHERE NESTED_ANY(id, true)", containsString("NESTED_ANY requires a nested collection first"));
    }

    public void testOneNestingLevel() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.parts.pn == \"a\")",
            containsString("NESTED_ANY supports one nesting level")
        );
    }

    /**
     * A collection whose name is under another collection's is not nested in it where no index nests one in the other: here each is
     * a collection of the top-level documents, so the predicate reads one nesting level, whether or not the other is a column.
     */
    public void testCollectionNamedUnderAnotherIndexsCollectionIsOneNestingLevel() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_apart",
            AnalyzerNestedExpandTests.resolution(
                "ne_apart",
                AnalyzerNestedExpandTests.index(
                    "ne_apart_a",
                    IndexMode.STANDARD,
                    AnalyzerNestedExpandTests.field("items", "nested"),
                    AnalyzerNestedExpandTests.field("items.qty", "long")
                ),
                AnalyzerNestedExpandTests.index(
                    "ne_apart_b",
                    IndexMode.STANDARD,
                    AnalyzerNestedExpandTests.field("items", "object"),
                    AnalyzerNestedExpandTests.field("items.sub", "nested"),
                    AnalyzerNestedExpandTests.field("items.sub.v", "keyword")
                )
            )
        );
        for (String query : List.of(
            "FROM ne_apart | WHERE NESTED_ANY(items.sub, items.sub.v == \"x\")",
            "FROM ne_apart | KEEP items.sub | WHERE NESTED_ANY(items.sub, items.sub.v == \"x\")"
        )) {
            assertThat(query, predicate(analyzer.statement(query)).path(), equalTo("items.sub"));
        }
    }

    /**
     * A name that one index maps as a collection of the top-level documents and another nests inside another collection is only a
     * child of that collection, so reading it is a second nesting level.
     */
    public void testCollectionThatAnotherIndexNestsDeeperIsOnlyAChild() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_depth",
            AnalyzerNestedExpandTests.resolution(
                "ne_depth",
                AnalyzerNestedExpandTests.index(
                    "ne_depth_top",
                    IndexMode.STANDARD,
                    AnalyzerNestedExpandTests.field("items", "object"),
                    AnalyzerNestedExpandTests.field("items.sub", "nested"),
                    AnalyzerNestedExpandTests.field("items.sub.v", "keyword")
                ),
                AnalyzerNestedExpandTests.index(
                    "ne_depth_inner",
                    IndexMode.STANDARD,
                    AnalyzerNestedExpandTests.field("items", "nested"),
                    AnalyzerNestedExpandTests.field("items.sub", "nested"),
                    AnalyzerNestedExpandTests.field("items.sub.v", "keyword")
                )
            )
        );
        analyzer.error("FROM ne_depth | WHERE NESTED_ANY(items.sub.v == \"x\")", containsString("NESTED_ANY supports one nesting level"));
        analyzer.error("FROM ne_depth | NESTED_EXPAND items.sub", containsString("NESTED_EXPAND supports one nesting level"));
    }

    public void testParentFieldInTheBodyIsRejected() {
        nestedAnalyzer().error("FROM ne | WHERE NESTED_ANY(items.sku == id)", containsString("Field [id] is outside the nested scope"));
    }

    public void testEvalColumnInTheBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL k = \"a\" | WHERE NESTED_ANY(items.sku == k)",
            containsString("Field [k] is outside the nested scope")
        );
    }

    public void testRenamedColumnInTheBodyIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | RENAME id AS pid | WHERE NESTED_ANY(items.sku == pid)",
            containsString("Field [pid] is outside the nested scope")
        );
    }

    public void testParentFieldInTheCollectionFormIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, items.sku == id)",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testParentFieldBesideAChildFieldIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\" AND id == \"1\")",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testParentFieldThroughAFunctionIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(CONCAT(items.sku, id) == \"a1\")",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testParentFieldInEvalIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL h = NESTED_ANY(items.sku == id) | KEEP id, h",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testParentFieldAloneIsRejected() {
        nestedAnalyzer().error("FROM ne | WHERE NESTED_ANY(id == \"1\")", containsString("Field [id] is outside the nested scope"));
    }

    public void testChildDroppedByKeepIsNotInScope() {
        nestedAnalyzer().error("FROM ne | KEEP id | WHERE NESTED_ANY(items.sku == \"a\")", containsString("Unknown column [items.sku]"));
    }

    public void testPredicateWithoutAnyFieldIsRejected() {
        nestedAnalyzer().error("FROM ne | WHERE NESTED_ANY(true)", containsString("NESTED_ANY requires a mapped nested field"));
    }

    public void testCollectionReadAsAValueIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items IS NOT NULL)",
            containsString("NESTED_ANY requires a predicate over nested fields, not [items]")
        );
    }

    public void testNameUnderTheNestedPathIsNotAChild() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\" AND items.undeclared == \"x\")",
            containsString("Unknown column [items.undeclared]")
        );
    }

    public void testParentColumnBesideTheCallIsNotInTheBody() {
        NestedPredicate predicate = predicate(
            nestedAnalyzer().statement("FROM ne | WHERE id == \"1\" AND NESTED_ANY(items.sku == \"a\") | LIMIT 10")
        );
        assertThat(predicate.inputs(), hasSize(1));
    }

    public void testEvalColumnNamedLikeAChildDoesNotReplaceIt() {
        assertThat(
            predicate(nestedAnalyzer().statement("FROM ne | EVAL items.sku = \"z\" | WHERE NESTED_ANY(items.sku == \"z\")")).path(),
            equalTo("items")
        );
    }

    public void testRenamedColumnNamedLikeAChildDoesNotReplaceIt() {
        assertThat(
            predicate(nestedAnalyzer().statement("FROM ne | RENAME id AS items.sku | WHERE NESTED_ANY(items.sku == \"a\")")).path(),
            equalTo("items")
        );
    }

    public void testEvalColumnNamedLikeAChildDoesNotReplaceItInTheEvalForm() {
        assertThat(
            predicate(nestedAnalyzer().statement("FROM ne | EVAL items.qty = 1 | EVAL h = NESTED_ANY(items.qty > 0) | KEEP id, h")).path(),
            equalTo("items")
        );
    }

    public void testColumnWithAnotherNameDoesNotReplaceTheChild() {
        NestedPredicate predicate = predicate(
            nestedAnalyzer().statement("FROM ne | EVAL sku = \"z\" | WHERE NESTED_ANY(items.sku == \"a\") | LIMIT 10")
        );
        assertThat(predicate.inputs(), hasSize(1));
    }

    public void testSpatialChildIsReadLikeAnyOtherColumn() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | WHERE NESTED_ANY(items.loc IS NOT NULL)");
        assertThat(predicate(plan).inputs().stream().map(Attribute::dataType).toList(), equalTo(List.of(DataType.GEO_POINT)));
    }

    public void testBodyReadsTheChildAsAFieldWithItsMapping() {
        NestedPredicate predicate = predicate(nestedAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(items.title == \"ring\")"));
        assertThat(predicate.body().references(), equalTo(AttributeSet.of(predicate.inputs())));
        FieldAttribute title = as(predicate.inputs().getFirst(), FieldAttribute.class);
        assertThat(title.fieldName().string(), equalTo("items.title"));
        assertThat(title.parentName(), equalTo("items"));
        TextEsField field = as(title.field(), TextEsField.class);
        assertThat(field.analyzerName(), equalTo("english"));
        assertThat(field.positionIncrementGap(), is(50));
    }

    public void testToTextAnalyzerOnAChildIsRejectedLikeOnAnyMappedField() {
        nestedAnalyzer().error(
            "FROM ne_text | WHERE NESTED_ANY(TO_TEXT(items.title, {\"analyzer\": \"standard\"}) == \"x\")",
            containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [items.title]")
        );
    }

    public void testTypeMismatchInTheBodyReportsTheComparison() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku > 5) | KEEP id",
            containsString("first argument of [items.sku > 5] is [keyword] so second argument must also be [keyword] but was [integer]")
        );
    }

    public void testAfterStatsIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | STATS c = COUNT(*) BY id | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY reads each row's nested documents, so it cannot follow [STATS c = COUNT(*) BY id]")
        );
    }

    public void testAfterInlineStatsIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | INLINE STATS c = COUNT(*) BY id | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY reads each row's nested documents, so it cannot follow [INLINE STATS c = COUNT(*) BY id]")
        );
    }

    public void testCollectionOfALookupIndexIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1)",
            containsString(
                "NESTED_ANY cannot read [items.qty] from a LOOKUP JOIN index; that index's documents are not the rows being read, "
                    + "so it cannot follow [LOOKUP JOIN ne_lookup ON id]"
            )
        );
    }

    public void testPredicateAfterAMergeOfABranchReadingALookupIndexIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup ON id) (WHERE true) | WHERE NESTED_ANY(items.qty > 1)",
            containsString(
                "NESTED_ANY cannot read [items.qty] from a LOOKUP JOIN index; that index's documents are not the rows being read, "
                    + "so it cannot follow [LOOKUP JOIN ne_lookup ON id]"
            )
        );
    }

    public void testAssignmentEarlierInTheSameEvalDoesNotReplaceTheChild() {
        assertThat(
            predicate(nestedAnalyzer().statement("FROM ne | EVAL items.sku = \"z\", h = NESTED_ANY(items.sku == \"z\") | KEEP id, h"))
                .path(),
            equalTo("items")
        );
    }

    public void testAssignmentEarlierInTheSameEvalReplacesTheCollection() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items = 1, h = NESTED_ANY(items, true) | KEEP id, h",
            containsString("NESTED_ANY requires a nested collection first, not [items]")
        );
    }

    /** The copy is resolved before the unknown name in the body is reported, and still is the collection. */
    public void testUnknownChildThroughACopyEarlierInTheSameEval() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items = items, h = NESTED_ANY(items, items.nope > 1) | KEEP id, h",
            containsString("Unknown column [items.nope]")
        );
    }

    public void testCollectionWithADottedNameReadAsAValueIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items.sku = items | WHERE NESTED_ANY(items.sku, items.sku IS NOT NULL)",
            containsString("NESTED_ANY requires a predicate over nested fields, not [items.sku]")
        );
    }

    public void testAssignmentLaterInTheSameEvalDoesNotReplaceTheChild() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL h = NESTED_ANY(items.sku == \"a\"), items.sku = \"z\" | KEEP id, h");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testUnrelatedAssignmentEarlierInTheSameEvalDoesNotReplaceTheChild() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL k = 1, h = NESTED_ANY(items.sku == \"a\") | KEEP id, h");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testNamedCollectionOfALookupIndexIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items, true)",
            containsString(
                "NESTED_ANY cannot read [items] from a LOOKUP JOIN index; that index's documents are not the rows being read, "
                    + "so it cannot follow [LOOKUP JOIN ne_lookup ON id]"
            )
        );
    }

    public void testCollectionOfTheDrivingIndexAfterALookupJoin() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | LOOKUP JOIN ne_lookup_note ON id | WHERE NESTED_ANY(items.sku == \"a\")");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testColumnNamedLikeTheCollectionIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items = 1 | WHERE NESTED_ANY(items, items.sku == \"a\")",
            containsString("Unknown column [items.sku]")
        );
    }

    public void testConflictingChildIsAmbiguousLikeAnOrdinaryColumn() {
        nestedAnalyzer().error(
            "FROM ne_types | WHERE NESTED_ANY(items.v == \"a\")",
            containsString(
                "Cannot use field [items.v] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_a], [keyword] in [ne_types_b]"
            )
        );
        nestedAnalyzer().error(
            "FROM ne_types | WHERE NESTED_ANY(items.n > 1)",
            containsString(
                "Cannot use field [items.n] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_b], [short] in [ne_types_a]"
            )
        );
    }

    public void testEveryConflictingChildOfOneNestedAnyIsAmbiguous() {
        nestedAnalyzer().error(
            "FROM ne_types | WHERE NESTED_ANY(items.v == \"a\" AND items.n > 1)",
            allOf(
                containsString("Cannot use field [items.v] due to ambiguities being mapped as [2] incompatible types"),
                containsString("Cannot use field [items.n] due to ambiguities being mapped as [2] incompatible types")
            )
        );
    }

    public void testCastOfConflictingChildReadsEachIndexsType() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) == 1) | KEEP id");
        NestedPredicate predicate = predicate(plan);
        assertThat(predicate.path(), equalTo("items"));
        assertThat(predicate.relativePaths(), equalTo(List.of("v")));
        assertThat(predicate.inputs(), hasSize(1));
        assertThat(predicate.inputs().getFirst(), instanceOf(FieldAttribute.class));
        assertThat(((FieldAttribute) predicate.inputs().getFirst()).field(), instanceOf(UnionTypeEsField.class));
        assertThat(predicate.inputs().getFirst().dataType(), equalTo(DataType.LONG));
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("id")));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(relations.getFirst().output().stream().map(Attribute::name).toList(), everyItem(not(containsString("converted_to"))));
    }

    public void testSameCastOfConflictingChildIsReadOnce() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) > 1 AND TO_LONG(items.v) < 5)");
        assertThat(predicate(plan).inputs(), hasSize(1));
    }

    /** Each index's type of a conflicting child is known only in a branch, so a predicate cannot convert it after a merge. */
    public void testCastOfConflictingChildAfterAMergeIsRefused() {
        for (String query : List.of(
            "FROM ne_types | FORK (WHERE id == \"1\") (WHERE id == \"2\")" + " | WHERE NESTED_ANY(items, TO_LONG(items.v) == 1) | KEEP id",
            "FROM ne_types, (FROM ne_types | WHERE id == \"1\") | WHERE NESTED_ANY(TO_LONG(items.v) == 1) | KEEP id"
        )) {
            nestedAnalyzer().error(
                query,
                containsString(
                    "Cannot use field [items.v] after a FORK or a subquery: the indices map it as different types, and a type "
                        + "conversion of it is not supported there yet"
                )
            );
        }
    }

    public void testCastOfConflictingChildInTheNestedCollectionForm() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne_types | WHERE NESTED_ANY(items, TO_LONG(items.v) == 1)");
        assertThat(predicate(plan).relativePaths(), equalTo(List.of("v")));
    }

    /**
     * A name under a copy of the collection reads the field of the nested objects, an ordinary field attribute named as the index
     * names it, so its errors name that field.
     */
    public void testAChildReadThroughACopyIsTheFieldOfTheIndexAndErrorsQuoteTheQueryName() {
        nestedAnalyzer().error(
            "FROM ne_types | EVAL o = items | WHERE NESTED_ANY(o, o.v == \"a\")",
            containsString(
                "Cannot use field [o.v] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_a], [keyword] in [ne_types_b]"
            )
        );
        LogicalPlan cast = nestedAnalyzer().statement("FROM ne_types | EVAL o = items | WHERE NESTED_ANY(o, TO_LONG(o.v) == 1)");
        assertThat(predicate(cast).path(), equalTo("items"));
        FieldAttribute sku = as(
            predicate(nestedAnalyzer().statement("FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.sku == \"a\")")).inputs().getFirst(),
            FieldAttribute.class
        );
        assertThat(sku.name(), equalTo("items.sku"));
        assertThat(sku.fieldName().string(), equalTo("items.sku"));
        assertFalse(sku.synthetic());
        nestedAnalyzer().error(
            "FROM ne_rt_mix | EVAL o = items | WHERE NESTED_ANY(o, o.calc == 1)",
            containsString("NESTED_ANY cannot read [o.calc]: it is a runtime field in some indices")
        );
    }

    public void testUncastConflictInsideACastedBodyIsStillAmbiguous() {
        nestedAnalyzer().error(
            "FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) == 1 AND items.n > 1)",
            containsString("Cannot use field [items.n] due to ambiguities being mapped as [2] incompatible types")
        );
    }

    public void testDateAndDateNanosChildIsReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_dates | WHERE NESTED_ANY(items.ts > \"2020-01-01T00:00:00Z\"::date_nanos) | KEEP id"
        );
        NestedPredicate predicate = predicate(plan);
        assertThat(predicate.relativePaths(), equalTo(List.of("ts")));
        assertThat(predicate.inputs(), hasSize(1));
        assertThat(((FieldAttribute) predicate.inputs().getFirst()).field(), instanceOf(UnionTypeEsField.class));
        assertThat(predicate.inputs().getFirst().dataType(), equalTo(DataType.DATE_NANOS));
    }

    /**
     * Each index searches the child as the type it maps, so the {@code date} index cannot take the {@code date_nanos} search the
     * union would give it. Analysis rejects it rather than leaving that shard to fail.
     */
    public void testMatchOnDateAndDateNanosChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_dates | WHERE NESTED_ANY(MATCH(items.ts, \"2020-01-01\"))",
            containsString("NESTED_ANY cannot search [items.ts] with [MATCH]: only a field mapped as one type can be searched")
        );
    }

    public void testOtherFormsOfADateAndDateNanosChildCanBeRead() {
        NestedPredicate predicate = predicate(
            nestedAnalyzer().query("FROM ne_dates | WHERE NESTED_ANY(MATCH(items.ts.raw, \"2020\") AND items.ts.alt IS NOT NULL)")
        );
        assertThat(predicate.relativePaths(), containsInAnyOrder("ts.raw", "ts.alt"));
        assertThat(
            predicate.inputs().stream().map(Attribute::dataType).toList(),
            containsInAnyOrder(DataType.KEYWORD, DataType.DATE_NANOS)
        );
    }

    public void testDateAndKeywordChildIsAmbiguousLikeAnOrdinaryColumn() {
        nestedAnalyzer().error(
            "FROM ne_dates_keyword | WHERE NESTED_ANY(items.ts IS NOT NULL)",
            containsString(
                "Cannot use field [items.ts] due to ambiguities being mapped as [2] incompatible types: "
                    + "[datetime] in [ne_dates_keyword_a], [keyword] in [ne_dates_keyword_b]"
            )
        );
    }

    public void testSmallNumericChildIsWidenedLikeAnOrdinaryColumn() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne_types | WHERE NESTED_ANY(items.small > 1)");
        assertThat(predicate(plan).inputs().stream().map(Attribute::dataType).toList(), equalTo(List.of(DataType.INTEGER)));
    }

    public void testIndicesDisagreeingOnTheNestedPathAreRejected() {
        nestedAnalyzer().error(
            "FROM ne_conflict | WHERE NESTED_ANY(items.sub.v == \"a\")",
            containsString(
                "Cannot use field [items.sub.v]: it is a field of nested [items.sub] in [ne_conflict_nested] "
                    + "and of nested [items] in [ne_conflict_object]"
            )
        );
    }

    public void testRuntimeFieldUnderThePathIsOutsideTheNestedScope() {
        nestedAnalyzer().error(
            "FROM ne_rt | WHERE NESTED_ANY(items.calc == 1)",
            containsString("Field [items.calc] is outside the nested scope")
        );
    }

    public void testNameThatIsARuntimeFieldInSomeIndicesIsRejected() {
        for (String query : List.of(
            "FROM ne_rt_mix | WHERE NESTED_ANY(items.calc == 1) | KEEP id",
            "FROM ne_rt_mix | EVAL hit = NESTED_ANY(items.calc == 1) | KEEP id, hit",
            "FROM ne_rt_mix | WHERE NESTED_ANY(items.calc IS NULL) | KEEP id",
            "FROM ne_rt_mix | WHERE NESTED_ANY(NOT (items.calc > 1)) | KEEP id",
            "FROM ne_rt_mix | WHERE NESTED_ANY(items.calc > 1 AND items.calc < 5) | KEEP id",
            "FROM ne_rt_mix | WHERE NESTED_ANY(items.calc == 1 AND items.sku == \"a\") | KEEP id",
            "FROM ne_rt_types | WHERE NESTED_ANY(items.calc == \"a\") | KEEP id",
            "FROM ne_rt_cast | WHERE NESTED_ANY(TO_LONG(items.calc) == 1) | KEEP id",
            "FROM ne_rt_cast | WHERE NESTED_ANY(TO_STRING(items.calc) == \"1\") | KEEP id"
        )) {
            nestedAnalyzer().error(query, containsString("NESTED_ANY cannot read [items.calc]: it is a runtime field in some indices"));
        }
    }

    public void testNameThatIsARuntimeFieldInSomeIndicesIsRejectedAfterItsColumnIsDroppedOrRenamed() {
        for (String query : List.of(
            "FROM ne_rt_mix | DROP items.calc | WHERE NESTED_ANY(items.calc IS NULL) | KEEP id",
            "FROM ne_rt_mix | DROP items.calc | WHERE NESTED_ANY(items.calc == 1) | KEEP id",
            "FROM ne_rt_mix | RENAME items.calc AS c | WHERE NESTED_ANY(items.calc == 1) | KEEP id"
        )) {
            nestedAnalyzer().error(
                query,
                containsString(
                    "NESTED_ANY cannot read [items.calc]: it is a runtime field in some indices; "
                        + "exclude those indices to read the nested field"
                )
            );
        }
    }

    public void testRuntimeFieldOfALookupIndexDoesNotRejectTheChildOfTheSameName() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | LOOKUP JOIN ne_lookup_rt ON id | DROP items.qty | WHERE NESTED_ANY(items.qty > 1)"
        );
        assertThat(predicate(plan).relativePaths(), equalTo(List.of("qty")));
    }

    public void testTwoNamesThatAreRuntimeFieldsInSomeIndicesAreRejected() {
        nestedAnalyzer().error(
            "FROM ne_rt_cross | WHERE NESTED_ANY(items.a == 1 AND items.b == 2) | KEEP id",
            containsString("NESTED_ANY cannot read [items.a]: it is a runtime field in some indices")
        );
    }

    public void testChildBesideANameThatIsARuntimeFieldInSomeIndicesIsRead() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_mix | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id");
        assertThat(predicate(plan).relativePaths(), equalTo(List.of("sku")));
        List<Or> disjunctions = new ArrayList<>();
        plan.forEachExpressionDown(Or.class, disjunctions::add);
        assertThat(disjunctions, is(empty()));
    }

    public void testChildNameLoadedFromTheParentDoesNotReplaceTheChildInsideNestedAny() {
        for (String mode : List.of("load", "load_all")) {
            LogicalPlan plan = nestedAnalyzer().statement(
                "SET unmapped_fields=\"" + mode + "\"; FROM ne | EVAL e = items.sku | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id"
            );
            assertThat(mode, predicate(plan).path(), equalTo("items"));
            assertThat(mode, predicate(plan).relativePaths(), equalTo(List.of("sku")));
        }
    }

    public void testAChildInsideNestedAnyIsNoUnmappedFieldToLoadOrNullify() {
        for (String mode : List.of("load", "load_all", "nullify")) {
            LogicalPlan plan = nestedAnalyzer().statement(
                "SET unmapped_fields=\"" + mode + "\"; FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id"
            );
            assertThat(mode, predicate(plan).relativePaths(), equalTo(List.of("sku")));
            plan.forEachDown(node -> assertThat(mode, names(node.output()), not(hasItem("items.sku"))));
        }
    }

    public void testChildNameLoadedFromTheParentAndDroppedIsRead() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL e = items.sku | DROP items.sku | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id"
        );
        assertThat(predicate(plan).relativePaths(), equalTo(List.of("sku")));
    }

    public void testAMemberThatIsARuntimeFieldInSomeIndicesIsRejectedWhateverTheColumnsAreCalled() {
        nestedAnalyzer().error(
            "FROM ne_rt_mix | EVAL items.calc = 1 | WHERE NESTED_ANY(items.calc == 1)",
            containsString("NESTED_ANY cannot read [items.calc]: it is a runtime field in some indices")
        );
    }

    public void testRuntimeFieldOfAnInSubqueryIndexDoesNotRejectTheChild() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | WHERE id IN (FROM ne_rt_qty | KEEP id) | WHERE NESTED_ANY(items.qty > 0) | KEEP id"
        );
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testRuntimeFieldOfTheMainIndexIsRejectedNextToAnInSubquery() {
        nestedAnalyzer().error(
            "FROM ne_rt_qty_mix | WHERE id IN (FROM ne | KEEP id) | WHERE NESTED_ANY(items.qty > 0)",
            containsString("NESTED_ANY cannot read [items.qty]: it is a runtime field in some indices")
        );
    }

    public void testNodeWithoutTheNestedTypeIsRejected() {
        nestedAnalyzer(TransportVersionUtils.randomVersionNotSupporting(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE)).error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY requires all nodes to support the nested type")
        );
    }

    public void testUndeclaredNameInsideTheBodyIsNotInScope() {
        nestedAnalyzer().statementError(
            "SET unmapped_fields=\"load\"; FROM ne | WHERE NESTED_ANY(items.undeclared == \"a\")",
            containsString("Field [items.undeclared] is outside the nested scope")
        );
    }

    public void testNullifiedUndeclaredNameInsideTheBodyIsNotInScope() {
        nestedAnalyzer().statementError(
            "SET unmapped_fields=\"nullify\"; FROM ne | WHERE NESTED_ANY(items.undeclared == \"a\")",
            containsString("Field [items.undeclared] is outside the nested scope")
        );
    }

    public void testLoadAllUndeclaredNameInsideTheBodyIsNotInScope() {
        nestedAnalyzer().statementError(
            "SET unmapped_fields=\"load_all\"; FROM ne | WHERE NESTED_ANY(items.undeclared == \"a\")",
            containsString("Field [items.undeclared] is outside the nested scope")
        );
    }

    public void testUndeclaredNameOutsideTheCallStillLoadsFromTheParent() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL u = items.undeclared | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id, u"
        );
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(relations, hasSize(1));
        assertThat(names(relations.getFirst().output()), hasItem("items.undeclared"));
    }

    public void testUndeclaredNameOutsideTheCallIsStillNullified() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"nullify\"; FROM ne | EVAL u = items.undeclared | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id, u"
        );
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(relations, hasSize(1));
        List<Attribute> nullified = relations.getFirst().output().stream().filter(a -> a.name().equals("items.undeclared")).toList();
        assertThat(nullified, hasSize(1));
        assertThat(nullified.getFirst().dataType(), equalTo(DataType.NULL));
    }

    public void testChildNameOutsideTheCallStaysUnknown() {
        nestedAnalyzer().error(
            "FROM ne | EVAL u = items.sku | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("Unknown column [items.sku]")
        );
    }

    private TestAnalyzer nestedAnalyzer() {
        return nestedAnalyzer(minimumVersionAtLeast(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE));
    }

    private static TestAnalyzer nestedAnalyzer(TransportVersion minimumVersion) {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersion);
    }

    private static Expression body(LogicalPlan plan) {
        return predicate(plan).body();
    }

    private static NestedPredicate predicate(LogicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        assertThat(found, not(empty()));
        return found.getFirst();
    }

    private static boolean anyUnlowered(LogicalPlan plan) {
        List<NestedAny> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedAny.class, found::add);
        return found.isEmpty() == false;
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }
}
