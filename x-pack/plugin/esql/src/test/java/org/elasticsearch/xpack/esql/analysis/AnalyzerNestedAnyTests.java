/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.contains;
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
import static org.hamcrest.Matchers.notNullValue;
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

    public void testWhereBindsToANestedPredicate() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE NESTED_ANY(items.sku == \"a\")");
        NestedPredicate predicate = predicate(plan);
        assertThat(predicate.path(), equalTo("items"));
        assertThat(predicate.dataType(), equalTo(DataType.BOOLEAN));
        assertThat(anyUnlowered(plan), is(false));
    }

    public void testEvalBindsToABooleanColumn() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit");
        assertThat(names(plan.output()), contains("id", "hit"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.BOOLEAN));
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testOutputHasNoNestedScope() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE NESTED_ANY(items.sku == \"a\")");
        assertThat(names(plan.output()), hasItems("id"));
        assertThat(names(plan.output()), everyItem(not(startsWith(NestedScopeField.PREFIX))));
        plan.forEachDown(
            EsRelation.class,
            relation -> assertThat(names(relation.output()), everyItem(not(startsWith(NestedScopeField.PREFIX))))
        );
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

    /** A union's output holds the nested schema as reference attributes, which the predicate does not read. */
    public void testPredicateAfterSubqueryIsRejected() {
        nestedAnalyzer().error(
            "FROM ne, (FROM ne | WHERE id == \"1\") | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("Unknown column [items.sku]")
        );
        nestedAnalyzer().error(
            "FROM ne, (FROM ne_orders) | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("Unknown column [items.sku]")
        );
    }

    public void testChildNamesAreNotColumns() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | KEEP items.sku",
            containsString("Unknown column [items.sku]")
        );
    }

    public void testCollectionFormBindsToANestedPredicate() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | EVAL hit = NESTED_ANY(items, true) | KEEP id, hit");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testCollectionFormWithAPredicateOverTheCollection() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE NESTED_ANY(items, items.sku == \"a\")");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testSeveralCallsOverDifferentCollections() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") AND NESTED_ANY(events.start > 1)");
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
        NestedPredicate predicate = predicate(fullTextAnalyzer().query("FROM ne | WHERE NESTED_ANY(MATCH(items.sku, \"a\"))"));
        Match match = as(predicate.body(), Match.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOnATextChildKeepsItsMapping() {
        NestedPredicate predicate = predicate(fullTextAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\"))"));
        Match match = as(predicate.body(), Match.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(as(as(match.field(), FieldAttribute.class).field(), TextEsField.class).analyzerName(), equalTo("standard"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchPhraseOnATextChildSearchesTheChildField() {
        NestedPredicate predicate = predicate(
            fullTextAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(MATCH_PHRASE(items.note, \"a b\"))")
        );
        MatchPhrase match = as(predicate.body(), MatchPhrase.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testMatchOperatorOnATextChildSearchesTheChildField() {
        NestedPredicate predicate = predicate(fullTextAnalyzer().query("FROM ne_text | WHERE NESTED_ANY(items.note : \"a\")"));
        MatchOperator match = as(predicate.body(), MatchOperator.class);
        assertThat(predicate.inputs(), contains(match.field()));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testFullTextFunctionIsAcceptedBesideAndInsideBooleanOperators() {
        LogicalPlan plan = fullTextAnalyzer().query(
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
            assertThat(query, predicate(fullTextAnalyzer().query(query)).body().anyMatch(Match.class::isInstance), is(true));
        }
    }

    public void testFullTextFunctionOutsideTheBodyIsStillCheckedInWhere() {
        fullTextAnalyzer().error(
            "FROM ne_text | WHERE COALESCE(MATCH(id, \"a\"), false) AND NESTED_ANY(MATCH(items.note, \"a\"))",
            containsString("[MATCH] function can't be used with COALESCE")
        );
    }

    public void testFullTextFunctionIsAcceptedInEval() {
        LogicalPlan plan = fullTextAnalyzer().query("FROM ne_text | EVAL hit = NESTED_ANY(MATCH(items.note, \"a\")) | KEEP id, hit");
        assertThat(as(body(plan), Match.class).isRuntimeSearch(), is(false));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.BOOLEAN));
    }

    public void testMatchLeavesTheAnalysisOfAnyChildToItsMapping() {
        for (String query : List.of(
            "FROM ne_text | WHERE NESTED_ANY(MATCH(items.legacy, \"a\"))",
            "FROM ne_text | WHERE NESTED_ANY(MATCH(items.gapped, \"a\"))",
            "FROM ne | WHERE NESTED_ANY(MATCH(items.qty, 1))"
        )) {
            Match match = as(body(fullTextAnalyzer().query(query)), Match.class);
            assertThat(query, match.isRuntimeSearch(), is(false));
        }
    }

    public void testFullTextFunctionOnAnExpressionOverAChildIsRejected() {
        fullTextAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(MATCH(TO_UPPER(items.sku), \"A\"))",
            containsString("NESTED_ANY can only search a field of the nested objects with [MATCH], not [TO_UPPER(items.sku)]")
        );
    }

    public void testQueryStringOverANamedCollectionSearchesItsChildren() {
        NestedPredicate predicate = predicate(queryStringAnalyzer().query("FROM ne | WHERE NESTED_ANY(items, QSTR(\"items.sku:a\"))"));
        assertThat(predicate.path(), equalTo("items"));
        assertThat(predicate.body(), instanceOf(QueryString.class));
        assertThat(predicate.inputs(), is(empty()));
    }

    public void testQueryStringWithAFoldableQuerySearchesItsChildren() {
        NestedPredicate predicate = predicate(
            queryStringAnalyzer().query("FROM ne | WHERE NESTED_ANY(items, QSTR(CONCAT(\"items.sku:\", \"a\")))")
        );
        assertThat(predicate.path(), equalTo("items"));
    }

    public void testQueryStringWithANonConstantQueryIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(items.sku))",
            containsString("NESTED_ANY requires a constant query in QSTR, found [items.sku]")
        );
    }

    public void testQueryStringWithAQueryThatFoldsToNullIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(CONCAT(\"items.sku:\", null)))",
            containsString("Query value cannot be null in [QSTR(CONCAT(\"items.sku:\", null))]")
        );
    }

    public void testQueryStringBesideAChildFieldSearchesThatFieldsCollection() {
        NestedPredicate predicate = predicate(
            queryStringAnalyzer().query("FROM ne | WHERE NESTED_ANY(QSTR(\"items.sku:a\") AND items.qty > 1)")
        );
        assertThat(predicate.path(), equalTo("items"));
    }

    public void testQueryStringAloneWithoutACollectionIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(QSTR(\"items.sku:a\"))",
            containsString("NESTED_ANY requires a mapped nested field")
        );
    }

    public void testKqlInTheBodyIsRejected() {
        fullTextAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, KQL(\"items.sku:a\"))",
            containsString("NESTED_ANY allows MATCH, MATCH_PHRASE, QSTR and the : operator as its only full-text functions")
        );
    }

    public void testFullTextFunctionOnAParentFieldInTheBodyIsRejected() {
        fullTextAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\" AND MATCH(id, \"1\"))",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testFullTextFunctionOutsideTheBodyStillSearchesTheParentField() {
        LogicalPlan plan = fullTextAnalyzer().query("FROM ne | WHERE MATCH(id, \"1\") AND NESTED_ANY(MATCH(items.sku, \"a\"))");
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
            containsString("NESTED_ANY requires one nested path")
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
            nestedAnalyzer().query("FROM ne | WHERE id == \"1\" AND NESTED_ANY(items.sku == \"a\") | LIMIT 10")
        );
        assertThat(predicate.inputs(), hasSize(1));
    }

    public void testEvalColumnNamedLikeAChildReplacesIt() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items.sku = \"z\" | WHERE NESTED_ANY(items.sku == \"z\")",
            containsString("NESTED_ANY cannot use [items.sku]: a column of that name replaces it here")
        );
    }

    public void testRenamedColumnNamedLikeAChildReplacesIt() {
        nestedAnalyzer().error(
            "FROM ne | RENAME id AS items.sku | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY cannot use [items.sku]: a column of that name replaces it here")
        );
    }

    public void testEvalColumnNamedLikeAChildInTheEvalForm() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items.qty = 1 | EVAL h = NESTED_ANY(items.qty > 0)",
            containsString("NESTED_ANY cannot use [items.qty]: a column of that name replaces it here")
        );
    }

    public void testColumnWithAnotherNameDoesNotReplaceTheChild() {
        NestedPredicate predicate = predicate(
            nestedAnalyzer().query("FROM ne | EVAL sku = \"z\" | WHERE NESTED_ANY(items.sku == \"a\") | LIMIT 10")
        );
        assertThat(predicate.inputs(), hasSize(1));
    }

    public void testSpatialChildIsReadLikeAnyOtherColumn() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE NESTED_ANY(items.loc IS NOT NULL)");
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
            containsString("NESTED_ANY cannot read [items.qty] from a LOOKUP JOIN index")
        );
    }

    public void testAssignmentEarlierInTheSameEvalReplacesTheChild() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items.sku = \"z\", h = NESTED_ANY(items.sku == \"z\") | KEEP id, h",
            containsString("NESTED_ANY cannot use [items.sku]: a column of that name replaces it here")
        );
    }

    public void testAssignmentEarlierInTheSameEvalReplacesTheCollection() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items = 1, h = NESTED_ANY(items, true) | KEEP id, h",
            containsString("NESTED_ANY cannot use [items]: a column of that name replaces it here")
        );
    }

    public void testAssignmentLaterInTheSameEvalDoesNotReplaceTheChild() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | EVAL h = NESTED_ANY(items.sku == \"a\"), items.sku = \"z\" | KEEP id, h");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testUnrelatedAssignmentEarlierInTheSameEvalDoesNotReplaceTheChild() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | EVAL k = 1, h = NESTED_ANY(items.sku == \"a\") | KEEP id, h");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testNamedCollectionOfALookupIndexIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items, true)",
            containsString("NESTED_ANY cannot read [items] from a LOOKUP JOIN index")
        );
    }

    public void testCollectionOfTheDrivingIndexAfterALookupJoin() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | LOOKUP JOIN ne_lookup_note ON id | WHERE NESTED_ANY(items.sku == \"a\")");
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testColumnNamedLikeTheCollectionIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items = 1 | WHERE NESTED_ANY(items, items.sku == \"a\")",
            containsString("NESTED_ANY cannot use [items]: a column of that name replaces it here")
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

    public void testCastOfConflictingChildReadsEachIndexsType() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) == 1) | KEEP id");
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
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) > 1 AND TO_LONG(items.v) < 5)");
        assertThat(predicate(plan).inputs(), hasSize(1));
    }

    public void testCastOfConflictingChildInTheNestedCollectionForm() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_types | WHERE NESTED_ANY(items, TO_LONG(items.v) == 1)");
        assertThat(predicate(plan).relativePaths(), equalTo(List.of("v")));
    }

    public void testUncastConflictInsideACastedBodyIsStillAmbiguous() {
        nestedAnalyzer().error(
            "FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) == 1 AND items.n > 1)",
            containsString("Cannot use field [items.n] due to ambiguities being mapped as [2] incompatible types")
        );
    }

    public void testSmallNumericChildIsWidenedLikeAnOrdinaryColumn() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_types | WHERE NESTED_ANY(items.small > 1)");
        assertThat(predicate(plan).inputs().stream().map(Attribute::dataType).toList(), equalTo(List.of(DataType.INTEGER)));
    }

    public void testIndicesDisagreeingOnTheNestedPathAreRejected() {
        nestedAnalyzer().error(
            "FROM ne_conflict | WHERE NESTED_ANY(items.sub.v == \"a\")",
            containsString("NESTED_ANY cannot read [items.sub.v]")
        );
    }

    public void testFullTextFunctionOnANodeThatOnlySupportsNestedPredicatesIsRejected() {
        TransportVersion version = TransportVersionUtils.getPreviousVersion(NestedPredicate.FULL_TEXT);
        nestedAnalyzer(version).error(
            "FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\"))",
            containsString("NESTED_ANY requires all nodes to support full-text functions in its predicate")
        );
        assertThat(predicate(nestedAnalyzer(version).query("FROM ne | WHERE NESTED_ANY(items.sku == \"a\")")), notNullValue());
    }

    public void testQueryStringOnANodeThatOnlySupportsMatchIsRejected() {
        TransportVersion version = TransportVersionUtils.getPreviousVersion(NestedPredicate.QUERY_STRING);
        nestedAnalyzer(version).error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"items.sku:a\"))",
            containsString("NESTED_ANY requires all nodes to support QSTR in its predicate")
        );
        assertThat(predicate(nestedAnalyzer(version).query("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\"))")), notNullValue());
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

    public void testQueryStringOnAFieldOutsideTheCollectionIsRejected() {
        for (String query : List.of("id:1", "items.sku:a OR id:1", "_exists_:id", "id:[1 TO 2]", "id:1*", "id:1~", "id:/1.*/")) {
            queryStringAnalyzer().error(
                "FROM ne | WHERE NESTED_ANY(items, QSTR(\"" + query + "\"))",
                containsString("Field [id] is outside the nested scope")
            );
        }
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"items.nope:a\"))",
            containsString("Field [items.nope] is outside the nested scope")
        );
        // query_string reads _exists_ as the field of a prefix query, so this searches a field named _exists_
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"_exists_:items.s*\"))",
            containsString("Field [_exists_] is outside the nested scope")
        );
    }

    public void testQueryStringOnARuntimeFieldUnderTheCollectionIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne_rt | WHERE NESTED_ANY(items, QSTR(\"items.calc:1\"))",
            containsString("Field [items.calc] is outside the nested scope")
        );
        queryStringAnalyzer().error(
            "FROM ne_rt_mix | WHERE NESTED_ANY(items, QSTR(\"items.calc:1\")) | KEEP id",
            containsString("NESTED_ANY cannot read [items.calc]: it is a runtime field in some indices")
        );
    }

    public void testQueryStringBesideARuntimeFieldItDoesNotSearchIsRead() {
        NestedPredicate predicate = predicate(
            queryStringAnalyzer().query("FROM ne_rt | WHERE NESTED_ANY(items, QSTR(\"items.sku:a\")) | KEEP id")
        );
        assertThat(predicate.path(), equalTo("items"));
    }

    public void testQueryStringOnAFieldOfAnotherCollectionIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"events.start:1\"))",
            containsString("NESTED_ANY requires one nested path")
        );
    }

    public void testQueryStringOnTheCollectionItselfIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"_exists_:items\"))",
            containsString("NESTED_ANY requires a predicate over nested fields, not [items]")
        );
    }

    public void testQueryStringThatDoesNotNameEachFieldIsRejected() {
        for (String query : List.of(
            "NESTED_ANY(items, QSTR(\"a\"))",
            "NESTED_ANY(items, QSTR(\"items.sku:a OR b\"))",
            "NESTED_ANY(items, QSTR(\"items.\\\\*:a\"))",
            "NESTED_ANY(items, QSTR(\"*:a\"))",
            "NESTED_ANY(items, QSTR(\"a\", {\"default_field\": \"items.*\"}))"
        )) {
            queryStringAnalyzer().error(
                "FROM ne | WHERE " + query,
                containsString("NESTED_ANY requires QSTR to name each nested field it searches")
            );
        }
    }

    public void testQueryStringWithADefaultFieldOfTheCollectionIsRead() {
        NestedPredicate predicate = predicate(
            queryStringAnalyzer().query("FROM ne | WHERE NESTED_ANY(items, QSTR(\"a\", {\"default_field\": \"items.sku\"}))")
        );
        assertThat(predicate.path(), equalTo("items"));
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"a\", {\"default_field\": \"id\"}))",
            containsString("Field [id] is outside the nested scope")
        );
    }

    public void testQueryStringWithAQuoteFieldSuffixIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"items.sku:a\", {\"quote_field_suffix\": \".exact\"}))",
            containsString("NESTED_ANY does not support [quote_field_suffix] in QSTR")
        );
    }

    public void testQueryStringThatDoesNotParseIsRejected() {
        queryStringAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, QSTR(\"items.sku:(a\"))",
            containsString("NESTED_ANY cannot read the fields of QSTR [items.sku:(a]")
        );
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

    public void testChildNameLoadedFromTheParentStillReplacesTheChild() {
        for (String mode : List.of("load", "load_all")) {
            nestedAnalyzer().statementError(
                "SET unmapped_fields=\"" + mode + "\"; FROM ne | EVAL e = items.sku | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
                containsString("NESTED_ANY cannot use [items.sku]: a column of that name replaces it here")
            );
        }
    }

    public void testChildNameLoadedFromTheParentAndDroppedIsRead() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL e = items.sku | DROP items.sku | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id"
        );
        assertThat(predicate(plan).relativePaths(), equalTo(List.of("sku")));
    }

    public void testEvalStillReplacesANameThatIsAlsoARuntimeField() {
        nestedAnalyzer().error(
            "FROM ne_rt_mix | EVAL items.calc = 1 | WHERE NESTED_ANY(items.calc == 1)",
            containsString("NESTED_ANY cannot use [items.calc]: a column of that name replaces it here")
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

    public void testOlderNodeIsRejected() {
        nestedAnalyzer(TransportVersionUtils.randomVersionNotSupporting(NestedPredicate.VERSION)).error(
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\")",
            containsString("NESTED_ANY requires all nodes to support nested predicates")
        );
    }

    public void testNodeThatDoesNotReportRuntimeFieldsStillRunsNestedAny() {
        TransportVersion beforeRuntimeFields = TransportVersionUtils.getPreviousVersion(FieldCapabilities.FIELD_CAPS_RUNTIME_FIELD);
        assumeTrue("nested predicates are older than runtime fields in field caps", beforeRuntimeFields.supports(NestedPredicate.VERSION));
        LogicalPlan plan = nestedAnalyzer(beforeRuntimeFields).query("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id");
        assertThat(predicate(plan).path(), equalTo("items"));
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
        return nestedAnalyzer(minimumVersionAtLeast(NestedPredicate.VERSION));
    }

    private TestAnalyzer fullTextAnalyzer() {
        return nestedAnalyzer(minimumVersionAtLeast(NestedPredicate.FULL_TEXT));
    }

    private TestAnalyzer queryStringAnalyzer() {
        return nestedAnalyzer(minimumVersionAtLeast(NestedPredicate.QUERY_STRING));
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
