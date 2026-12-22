/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.NestedRowChecks;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The nested parent of the lookup index of a {@code LOOKUP JOIN} is a column of the joined rows that holds the nested objects of the
 * matched lookup document, so {@code NESTED_EXPAND} and {@code NESTED_ANY} read them from that value. The indices are the ones
 * {@link AnalyzerNestedExpandTests} describes: {@code ne_orders} has {@code id}, the lookup index {@code ne_lookup} has {@code id}
 * and nested {@code items} with {@code qty}, and {@code ne_lookup_two} also has {@code items.sku}.
 */
public class AnalyzerNestedLookupTests extends AnalyzerTestCase {
    public AnalyzerNestedLookupTests(VersionMode versionMode) {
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

    public void testExpandReadsTheLookupDocumentsNestedObjects() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | KEEP id, items.qty"
        );
        List<NestedExpand> expands = expands(plan);
        assertThat(expands, hasSize(1));
        assertThat(expands.getFirst().path(), equalTo("items"));
        assertThat(names(plan.output()), contains("id", "items.qty"));
    }

    public void testAnyReadsTheLookupDocumentsNestedObjects() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1) | KEEP id"
        );
        List<NestedPredicate> predicates = predicates(plan);
        assertThat(predicates, hasSize(1));
        assertThat(predicates.getFirst().path(), equalTo("items"));
    }

    public void testExpandReadsTheLookupCollectionThroughAnAlias() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.qty"
        );
        assertThat(names(plan.output()), contains("id", "i.qty"));
        assertThat(expands(plan).getFirst().container().name(), equalTo("i"));
    }

    public void testExpandReadsTheLookupCollectionThroughACopy() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | EVAL o = items | NESTED_EXPAND o | KEEP id, o.qty"
        );
        assertThat(names(plan.output()), contains("id", "o.qty"));
        assertThat(expands(plan).getFirst().container().name(), equalTo("o"));
    }

    public void testExpandAndAnyReadTheValueOfTheLookupParent() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1) | NESTED_EXPAND items | KEEP id, items.qty"
        );
        Attribute parent = lookupParent(plan);
        assertThat(expands(plan).getFirst().container().id(), equalTo(parent.id()));
        assertThat(predicates(plan).getFirst().container().id(), equalTo(parent.id()));
    }

    public void testTheExpandedLookupParentKeepsItsValueWithoutKeep() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items");
        assertThat(names(plan.output()), contains("id", "items", "items.qty"));
        assertThat(AnalyzerNestedParentColumnTests.columnsOfNulls(plan), empty());
    }

    public void testTheExpandedLookupParentKeepsItsValueInKeepAll() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | KEEP *");
        assertThat(names(plan.output()), contains("id", "items", "items.qty"));
        assertThat(AnalyzerNestedParentColumnTests.columnsOfNulls(plan), empty());
    }

    public void testTheExpandedLookupParentKeepsItsValueAfterDroppingItsChildren() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | DROP items.qty");
        assertThat(names(plan.output()), contains("id", "items"));
        assertThat(AnalyzerNestedParentColumnTests.columnsOfNulls(plan), empty());
    }

    public void testTheLookupParentIsAnOutputColumnWithItsValueAfterAnyWithoutKeep() {
        assertLookupParentInOutput("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1)", "items");
    }

    public void testTheLookupParentIsAnOutputColumnWithItsValueAfterAnyAndKeepAll() {
        assertLookupParentInOutput("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1) | KEEP *", "items");
    }

    public void testKeepingTheLookupParentReturnsItsValue() {
        assertLookupParentInOutput("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | KEEP id, items", "items");
        assertLookupParentInOutput("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | RENAME items AS i | KEEP id, i", "i");
    }

    public void testTheLookupParentIsAColumnOfNullsWhereANodeCannotReadItsValue() {
        LogicalPlan plan = AnalyzerNestedParentColumnTests.nestedAnalyzerWithoutValues()
            .query("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | KEEP id, items");
        assertThat(names(plan.output()), contains("id", "items"));
        assertThat(AnalyzerNestedParentColumnTests.columnsOfNulls(plan), contains("items"));
    }

    public void testStatsAfterExpandingALookupCollection() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | STATS total = SUM(items.qty) BY id"
        );
        assertThat(names(plan.output()), contains("total", "id"));
    }

    public void testFilteringThenExpandingTheSameLookupCollectionReadEachThroughItsOwnContainer() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1) | NESTED_EXPAND items | KEEP id, items.qty"
        );
        assertThat(names(plan.output()), contains("id", "items.qty"));
    }

    public void testAnyReadsTheLookupCollectionWhenTheDrivingIndexHasOneOfTheSameName() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1) | KEEP id");
        List<NestedPredicate> predicates = predicates(plan);
        assertThat(predicates, hasSize(1));
        assertThat(predicates.getFirst().container(), notNullValue());
    }

    public void testExpandReadsTheLookupCollectionWhenTheDrivingIndexHasOneOfTheSameName() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | KEEP id, items.qty");
        List<NestedExpand> expands = expands(plan);
        assertThat(expands, hasSize(1));
        assertThat(expands.getFirst().container(), notNullValue());
        assertThat(names(expands.getFirst().expanded()), contains("items.qty"));
    }

    /** The lookup index's column replaces the driving index's column of the same name, so it is the one the predicate reads. */
    public void testWhereANodeCannotReadValuesAnyOfALookupCollectionIsRejectedWhenTheDrivingIndexHasOneOfTheSameName() {
        AnalyzerNestedParentColumnTests.nestedAnalyzerWithoutValues()
            .error(
                "FROM ne | LOOKUP JOIN ne_lookup ON id | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
                containsString("NESTED_ANY cannot read [items.qty] from a LOOKUP JOIN index")
            );
    }

    public void testTheDrivingIndexCollectionIsStillReadThroughItsDocuments() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | LOOKUP JOIN ne_lookup_note ON id | NESTED_EXPAND items | KEEP id, items.qty");
        assertThat(expands(plan).getFirst().container(), is((Attribute) null));
    }

    public void testALookupCollectionAfterAForkOrASubqueryIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup ON id) (WHERE id == \"1\" | LOOKUP JOIN ne_lookup ON id) "
                + "| WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            containsString(NestedRowChecks.afterAMerge("items"))
        );
        nestedAnalyzer().error(
            "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup ON id) (WHERE id == \"1\" | LOOKUP JOIN ne_lookup ON id) "
                + "| NESTED_EXPAND items | KEEP id",
            containsString(NestedRowChecks.afterAMerge("items"))
        );
        nestedAnalyzer().error(
            "FROM (FROM ne_orders), (FROM ne_orders) | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | KEEP id",
            containsString(NestedRowChecks.afterAMerge("items"))
        );
    }

    public void testFullTextOverTheChildrenOfALookupDocumentIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup_two ON id | WHERE NESTED_ANY(MATCH(items.sku, \"a\")) | KEEP id",
            containsString("NESTED_ANY cannot search [items.sku] of a LOOKUP JOIN index with [MATCH]")
        );
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup_two ON id | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") | KEEP id",
            containsString("cannot search [items.sku]: it is a field of the nested objects of a LOOKUP JOIN index")
        );
    }

    private void assertLookupParentInOutput(String query, String column) {
        LogicalPlan plan = nestedAnalyzer().query(query);
        assertThat(query, names(plan.output()), hasItem(column));
        Attribute parent = plan.output().stream().filter(attribute -> attribute.name().equals(column)).findFirst().orElseThrow();
        assertThat(query, parent.dataType(), equalTo(DataType.NESTED));
    }

    private static Attribute lookupParent(LogicalPlan plan) {
        List<Attribute> parents = new ArrayList<>();
        plan.forEachDown(LookupJoin.class, join -> {
            for (Attribute attribute : join.right().output()) {
                if (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField) {
                    parents.add(attribute);
                }
            }
        });
        assertThat(parents, hasSize(1));
        return parents.getFirst();
    }

    private TestAnalyzer nestedAnalyzer() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NestedEsField.ESQL_NESTED_CONTAINER));
    }

    private static List<NestedExpand> expands(LogicalPlan plan) {
        List<NestedExpand> expands = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, expands::add);
        return expands;
    }

    private static List<NestedPredicate> predicates(LogicalPlan plan) {
        List<NestedPredicate> predicates = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, predicates::add);
        return predicates;
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
