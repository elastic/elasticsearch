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
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The rows of a {@code FORK} or of subqueries have no nested documents of their own, but a collection column of the merge holds the
 * nested objects of each branch's rows where every branch gives the same nested fields, see
 * {@link org.elasticsearch.xpack.esql.analysis.rules.CollectionColumnBoundary}. {@code NESTED_EXPAND} and {@code NESTED_ANY} after
 * the merge read them from that value. The indices are the ones {@link AnalyzerNestedExpandTests} describes: {@code ne} has nested
 * {@code items}, {@code ne_attrs} has nested {@code items} with other fields, and {@code ne_orders} has no nested field.
 */
public class AnalyzerNestedMergeTests extends AnalyzerTestCase {
    public AnalyzerNestedMergeTests(VersionMode versionMode) {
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

    public void testExpandAfterAMergeReadsTheMergedValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM (FROM ne), (FROM ne) | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM ne, (FROM ne) | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM (FROM ne | WHERE id == \"1\"), (FROM ne) | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM (FROM ne | KEEP id, items), (FROM ne_orders) | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE id != \"3\" | EVAL z = 1 | NESTED_EXPAND items | KEEP id, items.sku"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, names(plan.output()), contains("id", "items.sku"));
            assertReadsTheMergedColumn(query, plan, expands(plan).getFirst().container(), "items");
        }
    }

    public void testExpandAfterAMergeReadsACopyOfTheMergedValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL i = items | NESTED_EXPAND i | KEEP id, i.sku",
            "FROM ne | EVAL i = items | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND i | KEEP id, i.sku",
            "FROM ne | RENAME items AS i | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND i | KEEP id, i.sku"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, names(plan.output()), contains("id", "i.sku"));
            assertThat(query, expands(plan).getFirst().container().name(), equalTo("i"));
        }
    }

    public void testAnyAfterAMergeReadsTheMergedValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(items, items.sku == \"a\") | KEEP id",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL h = NESTED_ANY(items.qty > 1) | KEEP id, h",
            "FROM (FROM ne), (FROM ne) | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            "FROM ne, (FROM ne | WHERE id == \"1\") | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id",
            "FROM (FROM ne | KEEP id, items), (FROM ne_orders) | WHERE NESTED_ANY(items.qty > 1) | KEEP id"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            List<NestedPredicate> predicates = predicates(plan);
            assertThat(query, predicates, hasSize(1));
            assertThat(query, predicates.getFirst().path(), equalTo("items"));
            assertReadsTheMergedColumn(query, plan, predicates.getFirst().container(), "items");
        }
    }

    public void testAnyAfterAMergeReadsACopyOfTheMergedValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id",
            "FROM ne | EVAL o = items | FORK (WHERE id == \"1\" | KEEP id, o) (WHERE id == \"2\" | KEEP id, o) "
                + "| WHERE NESTED_ANY(o, o.qty > 1) | KEEP id"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, predicates(plan).getFirst().container().name(), equalTo("o"));
        }
    }

    /** A copy the same {@code EVAL} makes is no column of its input yet, so the predicate reads the column it copies. */
    public void testAnyAfterAMergeReadsACopyOfTheSameEvalThroughTheColumnItCopies() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL o = items, h = NESTED_ANY(o.qty > 1) | KEEP id, h"
        );
        assertReadsTheMergedColumn("", plan, predicates(plan).getFirst().container(), "items");
    }

    /** A {@code LOOKUP JOIN} in each branch gives the merged column the lookup document's nested objects, which it then holds. */
    public void testALookupCollectionOfEachBranchIsReadAfterTheMerge() {
        String fork = "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup ON id) (WHERE id == \"1\" | LOOKUP JOIN ne_lookup ON id) ";
        assertThat(expands(nestedAnalyzer().query(fork + "| NESTED_EXPAND items | KEEP id")).getFirst().container(), notNullValue());
        assertThat(
            predicates(nestedAnalyzer().query(fork + "| WHERE NESTED_ANY(items.qty > 1) | KEEP id")).getFirst().container(),
            notNullValue()
        );
    }

    public void testALookupCollectionAfterAMergeIsRead() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM (FROM ne_orders), (FROM ne_orders) | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items | KEEP id, items.qty"
        );
        assertThat(names(plan.output()), contains("id", "items.qty"));
        assertThat(expands(plan).getFirst().container(), notNullValue());
    }

    /** Whose nested fields a merged column would hold is not decided where the branches give different ones, so it holds none. */
    public void testACollectionWhoseBranchesHaveDifferentNestedFieldsIsRejected() {
        for (String query : List.of(
            "FROM (FROM ne | KEEP id, items), (FROM ne_attrs | KEEP id, items) | NESTED_EXPAND items | KEEP id",
            "FROM (FROM ne | KEEP id, items), (FROM ne_attrs | KEEP id, items) | WHERE NESTED_ANY(items.qty > 1) | KEEP id"
        )) {
            nestedAnalyzer().error(query, containsString(NestedRowChecks.afterAMerge("items")));
        }
    }

    public void testACollectionAfterAMergeIsRejectedWhereANodeCannotReadItsValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM (FROM ne), (FROM ne) | WHERE NESTED_ANY(items.qty > 1) | KEEP id"
        )) {
            AnalyzerNestedParentColumnTests.nestedAnalyzerWithoutValues()
                .error(query, containsString(NestedRowChecks.afterAMerge("items")));
        }
    }

    /** Each branch already expanded the collection, so the merged column stands for no nested objects. */
    public void testACollectionTheBranchesExpandedIsRejectedAfterTheMerge() {
        nestedAnalyzer().error(
            "FROM ne | FORK (NESTED_EXPAND items) (NESTED_EXPAND items) | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            containsString("items")
        );
    }

    public void testFullTextOverTheObjectsOfAMergedValueIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | WHERE NESTED_ANY(MATCH(items.sku, \"a\")) | KEEP id",
            containsString("NESTED_ANY cannot search [items.sku] after a FORK or a subquery with [MATCH]")
        );
        nestedAnalyzer().error(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") | KEEP id",
            containsString("cannot search [items.sku]: it is a field of the nested objects of a FORK or a subquery")
        );
    }

    private static void assertReadsTheMergedColumn(String query, LogicalPlan plan, Attribute container, String name) {
        assertThat(query, container, notNullValue());
        assertThat(query, container.name(), equalTo(name));
        List<Attribute> merged = new ArrayList<>();
        plan.forEachDown(MergePlan.class, merge -> merged.addAll(merge.output()));
        assertThat(query, merged.stream().anyMatch(column -> column.id().equals(container.id())), equalTo(true));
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
