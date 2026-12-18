/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PackDimsAgg;
import org.elasticsearch.xpack.esql.expression.promql.function.NaturalSortKey;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

public class PromqlPlanSortByLabelTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlPlanSortByLabelTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void assumeSortByLabelEnabled() {
        assumeTrue("Requires PROMQL_SORT_BY_LABEL capability", EsqlCapabilities.Cap.PROMQL_SORT_BY_LABEL.isEnabled());
    }

    public void testOpenHeaderGroupsBySortLabelWithoutExposingIt() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1h result=(sort_by_label(network.bytes_in, \"pod\"))", false);

        assertThat(outputColumns(plan), not(hasItem("pod")));
        assertThat(outputColumns(plan), hasItem(MetadataAttribute.TIMESERIES));

        List<String> dimensions = aggregatedDimensions(plan);
        assertThat(dimensions, hasItem("pod"));
        assertThat(dimensions, hasItem(MetadataAttribute.TIMESERIES));
        assertWarnings("sort_by_label: ordering is discarded for range queries");
    }

    /**
     * Names of the dimensions the time-series aggregates group by, in either representation: one
     * {@link DimensionValues} per dimension, or a single {@link PackDimsAgg} collecting them all.
     */
    private static List<String> aggregatedDimensions(LogicalPlan plan) {
        List<Expression> fields = new ArrayList<>();
        for (TimeSeriesAggregate aggregate : plan.collect(TimeSeriesAggregate.class)) {
            for (NamedExpression agg : aggregate.aggregates()) {
                agg.forEachDown(DimensionValues.class, dimension -> fields.add(dimension.field()));
                agg.forEachDown(PackDimsAgg.class, packed -> fields.addAll(packed.fields()));
            }
        }
        return fields.stream().map(field -> field instanceof Attribute attribute ? attribute.name() : field.toString()).toList();
    }

    public void testClosedHeaderSkipsSortLabels() {
        LogicalPlan withSort = planPromql("PROMQL index=k8s step=1h result=(sort_by_label(avg by (cluster) (network.bytes_in), \"pod\"))");
        LogicalPlan without = planPromql("PROMQL index=k8s step=1h result=(avg by (cluster) (network.bytes_in))");
        assertEquals(outputColumns(without), outputColumns(withSort));
        assertThat(outputColumns(withSort), not(hasItem("pod")));
        assertWarnings("sort_by_label: ordering is discarded for range queries");
    }

    public void testOpenHeaderSortDoesNotChangeOutputSchema() {
        LogicalPlan withSort = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label(network.bytes_in, \"pod\"))",
            false
        );
        LogicalPlan without = planPromql("PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(network.bytes_in)", false);
        assertEquals(outputColumns(without), outputColumns(withSort));
    }

    public void testRangeQueryDoesNotInjectOrderBy() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1h result=(sort_by_label(network.bytes_in, \"pod\"))", false);
        assertTrue(plan.collect(OrderBy.class).isEmpty());
        assertWarnings("sort_by_label: ordering is discarded for range queries");
    }

    public void testInstantQueryInjectsNaturalSortKeyAndTimeseriesTieBreak() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label(network.bytes_in, \"pod\"))",
            false
        );
        assertThat(outputColumns(plan), not(hasItem("pod")));
        assertThat(outputColumns(plan), hasItem(MetadataAttribute.TIMESERIES));
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        Eval eval = as(orderBy.child(), Eval.class);
        assertEquals(1, eval.fields().size());
        Alias key = eval.fields().getFirst();
        assertTrue(key.synthetic());
        assertTrue(key.child() instanceof NaturalSortKey);
        assertEquals(2, orderBy.order().size());
        assertOrdersMissingLabelAsEmpty(orderBy, Order.OrderDirection.ASC);
        assertTrue(orderBy.order().getFirst().child().semanticEquals(key.toAttribute()));
        Attribute tieBreak = as(orderBy.order().get(1).child(), Attribute.class);
        assertEquals(MetadataAttribute.TIMESERIES, tieBreak.name());
    }

    public void testInstantQueryDescReversesKeysAndTieBreak() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label_desc(network.bytes_in, \"pod\"))",
            false
        );
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        assertEquals(2, orderBy.order().size());
        assertOrdersMissingLabelAsEmpty(orderBy, Order.OrderDirection.DESC);
        Attribute tieBreak = as(orderBy.order().get(1).child(), Attribute.class);
        assertEquals(MetadataAttribute.TIMESERIES, tieBreak.name());
    }

    public void testInstantQueryWithoutLabelsOrdersByTimeseriesOnly() {
        LogicalPlan plan = planPromql("PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label(network.bytes_in))", false);
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        assertFalse(orderBy.child() instanceof Eval);
        assertEquals(1, orderBy.order().size());
        assertOrdersMissingLabelAsEmpty(orderBy, Order.OrderDirection.ASC);
        Attribute tieBreak = as(orderBy.order().getFirst().child(), Attribute.class);
        assertEquals(MetadataAttribute.TIMESERIES, tieBreak.name());
    }

    /**
     * A non-dimension field is not a series label, so like any label absent from every series it compares equal
     * everywhere and leaves the order to the identity tie-break, as if no label had been requested.
     */
    public void testInstantQueryNonDimensionLabelOrdersByTimeseriesOnly() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label(network.bytes_in, \"client.ip\"))",
            false
        );
        assertThat(outputColumns(plan), not(hasItem("client.ip")));
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        assertFalse(orderBy.child() instanceof Eval);
        assertEquals(1, orderBy.order().size());
        assertOrdersMissingLabelAsEmpty(orderBy, Order.OrderDirection.ASC);
        Attribute tieBreak = as(orderBy.order().getFirst().child(), Attribute.class);
        assertEquals(MetadataAttribute.TIMESERIES, tieBreak.name());
    }

    public void testClosedHeaderInstantOrdersByRemainingIdentityWithoutEval() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label(avg by (cluster) (network.bytes_in), \"pod\"))",
            false
        );
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        assertFalse(orderBy.child() instanceof Eval);
        assertEquals(1, orderBy.order().size());
        assertOrdersMissingLabelAsEmpty(orderBy, Order.OrderDirection.ASC);
        Attribute tieBreak = as(orderBy.order().getFirst().child(), Attribute.class);
        assertEquals("cluster", tieBreak.name());
    }

    public void testClosedHeaderInstantDescOrdersByRemainingIdentity() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label_desc(avg by (cluster) (network.bytes_in), \"pod\"))",
            false
        );
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        assertEquals(1, orderBy.order().size());
        assertOrdersMissingLabelAsEmpty(orderBy, Order.OrderDirection.DESC);
        Attribute tieBreak = as(orderBy.order().getFirst().child(), Attribute.class);
        assertEquals("cluster", tieBreak.name());
    }

    /**
     * An absent label compares as the empty string, which precedes every other value. An identity column is null
     * exactly where its label is absent, so every injected order must place nulls first ascending and last descending.
     */
    private static void assertOrdersMissingLabelAsEmpty(OrderBy orderBy, Order.OrderDirection direction) {
        Order.NullsPosition nulls = direction == Order.OrderDirection.DESC ? Order.NullsPosition.LAST : Order.NullsPosition.FIRST;
        for (Order order : orderBy.order()) {
            assertEquals(direction, order.direction());
            assertEquals(nulls, order.nullsPosition());
        }
    }

    public void testClosedHeaderInstantOrdersByPresentSortLabel() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" result=(sort_by_label(avg by (cluster) (network.bytes_in), \"cluster\"))",
            false
        );
        OrderBy orderBy = as(plan.collect(OrderBy.class).getFirst(), OrderBy.class);
        Eval eval = as(orderBy.child(), Eval.class);
        assertEquals(1, eval.fields().size());
        assertTrue(eval.fields().getFirst().child() instanceof NaturalSortKey);
        assertEquals(1, orderBy.order().size());
        assertTrue(orderBy.order().getFirst().child().semanticEquals(eval.fields().getFirst().toAttribute()));
    }

    /**
     * The injected {@code OrderBy} must still fuse into the {@code TopN} above the collapse, and neither the
     * materialized sort label nor the synthetic sort key may survive into the result.
     */
    public void testInstantQueryFusesToTopNWithoutLeakingSortColumns() {
        LogicalPlan optimized = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" value=(sort_by_label(network.bytes_in, \"pod\")) | TS_COLLAPSE"
        );

        List<TopN> topNsAboveCollapse = optimized.collect(TopN.class)
            .stream()
            .filter(topN -> topN.collect(TimeSeriesCollapse.class).isEmpty() == false)
            .toList();
        assertEquals("expected a TopN above TimeSeriesCollapse", 1, topNsAboveCollapse.size());
        assertEquals(List.of("value", PromqlCommand.STEP, MetadataAttribute.TIMESERIES), outputColumns(optimized));
    }

    /**
     * A label that a {@code without} below removed is absent from every result series, so like any absent label it
     * compares as the empty string everywhere and must not break planning.
     */
    public void testInstantQuerySortLabelRemovedByWithout() {
        String instant = "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" ";
        String query = instant + "result=(sort_by_label(sum without (pod) (network.bytes_in), \"pod\"))";
        assertThat(nullFilledColumns(planPromql(query, false)), hasItem("pod"));
        LogicalPlan without = planPromql(instant + "result=(sum without (pod) (network.bytes_in))");
        assertEquals(outputColumns(without), outputColumns(planPromql(query)));
    }

    public void testInstantQuerySortLabelKeptByWithoutIsNotNullFilled() {
        String query = "PROMQL index=k8s time=\"2024-05-10T00:03:00.000Z\" "
            + "result=(sort_by_label(sum without (pod) (network.bytes_in), \"cluster\"))";
        assertThat(nullFilledColumns(planPromql(query, false)), not(hasItem("cluster")));
    }

    private static List<String> nullFilledColumns(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        for (Eval eval : plan.collect(Eval.class)) {
            for (Alias field : eval.fields()) {
                if (field.child() instanceof Literal literal && literal.value() == null) {
                    // a label declared as a field is written under a name of its own and renamed by the projection
                    names.add(field.name().replaceAll("^\\$\\$(.*)\\$temp_name\\$\\d+$", "$1"));
                }
            }
        }
        return names;
    }

    private static List<String> outputColumns(LogicalPlan plan) {
        return plan.output().stream().map(Attribute::name).toList();
    }
}
