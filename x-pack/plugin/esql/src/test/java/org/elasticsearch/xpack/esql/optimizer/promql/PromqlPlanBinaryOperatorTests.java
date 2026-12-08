/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.TimeSeriesMetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Present;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Scalar;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataSet;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DistinctBy;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.lessThanOf;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notANumber;

public class PromqlPlanBinaryOperatorTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlPlanBinaryOperatorTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testConstantFoldingArithmeticOperators() {
        var plan = planPromql("PROMQL index=k8s step=5m 1 + 1");
        var eval = plan.collect(Eval.class).getFirst();
        var literal = as(eval.fields().getFirst().child(), Literal.class);
        assertThat(literal.value(), equalTo(2.0));
    }

    public void testBinaryArithmeticScalarFunctions() {
        assertConstantResult("pi() - pi()", equalTo(0.0));
    }

    public void testFoldableScalarInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=empty_index time=\"2025-01-01T00:00:00Z\" result=(1 * 2 + 4 / 2)", false, false);

        assertInstantConstFolded(plan, List.of(1735689600000L));
    }

    public void testFoldableTimeInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=empty_index time=\"2025-01-01T00:00:00Z\" result=(time())", false, false);

        assertInstantConstFolded(plan, List.of(1735689600000L));
    }

    public void testFoldableTimeArithmeticInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=empty_index time=\"2025-01-01T00:00:00Z\" result=(time() + 60)", false, false);

        assertInstantConstFolded(plan, List.of(1735689600000L));
    }

    public void testFoldableTimeExtractionInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=empty_index time=\"2025-01-01T05:00:00Z\" result=(hour())", false, false);

        assertInstantConstFolded(plan, List.of(1735707600000L));
    }

    public void testFoldableValueTransformationInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=empty_index time=\"2025-01-01T00:00:00Z\" result=(round(vector(1.23), 0.1))", false, false);

        assertInstantConstFolded(plan, List.of(1735689600000L));
    }

    public void testFoldableBoolComparisonInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=empty_index time=\"2025-01-01T00:00:00Z\" result=(1 == bool 2)", false, false);

        assertInstantConstFolded(plan, List.of(1735689600000L));
    }

    public void testFoldableScalarRangeQueryDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m result=(42)",
            false,
            false
        );

        Row row = plan.collect(Row.class).getFirst();
        assertThat(((Literal) row.fields().getLast().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testFoldableTimeRangeQueryDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m result=(time())",
            false,
            false
        );

        Row row = plan.collect(Row.class).getFirst();
        assertThat(row.fields().getFirst().name(), equalTo("step"));
        assertThat(((Literal) row.fields().getFirst().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        Eval eval = findEvalWithField(plan, "result");
        Div value = as(eval.fields().getFirst().child(), Div.class);
        assertThat(value.left(), instanceOf(ToDouble.class));
        assertThat(((Literal) value.right()).value(), equalTo(1000.0));
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testFoldableTimeArithmeticRangeQueryDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m result=(time() + 1)",
            false,
            false
        );

        Row row = plan.collect(Row.class).getFirst();
        assertThat(row.fields().getFirst().name(), equalTo("step"));
        assertThat(((Literal) row.fields().getFirst().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        Eval eval = findEvalWithFieldAndExpression(plan, "result", Add.class);
        assertThat(eval.fields().getFirst().child(), instanceOf(Add.class));
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testFoldableScalarRangeQueryWithBucketsDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2024-05-10T00:00:00Z\" end=\"2024-05-10T00:20:00Z\" buckets=4 result=(42)",
            false,
            false
        );

        Row row = plan.collect(Row.class).getFirst();
        assertThat(
            ((Literal) row.fields().getLast().child()).value(),
            equalTo(List.of(1715299200000L, 1715299500000L, 1715299800000L, 1715300100000L, 1715300400000L))
        );
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testFoldableScalarRangeQueryWithTsCollapseDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m result=(1 + 1) | TS_COLLAPSE",
            false,
            false
        );

        TimeSeriesCollapse collapse = plan.collect(TimeSeriesCollapse.class).getFirst();
        Row row = collapse.child().collect(Row.class).getFirst();
        assertThat(((Literal) row.fields().getLast().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testFoldableTimeRangeQueryWithTsCollapseDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m result=(time()) | TS_COLLAPSE",
            false,
            false
        );

        TimeSeriesCollapse collapse = plan.collect(TimeSeriesCollapse.class).getFirst();
        Row row = collapse.child().collect(Row.class).getFirst();
        assertThat(((Literal) row.fields().getFirst().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        Eval eval = findEvalWithField(collapse.child(), "result");
        assertThat(eval.fields().getFirst().name(), equalTo("result"));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testFoldableTimeArithmeticRangeQueryWithTsCollapseDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m "
                + "result=(time() + 1) | TS_COLLAPSE",
            false,
            false
        );

        TimeSeriesCollapse collapse = plan.collect(TimeSeriesCollapse.class).getFirst();
        Row row = collapse.child().collect(Row.class).getFirst();
        assertThat(((Literal) row.fields().getFirst().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        Eval eval = findEvalWithFieldAndExpression(collapse.child(), "result", Add.class);
        assertThat(eval.fields().getFirst().child(), instanceOf(Add.class));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertNoIndexBackedPromqlPlan(plan);
    }

    /** {@code scalar()} of a vector reading nothing but the step is that expression of the step, as {@code time()} is. */
    public void testScalarOfTimeRangeQueryDoesNotTouchIndex() {
        var plan = planPromql(
            "PROMQL index=empty_index start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m "
                + "result=(scalar(vector(time())))",
            false,
            false
        );

        Row row = plan.collect(Row.class).getFirst();
        assertThat(row.fields().getFirst().name(), equalTo("step"));
        assertThat(((Literal) row.fields().getFirst().child()).value(), equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L)));
        assertThat(findEvalWithField(plan, "result").fields().getFirst().child().collect(Coalesce.class), hasSize(1));
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testScalarOfTimeInstantQueryDoesNotTouchIndex() {
        var plan = planPromql("PROMQL index=k8s time=\"2024-05-10T00:10:00Z\" result=(scalar(vector(time()) - 60) + 1)", false, false);

        assertInstantConstFolded(plan, List.of(1715299800000L));
    }

    /**
     * {@code scalar()} of a vector reading nothing but the step, beside a vector, is read in that vector's aggregate like
     * {@code time()}: no aggregate of its own collapses the index, which would count every document at a step.
     */
    public void testScalarOfTimeBesideVectorIsAnExpression() {
        for (String query : List.of(
            "network.bytes_in * scalar(vector(time()))",
            "network.bytes_in / scalar(vector(time()) - 1)",
            "sum(network.bytes_in) - scalar(vector(time()))"
        )) {
            var analyzed = planPromql("PROMQL index=k8s step=5m result=(" + query + ")", false);
            List<Scalar> scalars = new ArrayList<>();
            analyzed.forEachExpressionDown(Scalar.class, scalars::add);
            assertThat(query, scalars, empty());
            assertThat(query, planPromql("PROMQL index=k8s step=5m result=(" + query + ")").output().getFirst().name(), equalTo("result"));
        }
    }

    public void testScalarAndInstantVectorArithmeticOperators() {
        LogicalPlan plan;
        plan = planPromql("PROMQL index=k8s step=5m max(network.bytes_in / 1024) by (pod)");
        Div div = plan.collect(Eval.class)
            .stream()
            .map(e -> e.fields().getLast().child())
            .filter(Div.class::isInstance)
            .map(Div.class::cast)
            .findFirst()
            .get();
        assertThat(div.left().sourceText(), equalTo("network.bytes_in"));
        assertThat(as(div.right(), Literal.class).value(), equalTo(1024.0));
    }

    public void testBinaryInstantSelectorAndLiteral() {
        var plan = planPromql("PROMQL index=k8s step=1m bits=(network.bytes_in * 8)");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("bits", "step", "_timeseries")));

        Mul mul = plan.collect(Eval.class)
            .stream()
            .map(e -> e.fields().getLast().child())
            .filter(Mul.class::isInstance)
            .map(Mul.class::cast)
            .findFirst()
            .get();
        assertThat(as(as(mul.left(), ToDouble.class).field(), ReferenceAttribute.class).sourceText(), equalTo("network.bytes_in"));
        assertThat(as(mul.right(), Literal.class).fold(null), equalTo(8.0));

        TimeSeriesAggregate tsAgg = plan.collect(TimeSeriesAggregate.class).getFirst();
        LastOverTime last = as(Alias.unwrap(tsAgg.aggregates().getFirst()), LastOverTime.class);
        assertThat(as(last.field(), FieldAttribute.class).sourceText(), equalTo("network.bytes_in"));
    }

    public void testBinaryArithmeticInstantSelectorAndScalarFunction() {
        boolean piFirst = randomBoolean();
        LogicalPlan plan;
        if (piFirst) {
            plan = planPromql("PROMQL index=k8s step=1m bits=(pi() - network.bytes_in)");
        } else {
            plan = planPromql("PROMQL index=k8s step=1m bits=(network.bytes_in - pi())");
        }
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("bits", "step", "_timeseries")));

        Sub sub = plan.collect(Eval.class)
            .stream()
            .map(e -> e.fields().getLast().child())
            .filter(Sub.class::isInstance)
            .map(Sub.class::cast)
            .findFirst()
            .get();
        Expression piExpression = piFirst ? sub.left() : sub.right();
        assertThat((double) as(piExpression, Literal.class).fold(null), closeTo(Math.PI, 1e-9));

        Expression bytesInExpression = piFirst ? sub.right() : sub.left();
        assertThat(as(as(bytesInExpression, ToDouble.class).field(), ReferenceAttribute.class).sourceText(), equalTo("network.bytes_in"));

        TimeSeriesAggregate tsAgg = plan.collect(TimeSeriesAggregate.class).getFirst();
        LastOverTime last = as(Alias.unwrap(tsAgg.aggregates().getFirst()), LastOverTime.class);
        assertThat(as(last.field(), FieldAttribute.class).sourceText(), equalTo("network.bytes_in"));
    }

    public void testTopLevelBinaryArithmeticQuery() {
        var plan = planPromql("""
            PROMQL index=k8s step=1m in_n_out=(
                network.eth0.rx + network.eth0.tx
              )
            | SORT in_n_out""");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("in_n_out", "step", "_timeseries")));
        Add add = plan.collect(Eval.class)
            .stream()
            .map(e -> e.fields().getLast().child())
            .filter(Add.class::isInstance)
            .map(Add.class::cast)
            .findFirst()
            .get();
        assertThat(add.children().stream().map(Expression::sourceText).toList(), containsInAnyOrder("network.eth0.rx", "network.eth0.tx"));
    }

    public void testBinaryWithDifferentSelectorsPreserveDistinctAggregates() {
        // for mixed selectors, optimizer must not merge both sides into one selector.
        var plan = planPromql("PROMQL index=k8s step=1m result=(sum(avg_over_time(network.cost[1m]) + avg_over_time(network.cost[10m])))");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));

        TimeSeriesAggregate tsAgg = plan.collect(TimeSeriesAggregate.class).getFirst();
        // Both aggregate components should survive with their original windows (1m and 10m).
        var sumWindows = tsAgg.aggregates()
            .stream()
            .map(Alias::unwrap)
            .flatMap(agg -> agg.collect(Sum.class).stream())
            .map(agg -> agg.window().fold(FoldContext.small()))
            .toList();
        var countWindows = tsAgg.aggregates()
            .stream()
            .map(Alias::unwrap)
            .flatMap(agg -> agg.collect(Count.class).stream())
            .map(agg -> agg.window().fold(FoldContext.small()))
            .toList();
        assertThat(sumWindows, hasSize(2));
        assertThat(countWindows, hasSize(2));
        assertThat(sumWindows, containsInAnyOrder(Duration.ofMinutes(1), Duration.ofMinutes(10)));
        assertThat(countWindows, containsInAnyOrder(Duration.ofMinutes(1), Duration.ofMinutes(10)));

        // The binary add must reference two distinct aggregate outputs, not the same ref twice (x + x).
        Add add = plan.collect(Eval.class)
            .stream()
            .flatMap(e -> e.fields().stream())
            .map(Alias::unwrap)
            .filter(Add.class::isInstance)
            .map(Add.class::cast)
            .findFirst()
            .orElseThrow();
        ReferenceAttribute leftRef = as(as(add.left(), ToDouble.class).field(), ReferenceAttribute.class);
        ReferenceAttribute rightRef = as(as(add.right(), ToDouble.class).field(), ReferenceAttribute.class);
        assertFalse(leftRef.semanticEquals(rightRef));
    }

    public void testBinaryAcrossSeriesAndLiteral() {
        var plan = planPromql("PROMQL index=k8s step=1m bits=(max(network.total_bytes_in) * 8)");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("bits", "step")));

        Eval eval = plan.collect(Eval.class).getFirst();
        Mul mul = as(eval.fields().getFirst().child(), Mul.class);
        assertThat(mul.left().sourceText(), equalTo("max(network.total_bytes_in)"));
        assertThat(as(mul.right(), Literal.class).fold(null), equalTo(8.0));

        Aggregate agg = eval.collect(Aggregate.class).getFirst();
        Max max = as(Alias.unwrap(agg.aggregates().getFirst()), Max.class);
        assertThat(as(max.field(), ReferenceAttribute.class).sourceText(), equalTo("network.total_bytes_in"));

        TimeSeriesAggregate tsAgg = agg.collect(TimeSeriesAggregate.class).getFirst();
        assertThat(tsAgg.timeBucket().buckets().fold(null), equalTo(Duration.ofMinutes(1)));
        LastOverTime last = as(Alias.unwrap(tsAgg.aggregates().getFirst()), LastOverTime.class);
        assertThat(as(last.field(), FieldAttribute.class).sourceText(), equalTo("network.total_bytes_in"));
    }

    public void testAcrossSeriesMultiplicationLiteral() {
        var plan = planPromql("PROMQL index=k8s step=1m bits=(max(network.total_bytes_in * 8))");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("bits", "step")));

        Aggregate agg = plan.collect(Aggregate.class).getFirst();
        Max max = as(Alias.unwrap(agg.aggregates().getFirst()), Max.class);
        assertThat(as(max.field(), ReferenceAttribute.class).sourceText(), equalTo("network.total_bytes_in * 8"));

        Eval eval = agg.collect(Eval.class).getFirst();
        Mul mul = as(Alias.unwrap(eval.fields().getFirst().child()), Mul.class);
        assertThat(mul.left().sourceText(), equalTo("network.total_bytes_in"));
        assertThat(as(mul.right(), Literal.class).fold(null), equalTo(8.0));

        TimeSeriesAggregate tsAgg = eval.collect(TimeSeriesAggregate.class).getFirst();
        assertThat(tsAgg.timeBucket().buckets().fold(null), equalTo(Duration.ofMinutes(1)));
        LastOverTime last = as(Alias.unwrap(tsAgg.aggregates().getFirst()), LastOverTime.class);
        assertThat(as(last.field(), FieldAttribute.class).sourceText(), equalTo("network.total_bytes_in"));
    }

    public void testBinaryAcrossSeriesAggregations() {
        var plan = planPromql("PROMQL index=k8s step=1m ratio=(sum(network.total_bytes_in) / max(network.total_bytes_in))");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("ratio", "step")));

        // Find the outer Aggregate (not TimeSeriesAggregate) that should contain both sum and max
        var outerAggs = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("binary agg expressions should fold into a single outer Aggregate", outerAggs, hasSize(1));

        var aggregate = outerAggs.getFirst();
        // Aggregates should contain both sum and max
        assertThat(aggregate.aggregates().stream().filter(e -> e.anyMatch(Sum.class::isInstance)).count(), equalTo(1L));
        assertThat(aggregate.aggregates().stream().filter(e -> e.anyMatch(Max.class::isInstance)).count(), equalTo(1L));
    }

    public void testBinaryAcrossSeriesAggregationsDoNotLoseReferences() {
        // Verifies that both aggregate expressions are preserved when folding (using different fields)
        var plan = planPromql("PROMQL index=k8s step=1m ratio=(sum(network.total_bytes_in) / max(network.bytes_in))");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("ratio", "step")));

        var outerAggs = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("both aggregations should be folded into single outer Aggregate", outerAggs, hasSize(1));

        var aggregate = outerAggs.getFirst();
        assertThat(aggregate.aggregates().stream().filter(e -> e.anyMatch(Sum.class::isInstance)).count(), equalTo(1L));
        assertThat(aggregate.aggregates().stream().filter(e -> e.anyMatch(Max.class::isInstance)).count(), equalTo(1L));
    }

    /** Translates as a join of independent pipelines matched on label containers, which takes the container functions. */
    public void testBinaryScalarAndNestedAggregation() {
        String query = "PROMQL index=k8s step=1m result=(scalar(network.bytes_in) * 100 / count(count by (pod) (network.total_bytes_in)))";
        if (containerFunctions()) {
            planPromql(query);
            return;
        }
        VerificationException e = assertThrows(VerificationException.class, () -> planPromql(query));
        assertThat(e.getMessage(), containsString("binary expressions with nested aggregations are not supported at this time"));
    }

    /**
     * Prometheus evaluates each operand on its own, so in an instant query an instant selector looks back the lookback
     * delta whatever range the other operand reads. With the label container functions operands reading different windows
     * are pipelines of their own, each bucketed by its own window; without them they share one aggregate, bucketed by the
     * range.
     */
    public void testInstantQueryOperandsReadTheirOwnWindows() {
        var plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:26:00Z\" result=(network.eth0.tx - max_over_time(network.eth0.tx[10m]))"
        );
        if (containerFunctions()) {
            assertThat(plan.collect(HashJoin.class), hasSize(1));
            assertThat(instantBuckets(plan), containsInAnyOrder(PromqlCommand.DEFAULT_LOOKBACK, Duration.ofMinutes(10)));
        } else {
            assertThat(plan.collect(HashJoin.class), hasSize(0));
            assertThat(instantBuckets(plan), equalTo(List.of(Duration.ofMinutes(10))));
        }
    }

    /** Operands joined for their different offsets read their own windows too, here one shorter than the lookback delta. */
    public void testInstantQueryOffsetOperandsReadTheirOwnWindows() {
        String query = "PROMQL index=k8s time=\"2024-05-10T00:26:00Z\" "
            + "result=(network.eth0.tx - max_over_time(network.eth0.tx[2m] offset 4m))";
        if (containerFunctions()) {
            var plan = planPromql(query);
            assertThat(plan.collect(HashJoin.class), hasSize(1));
            assertThat(instantBuckets(plan), containsInAnyOrder(PromqlCommand.DEFAULT_LOOKBACK, Duration.ofMinutes(2)));
            return;
        }
        VerificationException e = assertThrows(VerificationException.class, () -> planPromql(query));
        assertThat(e.getMessage(), containsString("binary expressions with different offsets are not supported at this time"));
    }

    /** Operands reading one window fold into one aggregate, and a range query buckets by its step whatever the windows. */
    public void testOperandsOfOneBucketShareAnAggregate() {
        String instant = "PROMQL index=k8s time=\"2024-05-10T00:26:00Z\" ";
        for (String query : List.of(
            instant + "result=(max_over_time(network.eth0.tx[10m]) - min_over_time(network.eth0.tx[10m]))",
            instant + "result=(network.eth0.tx - network.eth0.rx)",
            "PROMQL index=k8s step=1m result=(network.eth0.tx - max_over_time(network.eth0.tx[10m]))"
        )) {
            var plan = planPromql(query);
            assertThat(query, plan.collect(HashJoin.class), hasSize(0));
            assertThat(query, plan.collect(TimeSeriesAggregate.class), hasSize(1));
        }
    }

    /**
     * A {@code scalar()} of a vector beside a vector without labels, or beside another scalar, shares their aggregate as it
     * does without the label container functions: where the vector of the scalar has no element the aggregate still has the
     * step, for which the scalar is NaN as in Prometheus. Only a vector with labels takes the join, which broadcasts the
     * scalar to its series.
     */
    public void testScalarOfVectorSharesTheAggregateOfAnOperandWithoutLabels() {
        for (String query : List.of(
            "sum(network.eth0.tx) * scalar(network.eth0.rx{pod=\"one\"})",
            "vector(1) + scalar(network.eth0.rx{pod=\"one\"})",
            "scalar(network.eth0.tx{pod=\"one\"}) + scalar(network.eth0.rx{pod=\"two\"})"
        )) {
            var plan = planPromql("PROMQL index=k8s step=1m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(0));
            assertThat(query, plan.collect(TimeSeriesAggregate.class), hasSize(1));
        }
        String labeled = "PROMQL index=k8s step=1m result=(sum by (cluster) (network.eth0.tx) * scalar(network.eth0.rx{pod=\"one\"}))";
        if (containerFunctions()) {
            assertThat(planPromql(labeled).collect(HashJoin.class), hasSize(1));
            return;
        }
        VerificationException e = assertThrows(VerificationException.class, () -> planPromql(labeled));
        assertThat(
            e.getMessage(),
            containsString("binary operations between scalar() of a vector and a vector with labels are not supported at this time")
        );
    }

    /**
     * A {@code scalar()} has no row at a step where its vector has no element, and Prometheus answers NaN there for every
     * series of the other operand. So the join that broadcasts a scalar keeps the rows of the vector no row of the scalar
     * matches, and reads NaN for the scalar on them. A {@code scalar()} of a metric no index maps broadcasts the same way,
     * though it is still unresolved when the operator is translated. Vectors keep matching series for series. Without the
     * label container functions no scalar joins: the verifier rejects one beside a vector with labels, of a mapped metric
     * as in {@link #testScalarOfVectorSharesTheAggregateOfAnOperandWithoutLabels} or of an unmapped one as here.
     */
    public void testJoinedScalarKeepsTheRowsOfTheVector() {
        if (containerFunctions() == false) {
            String unmapped = "PROMQL index=k8s step=1m result=(network.eth0.tx / scalar(nonexistent_metric))";
            VerificationException e = assertThrows(VerificationException.class, () -> planPromql(unmapped));
            assertThat(
                e.getMessage(),
                containsString("binary operations between an aggregated and a raw vector are not supported at this time")
            );
            return;
        }
        for (String query : List.of(
            "sum by (cluster) (network.eth0.tx) * scalar(network.eth0.rx{pod=\"one\"})",
            "scalar(network.eth0.rx{pod=\"one\"}) - network.eth0.tx",
            "sum by (cluster) (network.eth0.tx) + scalar(nonexistent_metric)",
            "network.eth0.tx / scalar(nonexistent_metric)"
        )) {
            var plan = planPromql("PROMQL index=k8s step=1m result=(" + query + ")", false);
            List<HashJoin> joins = plan.collect(HashJoin.class);
            assertThat(query, joins, hasSize(1));
            HashJoin join = joins.getFirst();
            assertThat(query, join.kind(), equalTo(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER));
            assertThat(query, join.leftFields(), hasSize(1));
            assertThat(query, join.addedFields(), hasSize(1));
            Attribute scalar = join.addedFields().getFirst();
            List<Coalesce> reads = new ArrayList<>();
            plan.forEachExpressionDown(Coalesce.class, reads::add);
            assertThat(query, reads, hasSize(1));
            assertThat(query, reads.getFirst().children().getFirst().semanticEquals(scalar), equalTo(true));
            Literal missing = as(reads.getFirst().children().getLast(), Literal.class);
            assertThat(query, (Double) missing.value(), equalTo(Double.NaN));
        }
        var matched = planPromql("PROMQL index=k8s step=1m result=(network.eth0.tx - network.eth0.tx offset 5m)", false);
        assertThat(matched.collect(HashJoin.class).getFirst().kind(), equalTo(HashJoin.Kind.PROMQL_ONE_TO_ONE));
        // A scalar of an unmapped metric is one wherever it stands: inside scalar arithmetic, under an aggregate, beside a
        // scalar or a vector that is unmapped too. The plans resolve, and every join left in them has its fields bound.
        for (String query : List.of(
            "network.eth0.tx + (scalar(nonexistent_metric) + 1)",
            "network.eth0.tx * (scalar(sum(network.eth0.rx)) + scalar(nonexistent_metric))",
            "sum by (cluster) (network.eth0.tx) + scalar(nonexistent_metric) + scalar(nonexistent_metric)",
            "sum(network.eth0.tx + scalar(nonexistent_metric))",
            "scalar(nonexistent_metric) + scalar(sum(network.eth0.rx))",
            "nonexistent_metric * scalar(nonexistent_metric)"
        )) {
            for (boolean optimize : new boolean[] { false, true }) {
                for (HashJoin join : planPromql("PROMQL index=k8s step=1m result=(" + query + ")", optimize).collect(HashJoin.class)) {
                    assertThat(query, join.leftFields().stream().allMatch(Attribute::resolved), equalTo(true));
                    assertThat(query, join.rightFields().stream().allMatch(Attribute::resolved), equalTo(true));
                    assertThat(query, join.addedFields().stream().allMatch(Attribute::resolved), equalTo(true));
                }
            }
        }
    }

    /**
     * Two scalars that share no aggregate, as a {@code scalar()} of an aggregate or two at different offsets, join on the
     * steps of the command. A scalar has a value at every step, NaN where its vector has no single element, so the result
     * keeps every step whichever operand has no row there, as Prometheus' does: the steps probe, and each operand builds.
     * Probing the right operand, the result lost the steps where it had no row and kept those where the left one had none.
     */
    public void testJoinedScalarsKeepEveryStep() {
        assumeTrue("the label container functions are required", containerFunctions());
        for (String query : List.of(
            "scalar(max(network.eth0.tx)) + scalar(nonexistent_metric)",
            "scalar(nonexistent_metric) + scalar(max(network.eth0.tx))",
            "scalar(max(network.eth0.tx)) / scalar(max(network.eth0.tx offset 15m))"
        )) {
            for (String time : List.of(
                "start=\"2024-05-10T00:00:00Z\" end=\"2024-05-10T00:20:00Z\" step=5m",
                "time=\"2024-05-10T00:20:00Z\""
            )) {
                var plan = planPromql("PROMQL index=k8s " + time + " result=(" + query + ")", false);
                List<HashJoin> joins = plan.collect(HashJoin.class);
                assertThat(query, joins, hasSize(2));
                HashJoin onSteps = as(joins.getFirst().left(), HashJoin.class);
                assertThat(query, as(onSteps.left(), MvExpand.class).child(), instanceOf(Row.class));
                List<Attribute> scalars = new ArrayList<>();
                for (HashJoin join : joins) {
                    assertThat(query, join.kind(), equalTo(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER));
                    assertThat(query, join.leftFields(), equalTo(List.of(onSteps.left().output().getFirst())));
                    scalars.addAll(join.addedFields());
                }
                List<Coalesce> reads = new ArrayList<>();
                plan.forEachExpressionDown(Coalesce.class, reads::add);
                assertThat(query, reads, hasSize(2));
                for (Coalesce read : reads) {
                    assertThat(query, scalars.stream().anyMatch(read.children().getFirst()::semanticEquals), equalTo(true));
                }
            }
        }
    }

    /**
     * An operator composed over an aggregate its operands share learns only from the translated operands that they share
     * none, and the join it falls back to translates them again as pipelines of their own. The translation remembers that
     * outcome per operator, so the operators below are not asked twice in each of the two translations, and a chain of such
     * operators translates in a time polynomial in its length. Asked twice at every operator, the work doubled with each
     * operand: the first operand of the 40 here would be translated more than 2^38 times, which no run of this test would
     * see the end of. That is why the test is a long chain and not a count of translations: the count would need a hook in
     * the translation, the chain needs none.
     */
    public void testChainOfJoinedOperandsDoesNotDoubleTheTranslation() {
        assumeTrue("the label container functions are required", containerFunctions());
        int operands = 40;
        String selector = "network.eth0.tx{cluster=\"qa\"}";
        String range = "max_over_time(" + selector + "[10m])";
        String without = "sum without (pod) (network.eth0.tx)";
        // A raw operand beside one that joins operands of its own, and two aggregates that group by a label container.
        String rawLeft = "(" + selector + " + " + range + ")";
        String rawRight = rawLeft;
        String withoutLeft = "(" + without + " + " + without + ")";
        String withoutRight = withoutLeft;
        for (int i = 2; i < operands; i++) {
            rawLeft = rawLeft + " + " + range;
            rawRight = range + " + (" + rawRight + ")";
            withoutLeft = withoutLeft + " + " + without;
            withoutRight = without + " + (" + withoutRight + ")";
        }
        for (String query : List.of(rawLeft, rawRight, withoutLeft, withoutRight)) {
            var plan = planPromql("PROMQL index=k8s time=\"2024-05-10T00:26:00.000Z\" result=(" + query + ")", false);
            assertThat(plan.collect(HashJoin.class), hasSize(operands - 1));
        }
    }

    /**
     * A filter that reads only the scalar's side of its join, as the comparison of a constant vector with the scalar does,
     * stays above the join. Copied into the scalar's pipeline it sinks below the projection there, the join never looks
     * filtered, and the optimizer would copy it again on every pass until it gives up.
     */
    public void testFilterOnJoinedScalarAloneDoesNotLoopTheOptimizer() {
        assumeTrue("the label container functions are required", containerFunctions());
        var analyzed = planPromql(
            "PROMQL index=k8s step=1m result=(sum by (cluster) (network.eth0.tx) * scalar(network.eth0.rx{pod=\"one\"}))",
            false
        );
        var filtered = analyzed.transformUp(HashJoin.class, join -> {
            var scalar = new Coalesce(join.source(), join.addedFields().getFirst(), List.of(Literal.fromDouble(join.source(), Double.NaN)));
            return new Filter(join.source(), join, lessThanOf(Literal.fromDouble(join.source(), 5.0), scalar));
        });
        var optimized = logicalOptimizerWithLatestVersion.optimize(filtered);
        HashJoin join = optimized.collect(HashJoin.class).getFirst();
        assertThat(join.kind(), equalTo(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER));
        assertThat(
            join.right().anyMatch(p -> p instanceof Filter filter && filter.condition().anyMatch(Coalesce.class::isInstance)),
            equalTo(false)
        );
        assertThat(
            optimized.anyMatch(p -> p instanceof Filter filter && filter.condition().anyMatch(Coalesce.class::isInstance)),
            equalTo(true)
        );
    }

    /**
     * An operand over a metric no index maps still holds attributes the analyzer has not bound when a join takes it as its
     * build side. Renamed in place they are never bound, and the join is left with an unbound value among its added fields,
     * so with the label container functions only its value moves under a name of its own, pinned for the join.
     */
    public void testJoinedOperandOverUnmappedMetricIsBound() {
        assumeTrue("the label container functions are required", containerFunctions());
        for (String query : List.of(
            "sum by (cluster) (network.eth0.tx) + scalar(nonexistent_metric)",
            "count_values(\"v\", network.eth0.tx) + scalar(nonexistent_metric)",
            "sum by (cluster) (network.eth0.tx) - count(count by (cluster) (nonexistent_metric))",
            "vector(1) * on () absent(nonexistent_metric)"
        )) {
            String promql = "PROMQL index=k8s step=1m start=\"2024-05-10T00:00:00Z\" end=\"2024-05-10T00:20:00Z\" result=(" + query + ")";
            List<HashJoin> joins = planPromql(promql, false).collect(HashJoin.class);
            assertThat(query, joins, hasSize(1));
            for (boolean optimize : new boolean[] { false, true }) {
                for (HashJoin join : planPromql(promql, optimize).collect(HashJoin.class)) {
                    assertThat(query, join.leftFields().stream().allMatch(Attribute::resolved), equalTo(true));
                    assertThat(query, join.rightFields().stream().allMatch(Attribute::resolved), equalTo(true));
                    assertThat(query, join.addedFields().stream().allMatch(Attribute::resolved), equalTo(true));
                }
            }
        }
    }

    /**
     * A branch translated on its own defines its step under an id of its own. {@code time()} in such a branch reads that
     * step: the optimizer fails a plan reading a step no child defines.
     */
    public void testTimeInAnOperandTranslatedOnItsOwn() {
        assumeTrue("the label container functions are required", containerFunctions());
        for (String query : List.of(
            "(network.eth0.tx + time()) - network.eth0.tx offset 5m",
            "sum by (cluster) (network.eth0.tx + time()) / on(cluster) sum by (cluster) (network.eth0.rx)",
            "(network.eth0.tx + time()) or network.cost"
        )) {
            planPromql("PROMQL index=k8s step=1m result=(" + query + ")");
        }
    }

    /**
     * A vector that reads no source, as {@code vector(1)}, has one element without labels. Beside a vector with labels it
     * matches on labels like any vector, so it joins; beside a vector without labels it folds into that one's aggregate.
     * Without the label container functions it folds into every vector, as a scalar does.
     */
    public void testConstantVectorMatchesOnLabels() {
        for (String query : List.of(
            "network.eth0.tx + vector(1)",
            "vector(1) + network.eth0.tx",
            "max_over_time(network.eth0.tx[5m]) * vector(time())"
        )) {
            var plan = planPromql("PROMQL index=k8s step=1m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(containerFunctions() ? 1 : 0));
        }
        var plan = planPromql("PROMQL index=k8s step=1m result=(sum(network.eth0.tx) + vector(1))");
        assertThat(plan.collect(HashJoin.class), hasSize(0));
    }

    /**
     * An operand that joins operands of its own, for a constant vector beside labels or for the windows they read, shares no
     * aggregate with an operand that still reads its series: the operator joins the two as well. A scalar reading no source
     * stays an expression over the join.
     */
    public void testOperandBesideJoinedOperandsJoins() {
        for (String query : List.of(
            "network.eth0.tx * (network.eth0.tx + vector(1))",
            "(network.eth0.tx + vector(1)) * network.eth0.tx",
            "abs(network.eth0.tx + vector(1)) * max_over_time(network.eth0.tx[5m])"
        )) {
            var plan = planPromql("PROMQL index=k8s step=1m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(containerFunctions() ? 2 : 0));
        }
        var plan = planPromql(
            "PROMQL index=k8s time=\"2024-05-10T00:26:00Z\" "
                + "result=(max_over_time(network.eth0.tx[10m]) - (network.eth0.tx + min_over_time(network.eth0.tx[10m])))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(containerFunctions() ? 2 : 0));
        plan = planPromql("PROMQL index=k8s step=1m result=((network.eth0.tx + vector(1)) * 2)");
        assertThat(plan.collect(HashJoin.class), hasSize(containerFunctions() ? 1 : 0));
    }

    private static List<Duration> instantBuckets(LogicalPlan plan) {
        return plan.collect(TimeSeriesAggregate.class)
            .stream()
            .map(aggregate -> (Duration) aggregate.timeBucket().buckets().fold(FoldContext.small()))
            .toList();
    }

    public void testNestedBinaryAggregationsWithScalar() {
        // Pattern: (agg op agg) op scalar
        var plan = planPromql("PROMQL index=k8s step=1m result=(sum(network.total_bytes_in) / max(network.total_bytes_in) * 100)");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));

        var outerAggs = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("all aggregations should fold into single outer Aggregate", outerAggs, hasSize(1));
    }

    public void testBinaryFilteredRateAggregationsDoNotLoseReferences() {
        var plan = planPromql(
            "PROMQL index=k8s step=10m value=("
                + "sum(rate(network.total_bytes_in{network.bytes_in =~\"1..\"}[10m])) / sum(rate(network.total_bytes_in[10m])) * 100)"
        );
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("value", "step")));

        var outerAggs = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("both rate sums should fold into single outer Aggregate", outerAggs, hasSize(1));

        var aggregate = outerAggs.getFirst();
        assertThat(aggregate.aggregates().stream().filter(e -> e.anyMatch(Sum.class::isInstance)).count(), equalTo(2L));
    }

    public void testFunctionOnBinaryAggregations() {
        // Pattern: func(agg op agg) - tests that Eval nodes for function are preserved
        var plan = planPromql("PROMQL index=k8s step=1m result=(ceil(sum(network.total_bytes_in) / max(network.total_bytes_in)))");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));

        var outerAggs = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("aggregations should fold into single outer Aggregate", outerAggs, hasSize(1));

        // Verify ceil is applied via Eval
        var evals = plan.collect(Eval.class);
        assertThat("should have Eval nodes for ceil and value conversion", evals.size(), org.hamcrest.Matchers.greaterThanOrEqualTo(1));
    }

    public void testBinaryAggregationsWithAddition() {
        // Two aggregates combined with addition
        var plan = planPromql("PROMQL index=k8s step=1m result=(sum(network.total_bytes_in) + max(network.total_bytes_in))");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));

        var outerAggs = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("all aggregations should fold into single outer Aggregate", outerAggs, hasSize(1));
    }

    public void testComparisonAcrossSeriesWithScalar() {
        var plan = planPromql("PROMQL index=k8s step=1m max(network.eth0.rx) > 1000");
        GreaterThan gt = plan.collect(Filter.class)
            .stream()
            .flatMap(f -> f.condition().collect(GreaterThan.class).stream())
            .findFirst()
            .orElseThrow();
        assertThat(gt.left().sourceText(), equalTo("max(network.eth0.rx)"));
        assertThat(as(gt.right(), Literal.class).fold(null), equalTo(1000.0));

        Aggregate acrossSeries = plan.collect(Aggregate.class).getFirst();
        Max max = as(Alias.unwrap(acrossSeries.aggregates().getFirst()), Max.class);
        assertThat(as(max.field(), ReferenceAttribute.class).sourceText(), equalTo("network.eth0.rx"));
    }

    /**
     * A filter comparison drops series after its own aggregate, so an operator over it cannot fold its operands into one
     * aggregate: each operand keeps its filter and the two pair on their labels.
     */
    public void testFilterComparisonOperandsJoin() {
        assumeTrue("comparisons below the top level require the label container functions", containerFunctions());
        for (var query : Map.of(
            "(sum by (cluster) (network.eth0.tx) > 1) + (sum by (cluster) (network.cost) > 2)",
            2,
            "sum by (cluster) (network.eth0.tx) + (sum by (cluster) (network.cost) > 2)",
            1,
            "sum by (cluster) (network.eth0.tx) + sum by (cluster) (network.cost > 2)",
            1,
            "count(network.eth0.tx > 1) / count(network.eth0.tx)",
            1,
            "(network.eth0.tx > 1) + network.eth0.tx",
            1,
            "abs(network.eth0.tx > 1) - max_over_time(network.eth0.tx[5m])",
            1,
            "(sum by (cluster) (network.eth0.tx) > 1) > bool (sum by (cluster) (network.cost) > 2)",
            2
        ).entrySet()) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query.getKey() + ")");
            assertThat(query.getKey(), plan.collect(HashJoin.class), hasSize(1));
            long filters = plan.collect(Filter.class).stream().mapToLong(f -> f.condition().collect(GreaterThan.class).size()).sum();
            assertEquals(query.getKey(), (long) query.getValue(), filters);
        }
    }

    /**
     * A vector that reads no source stays an expression of the step under a filter comparison too, so the query folds into
     * the step relation and has an element at every step, whether the index holds a sample there or not.
     */
    public void testFilterComparisonOfConstantVectorDoesNotTouchIndex() {
        for (String query : List.of("vector(1) > 0", "0 < vector(1)", "vector(time()) >= time() - 1")) {
            if (query.endsWith("> 0") == false && containerFunctions() == false) {
                // a scalar on the left, or a computed one, compares only with the label container functions
                continue;
            }
            var plan = planPromql(
                "PROMQL index=k8s start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T00:02:00Z\" step=1m result=(" + query + ")",
                false,
                false
            );
            Row row = plan.collect(Row.class).getFirst();
            assertThat(
                query,
                ((Literal) row.fields().getFirst().child()).value(),
                equalTo(List.of(1735689600000L, 1735689660000L, 1735689720000L))
            );
            assertThat(query, plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));
            assertNoIndexBackedPromqlPlan(plan);
        }
    }

    /** scalar() of a constant vector that has no element, where its filter comparison fails, is NaN, as in Prometheus. */
    public void testScalarOfFailedConstantComparisonIsNaN() {
        assumeTrue("comparisons below the top level need the label container functions", containerFunctions());
        assertConstantResult("scalar(vector(1) > 2)", notANumber());
        assertConstantResult("scalar(vector(3) > 2)", equalTo(3.0));
    }

    /** Without a range to fold the steps of, the comparison of a constant vector folds to the value it keeps. */
    public void testFilterComparisonOfConstantVectorFolds() {
        assertConstantResult("vector(3) > 2", equalTo(3.0));
        if (containerFunctions()) {
            assertConstantResult("2 < vector(3)", equalTo(3.0));
        }
    }

    /**
     * A filter comparison of a constant vector against a {@code scalar()} read from the source filters on the joined scalar
     * alone. The filter stays above the join: copied into the join's build side it would be copied again on every pass of
     * the optimizer.
     */
    public void testFilterComparisonOfConstantVectorAgainstJoinedScalarPlans() {
        assumeTrue("comparisons against scalar() require the label container functions", containerFunctions());
        for (String query : List.of(
            "vector(5) < scalar(sum(network.eth0.tx))",
            "vector(5) > scalar(sum(network.eth0.tx))",
            "scalar(sum(network.eth0.tx)) >= vector(5)",
            "abs(vector(5)) == scalar(sum(network.eth0.tx))",
            "sum(vector(5) < scalar(sum(network.eth0.tx)))"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(1));
        }
    }

    /**
     * A {@code scalar()} over an aggregate is a table of its own: a filter over the vector's plan has no column of it to
     * read, so the comparison joins it on the step, in a range and in an instant query, the scalar on either side.
     */
    public void testFilterComparisonAgainstScalarTableJoins() {
        assumeTrue("comparisons against scalar() require the label container functions", containerFunctions());
        for (String query : List.of(
            "network.eth0.tx > scalar(max(vector(500)))",
            "scalar(max(vector(500))) < network.eth0.tx",
            "sum(network.eth0.tx) > scalar(sum(vector(500)))",
            "sum by (cluster) (network.eth0.tx) > scalar(sum(vector(500))) * 2",
            "sum by (cluster) (network.eth0.tx > scalar(max(vector(500))))",
            "vector(5) > scalar(max(vector(500)))"
        )) {
            for (String time : List.of("step=5m", "time=\"2024-05-10T00:10:00Z\"")) {
                LogicalPlan plan = planPromql("PROMQL index=k8s " + time + " result=(" + query + ")");
                assertThat(query, plan.collect(HashJoin.class), hasSize(1));
            }
        }
    }

    /**
     * A {@code scalar()} of a vector that reads no source and is no literal either, alone or filtered, plans under a
     * comparison whichever way it translates: read in place where it is an expression of the step, joined where it is a
     * table of its own.
     */
    public void testFilterComparisonAgainstScalarOfConstantVectorPlans() {
        assumeTrue("comparisons against scalar() require the label container functions", containerFunctions());
        for (String query : List.of(
            "network.eth0.tx < scalar(vector(time()))",
            "scalar(vector(time())) > network.eth0.tx",
            "sum(network.eth0.tx) < scalar(vector(time()))",
            "sum by (cluster) (network.eth0.tx) < scalar(hour(vector(time()))) + 400",
            "network.eth0.tx != scalar(hour(vector(time())) > 30)",
            "count(network.eth0.tx < scalar(vector(time())))",
            "network.eth0.tx < scalar(vector(time())) or network.cost",
            "vector(time()) > scalar(vector(time())) - 1"
        )) {
            for (String time : List.of("step=5m", "time=\"2024-05-10T00:10:00Z\"")) {
                LogicalPlan plan = planPromql("PROMQL index=k8s " + time + " result=(" + query + ")");
                assertThat(query, plan.output().getFirst().name(), equalTo("result"));
            }
        }
    }

    private static void assertInstantConstFolded(LogicalPlan plan, List<Long> expectedSteps) {
        Row row = plan.collect(Row.class).getFirst();
        assertThat(((Literal) row.fields().getLast().child()).value(), equalTo(expectedSteps));
        assertThat(plan.collect(MvExpand.class), hasSize(1));
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step")));
        assertNoIndexBackedPromqlPlan(plan);
    }

    public void testVectorMatchOnProducesInnerJoin() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // `on (cluster)` matches 1:1 on cluster + step; no group_left/right so the join enforces uniqueness.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) / on (cluster) sum by (cluster) (network.eth0.rx))"
        );
        var joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        HashJoin join = joins.getFirst();
        assertThat(join.unique(), equalTo(true));
        assertThat(join.leftFields().getFirst().name(), equalTo("step"));
        assertThat(keyedLabels(join.left()), containsInAnyOrder("cluster"));
        assertThat(keyedLabels(join.right()), containsInAnyOrder("cluster"));
    }

    public void testNestedVectorMatchUsesCurrentOperandLabels() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=((sum by (cluster) (network.eth0.tx) / on (cluster) "
                + "sum by (cluster) (network.eth0.rx)) / ignoring (pod) sum by (cluster, region) (network.eth0.rx))"
        );
        var joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(2));
        joins.forEach(join -> assertFalse(join.leftFields().stream().map(Attribute::name).toList().contains("region")));
    }

    public void testVectorMatchGroupLeftIsManyToOne() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // group_left: LHS is the "many"/probe side, RHS the "one"/build side; the join is not unique.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster, pod) (network.eth0.tx) "
                + "/ on (cluster) group_left sum by (cluster) (network.eth0.rx))"
        );
        var joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        HashJoin join = joins.getFirst();
        assertThat(join.unique(), equalTo(false));
        assertThat(keyedLabels(join.left()), containsInAnyOrder("cluster"));
        assertThat(keyedLabels(join.right()), containsInAnyOrder("cluster"));
    }

    public void testGroupLeftDoesNotExposeUnlistedBuildLabels() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) "
                + "/ ignoring (pod) group_left sum by (cluster, region) (network.eth0.rx))"
        );
        assertFalse(plan.output().stream().map(Attribute::name).toList().contains("region"));
    }

    public void testVectorMatchGroupRightSwapsInputs() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // group_right: RHS is the "many" side, so the inputs are swapped to keep the "one" side as the build (join right).
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) "
                + "/ on (cluster) group_right sum by (cluster, pod) (network.eth0.rx))"
        );
        var joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        HashJoin join = joins.getFirst();
        assertThat(join.unique(), equalTo(false));
        // After the swap the probe (left of the join) is the RHS "many" side, grouped by (cluster, pod).
        assertThat(keyedLabels(join.left()), containsInAnyOrder("cluster"));
    }

    public void testVectorMatchComparisonBoolProducesInnerJoin() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // `> bool on (cluster)` compares two vectors and yields 1.0/0.0 for each matched pair (no rows dropped).
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) > bool on (cluster) sum by (cluster) (network.eth0.rx))"
        );
        var joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        assertThat(keyedLabels(joins.getFirst().left()), containsInAnyOrder("cluster"));
    }

    public void testVectorMatchComparisonFilterProducesInnerJoinAndFilter() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // `> on (cluster)` (no bool) keeps the LHS series where the comparison holds; the comparison becomes a Filter.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) > on (cluster) sum by (cluster) (network.eth0.rx))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
        boolean hasGreaterThanFilter = plan.collect(Filter.class)
            .stream()
            .anyMatch(f -> f.condition().anyMatch(GreaterThan.class::isInstance));
        assertTrue("expected a Filter carrying the > comparison", hasGreaterThanFilter);
    }

    /**
     * A filter comparison with {@code group_left} or {@code group_right} compares its operands' values above the check that
     * fails a match leaving two series with one label set, as Prometheus matches before it compares. The result's value is
     * named like an operand's, so it is defined above the check too: below it, it would hide that operand's value from
     * the comparison. Without the label container functions the match plans without the check, as before them.
     */
    public void testVectorMatchComparisonFilterWithGroupModifierComparesAboveTheUniqueSeriesCheck() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        for (String query : List.of(
            "sum by (cluster, pod) (network.eth0.tx) > on (cluster) group_left sum by (cluster) (network.eth0.rx)",
            "sum by (cluster) (network.eth0.tx) > on (cluster) group_right sum by (cluster, pod) (network.eth0.rx)",
            "sum by (cluster, pod) (network.eth0.tx) > ignoring (pod) group_left (region) sum by (cluster) (network.eth0.rx)",
            "count by (cluster) (sum by (cluster, pod) (network.eth0.tx) > on (cluster) group_left sum by (cluster) (network.eth0.rx))"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(1));
            Filter comparison = plan.collect(Filter.class)
                .stream()
                .filter(f -> f.condition().anyMatch(GreaterThan.class::isInstance))
                .findFirst()
                .orElseThrow();
            assertThat(query, comparison.collect(DistinctBy.class), hasSize(containerFunctions() ? 1 : 0));
        }
    }

    public void testBinaryOperatorWithDifferentGroupingKeysTranslatesAsJoin() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // sum by (cluster) (...) + sum by (pod) (...) can't fold into one aggregate; it translates as a default-match
        // join whose full-label-set keys never coincide, so it evaluates to the empty vector like Prometheus.
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) + sum by (pod) (network.eth0.rx))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
    }

    public void testVectorMatchOnLabelAbsentFromBothOperandsJoinsOnStep() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // on (pod) references a label neither operand exposes (both are sum by (cluster)). PromQL matches an absent
        // label as the empty string on both sides, so it cannot discriminate: the key set degrades to step only, and a
        // resulting many-to-many match surfaces as the runtime's unique-build-key error, exactly like Prometheus.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) / on (pod) sum by (cluster) (network.eth0.rx))"
        );
        var joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        assertThat(
            joins.getFirst().leftFields().stream().map(Attribute::name).toList(),
            containsInAnyOrder("step", PackDims.PACKED_FIELD_NAME)
        );
    }

    /** Translates as a join of independent pipelines matched on label containers, which takes the container functions. */
    /**
     * Two aggregates grouping by a label container, as two {@code without} over the same labels, each define a container of
     * their own, which the plan of the other does not hold: they do not fold into one aggregate but pair on their labels.
     */
    public void testAggregatesGroupingByALabelContainerJoin() {
        assumeTrue("binary operators over without require the label container functions", containerFunctions());
        for (String query : List.of(
            "sum without (pod) (network.eth0.tx) / max without (pod) (network.eth0.tx)",
            "sum without (pod) (network.eth0.tx) + sum without (pod) (network.cost)"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(1));
            assertThat(
                query,
                plan.output().stream().map(Attribute::name).toList(),
                equalTo(List.of("result", "step", MetadataAttribute.TIMESERIES))
            );
        }
    }

    /**
     * A one-to-one match names every label of its result where it lists them, as {@code on (cluster, pod)} does, or where its
     * left operand names its own: like a {@code by} its table is those label columns and no label container, whatever its
     * operands carry. A {@code without} over it regroups the remaining columns.
     */
    public void testWithoutOverAMatchNamingEveryLabelKeepsTheRemainingLabels() {
        assumeTrue("a match over raw operands requires the label container functions", containerFunctions());
        Map<String, List<String>> labels = Map.of(
            "sum without (pod) (network.eth0.tx / on (cluster, pod) network.eth0.rx)",
            List.of("cluster"),
            "sum without (pod) (abs(network.eth0.tx / on (cluster, pod) network.eth0.rx) * 2)",
            List.of("cluster"),
            "avg without (cluster) (sum without (region) (network.eth0.tx) / on (cluster, pod) sum by (cluster, pod) (network.eth0.rx))",
            List.of("pod"),
            "max without (region) (sum by (cluster, region) (network.eth0.tx) / ignoring (pod) sum without (pod) (network.eth0.rx))",
            List.of("cluster"),
            "count without () (network.eth0.tx / on (cluster, pod) network.eth0.rx)",
            List.of("cluster", "pod"),
            "sum without (pod) (sum without (region) (network.eth0.tx / on (cluster, pod, region) network.eth0.rx))",
            List.of("cluster")
        );
        labels.forEach((query, expected) -> {
            List<String> names = planPromql("PROMQL index=k8s step=5m result=(" + query + ")").output()
                .stream()
                .map(Attribute::name)
                .toList();
            assertThat(query, names.subList(0, 2), equalTo(List.of("result", "step")));
            assertThat(query, names.subList(2, names.size()), containsInAnyOrder(expected.toArray()));
        });
    }

    /**
     * A match naming every label of its result pairs with an operand naming its labels on those columns alone: both sides of
     * the join are keyed on the same labels, with no label container on one of them.
     */
    public void testMatchNamingEveryLabelPairsOnItsLabelColumns() {
        assumeTrue("a match over raw operands requires the label container functions", containerFunctions());
        for (String query : List.of(
            "(network.eth0.tx / on (cluster, pod) network.eth0.rx) + ignoring (region) sum by (cluster, pod) (network.cost)",
            "(sum by (cluster, pod) (network.eth0.tx) / on (cluster, pod) network.eth0.rx) + sum by (cluster, pod) (network.cost)",
            "sum by (cluster, pod) (network.cost) - ignoring (region) (network.eth0.tx / on (cluster, pod) network.eth0.rx)"
        )) {
            HashJoin join = planPromql("PROMQL index=k8s step=5m result=(" + query + ")").collect(HashJoin.class).getFirst();
            assertThat(query, keyedLabels(join.left()), containsInAnyOrder("cluster", "pod"));
            assertThat(query, keyedLabels(join.right()), containsInAnyOrder("cluster", "pod"));
        }
    }

    /**
     * Operands that carry no metric name match on {@code __name__} as Prometheus does. It is absent on both sides, so each
     * side keys a null for it beside the other labels of the list, a group modifier copies nothing for it, and the match
     * is the one without it. That is how such a match planned before the label container functions, and it plans so with
     * them too, on a source that stores the name as on one that does not.
     */
    public void testMatchingOnMetricNameBetweenOperandsWithoutOne() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        String oneToOne = "sum by (cluster) (network.eth0.tx) / on (__name__, cluster) sum by (cluster) (network.eth0.rx)";
        LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + oneToOne + ")");
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step", "cluster")));
        HashJoin join = translatedJoin(oneToOne);
        for (LogicalPlan side : List.of(join.left(), join.right())) {
            assertThat(keyedLabels(side), containsInAnyOrder(LabelMatcher.NAME, "cluster"));
            assertThat(nullFilled(side), equalTo(List.of(LabelMatcher.NAME)));
        }

        // The one side has no name to copy: the join adds its value alone, and the result has the many side's labels.
        for (String comparison : List.of("*", ">")) {
            String grouped = "sum by (cluster, pod) (network.eth0.tx) "
                + comparison
                + " on (cluster) group_left (__name__) sum by (cluster) (network.eth0.rx)";
            join = translatedJoin(grouped);
            assertThat(grouped, join.addedFields(), hasSize(1));
            assertThat(grouped, keyedLabels(join.left()), equalTo(List.of("cluster")));
        }

        for (String promql : List.of(
            "sum by (instance) (node_memory_MemAvailable_bytes) / on (__name__, instance) sum by (instance) (node_memory_MemTotal_bytes)",
            "sum by (instance, job) (node_memory_MemAvailable_bytes) * on (instance) group_left (__name__) "
                + "sum by (instance) (node_memory_MemTotal_bytes)"
        )) {
            assertThat(promql, planPrometheusLayout(promql).collect(HashJoin.class), hasSize(1));
        }
    }

    /** The one {@link HashJoin} of {@code promql} as the translation plans it, before the optimizer. */
    private HashJoin translatedJoin(String promql) {
        List<HashJoin> joins = planPromql("PROMQL index=k8s step=5m result=(" + promql + ")", false).collect(HashJoin.class);
        assertThat(promql, joins, hasSize(1));
        return joins.getFirst();
    }

    /** The key labels a join side defines as nulls, as it lacks them. */
    private static List<String> nullFilled(LogicalPlan joinSide) {
        List<String> labels = new ArrayList<>();
        joinSide.forEachDown(Eval.class, eval -> {
            for (Alias field : eval.fields()) {
                if (field.child() instanceof Literal literal && literal.value() == null) {
                    labels.add(field.name());
                }
            }
        });
        return labels;
    }

    /**
     * Matching on {@code __name__} compares the name the series carry in Prometheus, the metric of each operand's selector,
     * which the label container join writes into the labels it compares and into the label {@code group_left (__name__)}
     * copies, wherever the operand keeps the name: a selector, an aggregate grouping {@code by (__name__)}, a filter
     * comparison or a {@code topk} over one, but not a function that drops it, as {@code abs}. An operand that drops it, as an
     * aggregate grouping by other labels, compares none. A source may store the name for some series only, so the join writes
     * it whatever the mapping holds. Without the label container functions operands name their labels and match on those
     * columns, as they did before them, and raw operands stay rejected.
     */
    public void testMatchingOnMetricNameComparesTheNameTheSeriesCarry() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        String tx = "network.eth0.tx";
        String rx = "network.eth0.rx";
        Map<String, List<List<String>>> named = Map.of(
            "sum by (__name__, cluster) (network.eth0.tx) / on (__name__, cluster) sum by (__name__, cluster) (network.eth0.rx)",
            List.of(List.of(tx), List.of(rx)),
            "sum by (__name__) (network.eth0.tx) / on (__name__) sum by (__name__) (network.eth0.tx)",
            List.of(List.of(tx), List.of(tx)),
            "sum by (cluster) (network.eth0.tx) / on (__name__, cluster) sum by (__name__, cluster) (network.eth0.rx)",
            List.of(List.of(), List.of(rx))
        );
        if (containerFunctions() == false) {
            for (String query : named.keySet()) {
                assertThat(query, planPromql("PROMQL index=k8s step=5m result=(" + query + ")").collect(HashJoin.class), hasSize(1));
            }
            for (String query : List.of(
                "network.eth0.tx / on (__name__) network.eth0.tx",
                "network.eth0.tx / on (__name__) network.eth0.rx"
            )) {
                VerificationException e = assertThrows(
                    query,
                    VerificationException.class,
                    () -> planPromql("PROMQL index=k8s step=5m result=(" + query + ")")
                );
                assertThat(query, e.getMessage(), containsString("vector matching requires operands with concrete label sets"));
            }
            return;
        }
        Map<String, List<List<String>>> queries = new HashMap<>(named);
        queries.putAll(
            Map.of(
                "network.eth0.tx / on (__name__) network.eth0.tx",
                List.of(List.of(tx), List.of(tx)),
                "network.eth0.tx / on (__name__) network.eth0.rx",
                List.of(List.of(tx), List.of(rx)),
                "network.eth0.tx == on (__name__, cluster, pod, region) network.eth0.tx",
                List.of(List.of(tx), List.of(tx)),
                "sum by (cluster) (network.eth0.tx) / on (__name__, cluster) network.eth0.rx",
                List.of(List.of(), List.of(rx)),
                "sum without (pod, region) (network.eth0.tx) / on (__name__, cluster) sum by (cluster) (network.eth0.rx)",
                List.of(List.of(), List.of()),
                "sum by (cluster) (network.eth0.tx) / on (__name__, cluster) "
                    + "topk by (cluster) (1, sum by (__name__, cluster) (network.eth0.rx))",
                List.of(List.of(), List.of(rx)),
                "topk by (cluster) (1, network.eth0.tx) / on (__name__, cluster, pod, region) abs(network.eth0.rx)",
                List.of(List.of(tx), List.of())
            )
        );
        for (var query : queries.entrySet()) {
            HashJoin join = translatedJoin(query.getKey());
            assertThat(query.getKey(), writtenMetricNames(join.left()), equalTo(query.getValue().get(0)));
            assertThat(query.getKey(), writtenMetricNames(join.right()), equalTo(query.getValue().get(1)));
        }
        // A group modifier copying __name__ compares no name: the on list does not hold it.
        for (String query : List.of(
            "count_values by (cluster) (\"__name__\", network.eth0.tx) / on (__name__, cluster) sum by (cluster) (network.eth0.rx)"
        )) {
            HashJoin join = translatedJoin(query);
            assertThat(query, writtenMetricNames(join.left()), equalTo(List.of()));
            assertThat(query, writtenMetricNames(join.right()), equalTo(List.of()));
        }
        // Where the source stores the name the match writes the same one: a pattern over indices of both layouts holds
        // series that store it beside series that do not.
        Map<String, List<String>> stored = Map.of(
            "node_memory_MemAvailable_bytes / on (__name__, instance, job) node_memory_MemTotal_bytes",
            List.of("node_memory_MemAvailable_bytes", "node_memory_MemTotal_bytes"),
            "sum by (__name__, instance) (node_memory_MemTotal_bytes) / on (__name__, instance) "
                + "sum by (__name__, instance) (node_memory_MemTotal_bytes)",
            List.of("node_memory_MemTotal_bytes", "node_memory_MemTotal_bytes")
        );
        for (var query : stored.entrySet()) {
            LogicalPlan plan = planPrometheusLayout(query.getKey());
            assertThat(query.getKey(), plan.collect(HashJoin.class), hasSize(1));
            assertThat(query.getKey(), writtenMetricNames(plan), containsInAnyOrder(query.getValue().toArray()));
        }
        // group_left (__name__) copies the metric the one side's series carry, which a field-per-metric source stores nowhere.
        String copied = "network.eth0.tx > on (cluster, pod, region) group_left (__name__) network.eth0.rx";
        assertThat(copied, writtenMetricNames(planPromql("PROMQL index=k8s step=5m result=(" + copied + ")")), equalTo(List.of(rx)));
    }

    /**
     * The metric names {@code plan} writes into a label container as {@code __name__}, where the series stores none: the value
     * written, or the fallback of the stored name it is written as.
     */
    private static List<String> writtenMetricNames(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        plan.forEachExpressionDown(TimeSeriesMetadataSet.class, set -> {
            if (set.key() instanceof Literal key && LabelMatcher.NAME.equals(BytesRefs.toString(key.value()))) {
                Expression value = set.value() instanceof Coalesce coalesce ? coalesce.children().getLast() : set.value();
                if (value instanceof Literal literal && literal.value() != null) {
                    names.add(BytesRefs.toString(literal.value()));
                }
            }
        });
        return names;
    }

    /**
     * A query that reads a metric no index maps, or holds a constant vector, matches on label containers like any other: it
     * plans its joins, and each binds its fields. Without the label container functions it keeps the limits it has on main.
     */
    public void testQueryOverUnmappedMetricOrConstantVectorMatchesOnContainers() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        String concreteLabels = "vector matching requires operands with concrete label sets";
        String without = "binary expressions with WITHOUT are not supported at this time";
        Map<String, String> limits = Map.of(
            "network.eth0.tx * on (cluster) nonexistent_metric",
            concreteLabels,
            "nonexistent_metric * on (cluster) group_left () network.eth0.tx",
            concreteLabels,
            "network.eth0.tx * on (cluster) sum by (cluster) (nonexistent_metric)",
            concreteLabels,
            "sum without (pod) (network.eth0.tx) * scalar(nonexistent_metric)",
            without,
            "sum without (pod) (network.eth0.tx) * vector(1)",
            without,
            "network.eth0.tx * on (cluster, pod, region) (network.eth0.tx + vector(1))",
            concreteLabels,
            "(network.eth0.tx * on (cluster, pod, region) network.eth0.rx) or vector(0)",
            concreteLabels
        );
        for (var limit : limits.entrySet()) {
            String query = "PROMQL index=k8s step=5m result=(" + limit.getKey() + ")";
            if (containerFunctions()) {
                assertJoinsBound(query, planPromql(query, false), true);
                assertJoinsBound(query, planPromql(query, true), false);
            } else {
                VerificationException e = assertThrows(query, VerificationException.class, () -> planPromql(query));
                assertThat(query, e.getMessage(), containsString(limit.getValue()));
            }
        }
        String promql = "node_memory_MemAvailable_bytes / nonexistent_metric";
        if (containerFunctions()) {
            assertJoinsBound(promql, planPrometheusLayout(promql), false);
        } else {
            VerificationException e = assertThrows(promql, VerificationException.class, () -> planPrometheusLayout(promql));
            assertThat(
                e.getMessage(),
                containsString("binary operations between different metrics require aggregating both operands by the labels to match on")
            );
        }
    }

    /** Every join of {@code plan} binds its fields; {@code planned} where the plan must hold one. */
    private static void assertJoinsBound(String query, LogicalPlan plan, boolean planned) {
        List<HashJoin> joins = plan.collect(HashJoin.class);
        if (planned) {
            assertThat(query, joins.isEmpty(), equalTo(false));
        }
        for (HashJoin join : joins) {
            assertThat(query, join.leftFields().stream().allMatch(Attribute::resolved), equalTo(true));
            assertThat(query, join.rightFields().stream().allMatch(Attribute::resolved), equalTo(true));
            assertThat(query, join.addedFields().stream().allMatch(Attribute::resolved), equalTo(true));
        }
    }

    /**
     * A relabel writing {@code __name__} gives its series a metric name whatever they carried before: a match on
     * {@code __name__} beside it reads the name it wrote, as do the labels another operand copies from it, and an aggregate
     * above the relabel drops the name again. A relabel to another label leaves operands without a name without one.
     */
    public void testMatchingOnMetricNameBesideARelabel() {
        assumeTrue("a relabel as an operand requires the label container functions", containerFunctions());
        for (String query : List.of(
            "label_replace(sum by (cluster) (network.eth0.tx), \"__name__\", \"x\", \"cluster\", \".*\") "
                + "/ on (__name__, cluster) sum by (cluster) (network.eth0.rx)",
            "sum by (cluster) (network.eth0.tx) / on (__name__, cluster) "
                + "label_join(sum by (cluster) (network.eth0.rx), \"__name__\", \"-\", \"cluster\")",
            "sum by (cluster, pod) (network.eth0.tx) * on (cluster) group_left (__name__) "
                + "label_replace(sum by (cluster) (network.eth0.rx), \"__name__\", \"x\", \"cluster\", \".*\")",
            "sum by (cluster) (label_replace(network.eth0.tx, \"__name__\", \"x\", \"cluster\", \".*\")) "
                + "/ on (__name__, cluster) sum by (cluster) (network.eth0.rx)"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(1));
        }
        for (String query : List.of(
            "label_replace(sum by (cluster) (network.eth0.tx), \"site\", \"$1\", \"cluster\", \"(.*)\") "
                + "/ on (__name__, cluster) sum by (cluster) (network.eth0.rx)",
            "label_replace(sum by (cluster, pod) (network.eth0.tx), \"site\", \"$1\", \"cluster\", \"(.*)\") "
                + "* on (cluster) group_left (__name__) sum by (cluster) (network.eth0.rx)"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query + ")");
            assertThat(query, plan.collect(HashJoin.class), hasSize(1));
            // Neither operand carries a name: the match writes none into the labels it compares, and the copy writes none.
            assertThat(query, writtenMetricNames(plan), empty());
        }
    }

    public void testVectorMatchOpaqueWithoutOperand() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        String query = "PROMQL index=k8s step=5m result=(sum without (pod) (network.eth0.tx) "
            + "/ on (cluster) sum by (cluster) (network.eth0.rx))";
        if (containerFunctions()) {
            planPromql(query);
            return;
        }
        VerificationException e = assertThrows(VerificationException.class, () -> planPromql(query));
        assertThat(e.getMessage(), containsString("vector matching requires operands with concrete label sets"));
    }

    /** Translates as a join of independent pipelines matched on label containers, which takes the container functions. */
    public void testVectorMatchOpaqueSelectorOperand() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        String query = "PROMQL index=k8s step=5m result=(sum by (cluster) (network.eth0.tx) / on (cluster) network.eth0.rx)";
        if (containerFunctions()) {
            planPromql(query);
            return;
        }
        VerificationException e = assertThrows(VerificationException.class, () -> planPromql(query));
        assertThat(e.getMessage(), containsString("vector matching requires operands with concrete label sets"));
    }

    /** Translates as a join of independent pipelines matched on label containers, which takes the container functions. */
    public void testVectorMatchComposedWithOpaqueOperand() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        String query = "PROMQL index=k8s step=5m result=((sum by (cluster) (network.eth0.tx) "
            + "/ on (cluster) sum by (cluster) (network.eth0.rx)) + network.eth0.rx)";
        if (containerFunctions()) {
            planPromql(query);
            return;
        }
        VerificationException e = assertThrows(VerificationException.class, () -> planPromql(query));
        assertThat(e.getMessage(), containsString("vector matching requires operands with concrete label sets"));
    }

    public void testGroupLabelMissingFromBuildDoesNotLeakFromProbe() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum by (cluster, pod) (network.eth0.tx) "
                + "/ on (cluster) group_left (pod) sum by (cluster) (network.eth0.rx))"
        );
        Alias pod = plan.collect(Eval.class)
            .stream()
            .flatMap(eval -> eval.fields().stream())
            .filter(alias -> alias.name().equals("pod") && alias.child() instanceof Literal)
            .findFirst()
            .orElseThrow();
        assertNull(as(pod.child(), Literal.class).value());
    }

    public void testVectorMatchNestedInScalarArithmetic() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // The vector match is nested as the right operand of `1 + (...)`; the join is built and the scalar op wraps its value.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(1 + (sum by (cluster) (network.eth0.tx) "
                + "/ on (cluster) sum by (cluster) (network.eth0.rx)))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
    }

    public void testVectorMatchNestedInAggregation() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // sum(...) aggregates over the vector-match result.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(sum(sum by (cluster) (network.eth0.tx) "
                + "/ on (cluster) sum by (cluster) (network.eth0.rx)))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
    }

    public void testVectorMatchNestedInFunction() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // abs(...) applies over the vector-match result value.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(abs(sum by (cluster) (network.eth0.tx) "
                + "/ on (cluster) sum by (cluster) (network.eth0.rx)))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
    }

    public void testVectorMatchComparisonInsideUnion() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // A filter-mode comparison vector match composes as a union branch.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=((sum by (cluster) (network.eth0.tx) "
                + "> on (cluster) sum by (cluster) (network.eth0.rx)) or sum by (cluster) (network.eth0.rx))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
    }

    public void testVectorMatchComposedWithPlainVectorOperand() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // The vector-match result is itself an operand of an unmatched binary operator.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=((sum by (cluster) (network.eth0.tx) "
                + "/ on (cluster) sum by (cluster) (network.eth0.rx)) + sum by (cluster) (network.eth0.rx))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(2));
    }

    public void testTopKOverVectorMatchInsideUnion() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // topk over a vector match inside a union branch: the branch-local step id must survive the join.
        var plan = planPromql(
            "PROMQL index=k8s step=5m result=(topk(2, sum by (cluster) (network.eth0.tx) "
                + "/ on (cluster) sum by (cluster) (network.eth0.rx)) or sum by (cluster) (network.eth0.rx))"
        );
        assertThat(plan.collect(HashJoin.class), hasSize(1));
    }

    /**
     * A count is at least 1 for an element and a group with none is no element. Fused with the other operand's aggregate,
     * an operand's count reads 0 in a group that only the other operand's rows create; the plan turns that 0 into null so
     * the pair drops with the unmatched ones, for the series count and for the sample count alike.
     */
    public void testEmptyCountOperandIsNull() {
        for (String promql : List.of(
            "count by (cluster) (network.bytes_in) - count by (cluster) (network.cost{pod=\"one\"})",
            "count_over_time(network.bytes_in[5m]) - count_over_time(network.cost{pod=\"one\"}[5m])",
            "sum by (cluster) (count_over_time(network.bytes_in[5m])) - sum by (cluster) (count_over_time(network.cost{pod=\"one\"}[5m]))",
            "count(network.bytes_in{pod=~\"nope\"}) - count(network.cost{pod=~\"nope\"})"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=1m result=(" + promql + ")");
            assertThat(promql + ": one null-when-empty count per operand\n" + plan, zeroCountGuards(plan), hasSize(2));
        }
    }

    /**
     * A range function over a series without a sample in the window is no element. Fused with the other operand's
     * aggregate, an operand's {@code count_over_time} reads 0 and its {@code present_over_time} false for every series its
     * matchers reject; each maps to null before the across-series {@code count} sees it, so the count covers the matching
     * series only.
     */
    public void testEmptyRangeOperandIsNull() {
        Eval countOverTime = acrossSeriesInput("count_over_time");
        assertThat(countOverTime.toString(), zeroCountGuards(countOverTime), hasSize(2));
        Eval presentOverTime = acrossSeriesInput("present_over_time");
        List<Case> falseAsNull = new ArrayList<>();
        presentOverTime.forEachExpressionDown(Case.class, c -> {
            if (c.children().size() == 3 && Literal.TRUE.equals(c.children().get(1)) && Literal.NULL.equals(c.children().get(2))) {
                falseAsNull.add(c);
            }
        });
        assertThat(presentOverTime.toString(), falseAsNull, hasSize(2));
    }

    /**
     * Fused with another operand's aggregate, an operand's {@code absent_over_time} reads true for every series its
     * matchers reject. True stays only for a series the operand selects: one with a row passing its matchers in the window.
     */
    public void testFusedAbsentOverTimeStaysOnlyForSelectedSeries() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=1m result=(max by (cluster) (absent_over_time(network.bytes_in[5m])) "
                + "- max by (cluster) (absent_over_time(network.cost{pod=\"one\"}[5m])))"
        );
        List<Present> selected = timestampPresence(plan);
        assertThat(plan.toString(), selected, hasSize(2));
        List<Expression> selectedFilters = selected.stream().filter(Present::hasFilter).map(Present::filter).toList();
        assertThat(plan.toString(), selectedFilters, hasSize(1));
        assertEquals(List.of("pod"), selectedFilters.getFirst().references().stream().map(Attribute::name).toList());
    }

    /**
     * A series a metric selector selects has a sample of the metric, so a metric's {@code absent_over_time} never has an
     * element, fused or not: no row-presence check of the series is planned for it.
     */
    public void testFusedAbsentOverTimeOfMetricsChecksNoRowPresence() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=1m result=(max by (cluster) (absent_over_time(network.eth0.tx[5m])) "
                + "- max by (cluster) (absent_over_time(network.eth0.rx{pod=\"one\"}[5m])))"
        );
        assertThat(plan.toString(), timestampPresence(plan), hasSize(0));
    }

    /**
     * A counter is a metric too: the series a counter selector selects have a sample of it, so its {@code absent_over_time}
     * plans no row-presence check of the series.
     */
    public void testAbsentOverTimeOfCounterChecksNoRowPresence() {
        // network.total_bytes_in is mapped as a counter (k8s-mappings.json)
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1m result=(absent_over_time(network.total_bytes_in[5m]))");
        assertThat(plan.toString(), timestampPresence(plan), hasSize(0));
    }

    /** The {@code present(@timestamp)} checks of whether an operand reads a row of the series in the window. */
    private static List<Present> timestampPresence(LogicalPlan plan) {
        List<Present> presence = new ArrayList<>();
        plan.forEachExpressionDown(Present.class, p -> {
            if (p.field() instanceof Attribute field && field.name().equals("@timestamp")) {
                presence.add(p);
            }
        });
        return presence;
    }

    /**
     * The input of the across-series aggregate of two fused operands, each counting {@code rangeFunction} over one metric:
     * the per-series range values the outer {@code count}s read.
     */
    private Eval acrossSeriesInput(String rangeFunction) {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=1m result=(count by (cluster) ("
                + rangeFunction
                + "(network.bytes_in[5m])) - count by (cluster) ("
                + rangeFunction
                + "(network.cost{pod=\"one\"}[5m])))"
        );
        List<Aggregate> outer = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat(plan.toString(), outer, hasSize(1));
        assertThat(plan.toString(), outer.getFirst().child(), instanceOf(Eval.class));
        return (Eval) outer.getFirst().child();
    }

    /** A range function maps to null once, however many operators compose over it. */
    public void testChainedRangeCountsMapOnce() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=1m result=(count_over_time(network.bytes_in[5m]) - count_over_time(network.cost[5m]) "
                + "- count_over_time(network.total_bytes_in[5m]))"
        );
        assertThat(plan.toString(), zeroCountGuards(plan), hasSize(3));
    }

    /**
     * The operator leaves a null value for a series without a partner; the enclosing {@code count} counts no element for a
     * group of such series, so the group is no element either rather than a count of 0.
     */
    public void testCountOverUnmatchedPairsIsNoElement() {
        for (String promql : List.of(
            "count by (pod) (network.bytes_in / network.cost)",
            "count by (cluster) (sum by (pod, cluster) (network.bytes_in) / sum by (pod, cluster) (network.cost{pod!=\"one\"}))"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=1m result=(" + promql + ")");
            assertThat(promql + ": the enclosing count maps 0 to no element\n" + plan, zeroCountGuards(plan), hasSize(1));
        }
    }

    /** The {@code CASE(count == 0, null, count)} guards that map a count of 0 to no element. */
    private static List<Case> zeroCountGuards(LogicalPlan plan) {
        List<Case> guards = new ArrayList<>();
        plan.forEachExpressionDown(Case.class, c -> {
            if (c.children().getFirst() instanceof Equals eq && eq.right() instanceof Literal l && Long.valueOf(0L).equals(l.value())) {
                guards.add(c);
            }
        });
        return guards;
    }

    private static void assertNoIndexBackedPromqlPlan(LogicalPlan plan) {
        assertThat(plan.collect(PromqlCommand.class), hasSize(0));
        assertThat(plan.collect(UnresolvedRelation.class), hasSize(0));
        assertThat(plan.collect(EsRelation.class), hasSize(0));
    }

    private static Eval findEvalWithField(LogicalPlan plan, String fieldName) {
        return plan.collect(Eval.class).stream().filter(e -> e.fields().getFirst().name().equals(fieldName)).findFirst().orElseThrow();
    }

    private static Eval findEvalWithFieldAndExpression(LogicalPlan plan, String fieldName, Class<? extends Expression> expressionClass) {
        return plan.collect(Eval.class)
            .stream()
            .filter(e -> e.fields().getFirst().name().equals(fieldName) && expressionClass.isInstance(e.fields().getFirst().child()))
            .findFirst()
            .orElseThrow();
    }

    /** The labels a join side is keyed on: the join keys are {@code [step, pack]} and the pack carries the labels. */
    private static List<String> keyedLabels(LogicalPlan joinSide) {
        LogicalPlan packed = joinSide instanceof Project project ? project.child() : joinSide;
        return as(packed, PackDims.class).dims().stream().map(Attribute::name).toList();
    }

    /**
     * A binary operator between two closed aggregates names every label of its result, so a {@code without} over it is a
     * regroup over known columns: the result exposes those labels minus the dropped ones, never a packed identity the plan
     * does not produce.
     */
    public void testWithoutOverAClosedBinaryOperatorKeepsTheRemainingLabels() {
        assertThat(
            outputNames("sum without (pod) (sum by (pod, cluster) (requests) / sum by (pod, cluster) (errors))"),
            equalTo(List.of("result", "step", "cluster"))
        );
        assertThat(outputNames("sum without (pod) (sum by (pod) (requests) / sum by (pod) (errors))"), equalTo(List.of("result", "step")));
        assertThat(outputNames("count without (cluster) (sum(requests) + sum(errors))"), equalTo(List.of("result", "step")));
    }

    /**
     * When {@code __name__} is a dimension, every metric lives in its own series, so an unmatched binary operator between
     * different metrics folded into one shared frame would find one side null on every row and silently return nothing.
     * Default matching over opaque operands needs match keys derived from runtime-defined labels, so it is rejected unless
     * every node knows the label container functions.
     */
    public void testDifferentMetricsInSeparateSeries() {
        for (String promql : List.of(
            "node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes",
            "node_memory_MemAvailable_bytes > bool node_memory_MemTotal_bytes",
            "rate(node_cpu_seconds_total[5m]) / node_memory_MemTotal_bytes",
            "(node_memory_MemAvailable_bytes + 1) * node_memory_MemTotal_bytes",
            "sum(node_memory_MemAvailable_bytes) / node_memory_MemTotal_bytes",
            "sum by (instance) (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)"
        )) {
            if (containerFunctions() == false) {
                VerificationException e = expectThrows(VerificationException.class, () -> planPrometheusLayout(promql));
                assertThat(
                    promql,
                    e.getMessage(),
                    containsString(
                        "binary operations between different metrics require aggregating both operands by the labels to match on"
                    )
                );
            } else {
                // The operands join on their labels without __name__, as Prometheus' signatures do. An aggregate without
                // grouping has no labels, the name included, so its signature leaves nothing out.
                List<HashJoin> joins = planPrometheusLayout(promql).collect(HashJoin.class);
                assertThat(promql, joins, hasSize(1));
                List<String> name = List.of(LabelMatcher.NAME);
                assertThat(
                    promql,
                    List.of(labelsLeftOutOfSignature(joins.getFirst().left()), labelsLeftOutOfSignature(joins.getFirst().right())),
                    containsInAnyOrder(name, promql.startsWith("sum(") ? List.of() : name)
                );
            }
        }
    }

    /** The labels a join side's signature leaves out of its label container. */
    private static List<String> labelsLeftOutOfSignature(LogicalPlan joinSide) {
        List<String> labels = new ArrayList<>();
        joinSide.forEachDown(Eval.class, eval -> {
            for (Alias field : eval.fields()) {
                if (field.name().equals(TranslationContext.SIGNATURE)
                    && field.child() instanceof TimeSeriesMetadataFilter filter
                    && filter.exclude()) {
                    for (Expression key : filter.children().subList(1, filter.children().size())) {
                        labels.add(BytesRefs.toString(((Literal) key).value()));
                    }
                }
            }
        });
        return labels;
    }

    /** Shapes over a {@code __name__}-dimension index that evaluate correctly and must keep planning. */
    public void testSameMetricOrAggregatedOperandsAllowedInSeparateSeries() {
        for (String promql : List.of(
            "node_memory_MemTotal_bytes / node_memory_MemTotal_bytes",
            "node_memory_MemTotal_bytes{job=\"node\"} - node_memory_MemTotal_bytes{instance=\"a:9100\"}",
            "rate(node_cpu_seconds_total[5m]) / node_cpu_seconds_total",
            "node_memory_MemTotal_bytes * 8",
            "node_memory_MemTotal_bytes > 5",
            "sum by (instance) (node_memory_MemAvailable_bytes) / sum by (instance) (node_memory_MemTotal_bytes)",
            "sum(node_memory_MemAvailable_bytes) / sum(node_memory_MemTotal_bytes)",
            "node_memory_MemAvailable_bytes or node_memory_MemTotal_bytes"
        )) {
            assertNotNull(promql, planPrometheusLayout(promql));
        }
    }

    /**
     * Value transforms, arithmetic and {@code bool} comparisons decide at analysis, by the cluster's minimum version, whether
     * they drop a stored {@code __name__}: with a node that predates the label container functions they keep it, as before.
     * The translation agrees with the output they declare either way: the result reads the series' labels without the name,
     * or the source's.
     */
    public void testStoredMetricNameDropFollowsTheMinimumVersion() {
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        for (TransportVersion version : List.of(old, TransportVersion.current())) {
            boolean drops = PromqlCommand.enableTsMetaFunctions(version);
            assertThat(leavesOutMetricName("abs(node_memory_MemTotal_bytes)", version), equalTo(drops));
            assertThat(leavesOutMetricName("node_memory_MemTotal_bytes > bool 1", version), equalTo(drops));
            assertThat(leavesOutMetricName("node_memory_MemTotal_bytes > 1", version), equalTo(false));
            for (String promql : List.of("abs(node_memory_MemTotal_bytes)", "node_memory_MemTotal_bytes > 1")) {
                assertThat(projectedFrom(promql, version, MetadataAttribute.TIMESERIES), equalTo(MetadataAttribute.TIMESERIES));
            }
            assertThat(
                projectedFrom("sum by (__name__, job) (node_memory_MemTotal_bytes * 2)", version, "__name__"),
                equalTo(drops ? "__name__" : "labels.__name__")
            );
        }
    }

    /** Whether the {@code _timeseries} the plan loads leaves the metric name out. */
    private boolean leavesOutMetricName(String promql, TransportVersion version) {
        var found = new boolean[1];
        planPrometheusLayout(promql, version).forEachExpressionDown(
            TimeSeriesMetadataAttribute.class,
            attribute -> found[0] |= attribute.excludedFields().stream().anyMatch(field -> field.endsWith(LabelMatcher.NAME))
        );
        return found[0];
    }

    /** The name of the attribute the command projects as its output column {@code column}. */
    private String projectedFrom(String promql, TransportVersion version, String column) {
        Project project = as(planPrometheusLayout(promql, version), Project.class);
        for (NamedExpression projection : project.projections()) {
            if (projection.name().equals(column)) {
                return as(Alias.unwrap(projection), Attribute.class).name();
            }
        }
        throw new AssertionError("no column [" + column + "] in " + project.projections());
    }

    private List<String> outputNames(String promql) {
        return planMetricNameIndex(promql).output().stream().map(Attribute::name).toList();
    }

    /** Plans against a remote-write shaped index: `__name__` is a dimension, every metric its own field. */
    private LogicalPlan planMetricNameIndex(String promql) {
        var index = new EsIndex(
            "remote_write",
            Map.of(
                "@timestamp",
                new EsField("@timestamp", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                "__name__",
                new EsField("__name__", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.DIMENSION),
                "cluster",
                new EsField("cluster", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.DIMENSION),
                "pod",
                new EsField("pod", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.DIMENSION),
                "requests",
                new EsField("requests", DataType.COUNTER_LONG, Map.of(), true, EsField.TimeSeriesFieldType.METRIC),
                "errors",
                new EsField("errors", DataType.COUNTER_LONG, Map.of(), true, EsField.TimeSeriesFieldType.METRIC)
            ),
            Map.of("remote_write", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        var analyzed = analyzerWithEnrichPolicies().addIndex(index)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .query("PROMQL index=remote_write step=1h result=(" + promql + ")");
        return logicalOptimizer.optimize(analyzed);
    }
}
