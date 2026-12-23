/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FromPartial;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.aggregate.ToPartial;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Top;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.SparklineGenerateEmptyBuckets;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class ReplaceSparklineAggregateTests extends AbstractLogicalPlanOptimizerTests {

    private static final String SPARKLINE_EXPR = "sparkline(count(*), hire_date, 10, \"2024-01-01\", \"2024-12-31\")";

    public ReplaceSparklineAggregateTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void checkCapability() {
        assumeTrue(
            "sparkline should be enabled",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_sparkline")
        );
    }

    public void testNoSparklines() {
        LogicalPlan current = plan("from test | stats s = sum(salary) by last_name");
        while (current != null) {
            assertThat(current, not(instanceOf(SparklineGenerateEmptyBuckets.class)));
            if (current instanceof UnaryPlan unary) {
                current = unary.child();
            } else {
                break;
            }
        }
    }

    public void testSingleSparkline() {
        UnaryPlan plan = as(plan("from test | stats s = " + SPARKLINE_EXPR), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of(), List.of());
    }

    public void testSingleSparklineWithGrouping() {
        UnaryPlan plan = as(plan("from test | stats s = " + SPARKLINE_EXPR + " by last_name"), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of(), List.of("last_name"));
    }

    public void testSparklineWithNonSparklineAgg() {
        UnaryPlan plan = as(plan("from test | stats s = " + SPARKLINE_EXPR + ", c = count(*)"), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("c"), List.of());
    }

    public void testSparklineWithNonSparklineAggAndGrouping() {
        UnaryPlan plan = as(plan("from test | stats s = " + SPARKLINE_EXPR + ", c = count(*) by last_name"), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("c"), List.of("last_name"));
    }

    public void testMultipleSparklines() {
        UnaryPlan plan = as(plan("""
             from test
             | stats s1 = sparkline(max(salary), hire_date, 10, \"2024-01-01\", \"2024-12-31\"),
                 s2 = sparkline(min(salary), hire_date, 10, \"2024-01-01\", \"2024-12-31\")
            """), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s1", "s2");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(as(secondPhase.child(), Eval.class).child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of(), List.of());
    }

    public void testMultipleSparklinesWithGrouping() {
        UnaryPlan plan = as(plan("""
            from test
            | stats s1 = sparkline(max(salary), hire_date, 10, \"2024-01-01\", \"2024-12-31\"),
                s2 = sparkline(min(salary), hire_date, 10, \"2024-01-01\", \"2024-12-31\") by last_name"""), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s1", "s2");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(as(secondPhase.child(), Eval.class).child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of(), List.of("last_name"));
    }

    public void testMultipleSparklineAggregatesWithMultipleMultipleNonSparklineAggregatesAndGroupings() {
        UnaryPlan plan = as(plan("""
            from test
            | stats s1 = sparkline(min(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    s2 = sparkline(max(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    c = count(salary),
                    total = sum(salary),
                    maximum = max(salary)
                    by last_name, first_name
            """), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s1", "s2");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(as(secondPhase.child(), Eval.class).child(), Aggregate.class);
        validateAggregates(
            secondPhase,
            firstPhase,
            sparklineAggregateNames,
            List.of("c", "total", "maximum"),
            List.of("last_name", "first_name")
        );
    }

    public void testNullableAggregateIsCoalescedToZero() {
        UnaryPlan plan = as(plan("""
            from test
            | stats s1 = sparkline(max(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    s2 = sparkline(count(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    s3 = sparkline(avg(salary), hire_date, 10, "2024-01-01", "2024-12-31")
            """), UnaryPlan.class);
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        // The AVG surrogate (SUM / COUNT) is in the same Eval.
        List<Alias> nonNullValues = as(secondPhase.child(), Eval.class).fields()
            .stream()
            .filter(field -> field.child() instanceof Coalesce)
            .toList();

        // COUNT is never null, so only MAX and AVG need the COALESCE.
        assertThat(Expressions.names(nonNullValues), contains("s1", "s3"));
        for (Alias field : nonNullValues) {
            Coalesce coalesce = as(field.child(), Coalesce.class);
            assertThat(coalesce.children(), hasSize(2));
            Literal zero = as(coalesce.children().get(1), Literal.class);
            assertThat(zero.dataType(), equalTo(field.dataType()));
            assertThat(((Number) zero.value()).doubleValue(), equalTo(0.0));

            // The values TOP must read the COALESCE, or a null value shifts the values after it.
            NamedExpression topAlias = secondPhase.aggregates().stream().filter(agg -> agg.name().equals(field.name())).findFirst().get();
            Top top = as(as(topAlias, Alias.class).child(), Top.class);
            assertThat(top.fields().get(1), equalTo(field.toAttribute()));
        }
    }

    public void testBucketCountExceedsLimit() {
        var e = expectThrows(IllegalArgumentException.class, () -> plan("""
            from test | stats s = sparkline(count(*), hire_date, 101, "2024-01-01", "2024-12-31")
            """));
        assertThat(e.getMessage(), containsString("The buckets argument of SPARKLINE must not exceed"));
    }

    public void testMultipleSparklinesDifferentBucketCount() {
        var e = expectThrows(IllegalArgumentException.class, () -> plan("""
            from test
            | stats s1 = sparkline(min(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    s2 = sparkline(max(salary), hire_date, 5, "2024-01-01", "2024-12-31")
            """));
        assertThat(e.getMessage(), containsString("All SPARKLINE functions in a single STATS command must share the same"));
    }

    public void testMultipleSparklinesDifferentFrom() {
        var e = expectThrows(IllegalArgumentException.class, () -> plan("""
            from test
            | stats s1 = sparkline(min(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    s2 = sparkline(max(salary), hire_date, 10, "2024-06-01", "2024-12-31")
            """));
        assertThat(e.getMessage(), containsString("All SPARKLINE functions in a single STATS command must share the same"));
    }

    public void testMultipleSparklinesDifferentTo() {
        var e = expectThrows(IllegalArgumentException.class, () -> plan("""
            from test
            | stats s1 = sparkline(min(salary), hire_date, 10, "2024-01-01", "2024-12-31"),
                    s2 = sparkline(max(salary), hire_date, 10, "2024-01-01", "2024-06-30")
            """));
        assertThat(e.getMessage(), containsString("All SPARKLINE functions in a single STATS command must share the same"));
    }

    private void validateSparklineGenerateEmptyBuckets(SparklineGenerateEmptyBuckets sparkline, List<String> sparklineAggregateNames) {
        assertNotNull(sparkline);
        assertThat(sparkline.values(), hasSize(sparklineAggregateNames.size()));
        for (Attribute attribute : sparkline.values()) {
            assertThat(sparklineAggregateNames, hasItem(attribute.name()));
        }
        assertNotNull(sparkline.dateBucketRounding());
        assertTrue(sparkline.minDate() > 0);
        assertTrue(sparkline.maxDate() > sparkline.minDate());
    }

    private void validateAggregates(
        Aggregate secondPhaseAggregate,
        Aggregate firstPhaseAggregate,
        List<String> sparklineAggregateNames,
        List<String> nonSparklineAggregateNames,
        List<String> groupings
    ) {
        validateFirstPhaseAggregate(firstPhaseAggregate, sparklineAggregateNames, nonSparklineAggregateNames, groupings);
        validateSecondPhaseAggregate(secondPhaseAggregate, sparklineAggregateNames, nonSparklineAggregateNames, groupings);
    }

    private void validateFirstPhaseAggregate(
        Aggregate aggregate,
        List<String> sparklineAggregateNames,
        List<String> nonSparklineAggregateNames,
        List<String> groupings
    ) {
        assertNotNull(aggregate);
        assertEquals(
            sparklineAggregateNames.size() + nonSparklineAggregateNames.size() + groupings.size() + 1,
            aggregate.aggregates().size()
        );
        List<String> expectedAggregates = new ArrayList<>();
        expectedAggregates.add("$$sparkline$timestamp");
        expectedAggregates.addAll(sparklineAggregateNames);
        nonSparklineAggregateNames.forEach(agg -> { expectedAggregates.add("$$" + agg); });
        expectedAggregates.addAll(groupings);
        for (NamedExpression agg : aggregate.aggregates()) {
            assertThat(expectedAggregates, hasItem(agg.name()));
            if (sparklineAggregateNames.contains(agg.name())) {
                assertThat(agg, instanceOf(Alias.class));
            } else if (agg.name().equals("$$sparkline$timestamp")) {
                // No need to check the exact class here, but it should be some kind of attribute representing the timestamp for bucketing
                assertThat(agg, instanceOf(ReferenceAttribute.class));
            } else if (groupings.contains(agg.name())) {
                assertThat(agg, instanceOf(FieldAttribute.class));
            } else {
                // Non-sparkline aggregates should be ToPartial in the first phase
                assertThat(agg, instanceOf(Alias.class));
                Alias alias = (Alias) agg;
                assertThat(alias.child(), instanceOf(ToPartial.class));
            }
            expectedAggregates.remove(agg.name());
        }
        if (expectedAggregates.isEmpty() == false) {
            fail("First phase aggregate is missing expected aggregates: " + expectedAggregates);
        }

        assertEquals(aggregate.groupings().size(), groupings.size() + 1);
        List<String> expectedGroupings = new ArrayList<>(groupings);
        expectedGroupings.add("$$sparkline$timestamp");
        for (Expression grouping : aggregate.groupings()) {
            assertThat(expectedGroupings, hasItem(Expressions.name(grouping)));
            expectedGroupings.remove(Expressions.name(grouping));
        }
        if (expectedGroupings.isEmpty() == false) {
            fail("First phase aggregate is missing expected groupings: " + expectedGroupings);
        }
    }

    private void validateSecondPhaseAggregate(
        Aggregate aggregate,
        List<String> sparklineAggregateNames,
        List<String> nonSparklineAggregateNames,
        List<String> groupings
    ) {
        assertNotNull(aggregate);
        assertEquals(
            sparklineAggregateNames.size() + nonSparklineAggregateNames.size() + groupings.size() + 1,
            aggregate.aggregates().size()
        );
        List<String> expectedAggregates = new ArrayList<>();
        expectedAggregates.add("$$sparkline$timestamp");
        expectedAggregates.addAll(sparklineAggregateNames);
        expectedAggregates.addAll(nonSparklineAggregateNames);
        expectedAggregates.addAll(groupings);
        for (NamedExpression agg : aggregate.aggregates()) {
            assertThat(expectedAggregates, hasItem(agg.name()));
            if (sparklineAggregateNames.contains(agg.name()) || agg.name().equals("$$sparkline$timestamp")) {
                assertThat(agg, instanceOf(Alias.class));
                Alias alias = (Alias) agg;
                assertThat(alias.child(), instanceOf(Top.class));
            } else if (groupings.contains(agg.name())) {
                assertThat(agg, instanceOf(FieldAttribute.class));
            } else {
                // Non-sparkline aggregates should be FromPartial in the second phase
                assertThat(agg, instanceOf(Alias.class));
                Alias alias = (Alias) agg;
                assertThat(alias.child(), instanceOf(FromPartial.class));
            }
            expectedAggregates.remove(agg.name());
        }
        if (expectedAggregates.isEmpty() == false) {
            fail("Second phase aggregate is missing expected aggregates: " + expectedAggregates);
        }

        assertEquals(aggregate.groupings().size(), groupings.size());
        List<String> expectedGroupings = new ArrayList<>(groupings);
        for (Expression grouping : aggregate.groupings()) {
            assertThat(expectedGroupings, hasItem(Expressions.name(grouping)));
            expectedGroupings.remove(Expressions.name(grouping));
        }
        if (expectedGroupings.isEmpty() == false) {
            fail("Second phase aggregate is missing expected groupings: " + expectedGroupings);
        }
    }

    public void testSparklineWithCommandAfterStats() {
        TopN plan = as(plan("from test | stats s = " + SPARKLINE_EXPR + ", c = count(*) by last_name | sort c desc"), TopN.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("c"), List.of("last_name"));
    }

    public void testSparklineWithCommandBeforeStats() {
        UnaryPlan plan = as(plan("from test | sample 0.5 | stats s = " + SPARKLINE_EXPR + ", c = count(*) by last_name"), UnaryPlan.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("c"), List.of("last_name"));

        Eval timestampEval = as(firstPhase.child(), Eval.class);
        as(timestampEval.child(), Sample.class);
    }

    public void testSparklineWithCommandBeforeAndAfterStats() {
        TopN plan = as(
            plan("from test | sample 0.5 | stats s = " + SPARKLINE_EXPR + ", c = count(*) by last_name | sort c desc"),
            TopN.class
        );
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("c"), List.of("last_name"));

        Eval timestampEval = as(firstPhase.child(), Eval.class);
        as(timestampEval.child(), Sample.class);
    }

    public void testSparklineWithCompoundAggregate() {
        Project plan = as(
            plan("from test | sample 0.5 | stats s = " + SPARKLINE_EXPR + ", c = count(*) / 0.001 by last_name | sort c desc"),
            Project.class
        );
        TopN sortByCount = as(plan.child(), TopN.class);
        Eval evalCompoundAggregate = as(sortByCount.child(), Eval.class);
        assertThat(evalCompoundAggregate.fields(), hasSize(1));
        assertThat(evalCompoundAggregate.fields().get(0), instanceOf(Alias.class));
        Alias compoundAggregateAlias = as(evalCompoundAggregate.fields().get(0), Alias.class);
        assertEquals(compoundAggregateAlias.name(), "c");

        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(evalCompoundAggregate.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("$$COUNT$count(*)_/_0.001$0"), List.of("last_name"));
    }

    public void testSparklineWithInlineWhere() {
        UnaryPlan plan = as(
            plan("from test | stats s = " + SPARKLINE_EXPR + "where salary > 1000, c = count(*) by last_name"),
            UnaryPlan.class
        );
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of("c"), List.of("last_name"));

        firstPhase.aggregates().stream().filter(agg -> agg.name().equals("s")).forEach(agg -> {
            assertThat(agg.children(), hasSize(1));
            assertThat(agg.children().get(0), instanceOf(Count.class));
            Count count = as(agg.children().get(0), Count.class);
            assertThat(count.filter(), instanceOf(GreaterThan.class));
        });
    }

    public void testSparklineInInlineStats() {
        UnaryPlan plan = as(plan("from test | inline stats s = " + SPARKLINE_EXPR + " by last_name"), UnaryPlan.class);
        InlineJoin inlineJoin = as(plan.child(), InlineJoin.class);
        List<String> sparklineAggregateNames = List.of("s");
        SparklineGenerateEmptyBuckets sparkline = as(inlineJoin.right(), SparklineGenerateEmptyBuckets.class);
        validateSparklineGenerateEmptyBuckets(sparkline, sparklineAggregateNames);

        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(secondPhase.child(), Aggregate.class);
        validateAggregates(secondPhase, firstPhase, sparklineAggregateNames, List.of(), List.of("last_name"));
    }

    /**
     * Verifies that when the sparkline inner aggregate's field is a non-trivial scalar expression
     * (e.g. {@code SUM(SIN(salary))}), the scalar is extracted into a preceding {@code Eval} so
     * that the physical aggregator receives a correctly-typed channel.
     * <p>
     *     Without this extraction, {@code SumDoubleGroupingAggregatorFunction} is assigned
     *     {@code salary}'s INTEGER-typed channel instead of a DOUBLE-typed channel,
     *     causing a {@code ClassCastException} at runtime.
     * </p>
     */
    public void testSparklineWithNestedScalarInAggField() {
        UnaryPlan plan = as(
            plan("from test | stats s = sparkline(sum(sin(salary)), hire_date, 10, \"2024-01-01\", \"2024-12-31\")"),
            UnaryPlan.class
        );
        SparklineGenerateEmptyBuckets sparkline = as(plan.child(), SparklineGenerateEmptyBuckets.class);
        Aggregate secondPhase = as(sparkline.child(), Aggregate.class);
        Aggregate firstPhase = as(as(secondPhase.child(), Eval.class).child(), Aggregate.class);

        // The SUM in phase 1 must reference an Attribute (pointing to an Eval-extracted SIN alias),
        // not the raw SIN(salary) expression. If this assertion fails, the physical planner assigns
        // salary's INTEGER channel to SumDoubleGroupingAggregatorFunction, causing a ClassCastException.
        NamedExpression sAlias = firstPhase.aggregates()
            .stream()
            .filter(agg -> agg.name().equals("s"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("first-phase aggregate missing 's'"));
        assertThat(sAlias, instanceOf(Alias.class));
        Sum sum = as(((Alias) sAlias).child(), Sum.class);
        assertThat(
            "SUM's field must be an Attribute (extracted to Eval), not a raw scalar expression",
            sum.field(),
            instanceOf(Attribute.class)
        );
    }
}
