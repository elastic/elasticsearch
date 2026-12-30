/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.conditional;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.field;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * A {@link Case} whose conditions bound one {@code long} column to intervals and whose values are constant keywords is evaluated
 * by {@link CaseIntervalEvaluator}, which must agree with the conditions.
 */
public class CaseIntervalEvaluatorTests extends ESTestCase {

    private static final FieldAttribute COLUMN = field("l", DataType.LONG);

    private final List<CircuitBreaker> breakers = Collections.synchronizedList(new ArrayList<>());

    @Before
    public void requireFeatureFlag() {
        assumeTrue("behind a feature flag", CaseIntervalEvaluator.FEATURE_FLAG.isEnabled());
    }

    /** A comparison of the column to a constant. */
    private record Comparison(String op, long constant, boolean intLiteral) {
        Expression expression() {
            Literal c = intLiteral
                ? new Literal(Source.EMPTY, (int) constant, DataType.INTEGER)
                : new Literal(Source.EMPTY, constant, DataType.LONG);
            return switch (op) {
                case "<" -> new LessThan(Source.EMPTY, COLUMN, c);
                case "<=" -> new LessThanOrEqual(Source.EMPTY, COLUMN, c);
                case ">" -> new GreaterThan(Source.EMPTY, COLUMN, c);
                case ">=" -> new GreaterThanOrEqual(Source.EMPTY, COLUMN, c);
                default -> throw new AssertionError(op);
            };
        }

        boolean test(long v) {
            return switch (op) {
                case "<" -> v < constant;
                case "<=" -> v <= constant;
                case ">" -> v > constant;
                case ">=" -> v >= constant;
                default -> throw new AssertionError(op);
            };
        }
    }

    public void testAgreesWithConditions() {
        List<List<Comparison>> conditions = new ArrayList<>();
        // A single condition goes to the eager evaluator
        int arms = between(2, 6);
        for (int i = 0; i < arms; i++) {
            List<Comparison> condition = new ArrayList<>();
            for (int c = between(1, 2); c > 0; c--) {
                boolean intLiteral = randomBoolean();
                long constant = intLiteral ? randomIntBetween(-1000, 1000) : randomFrom(Long.MIN_VALUE, Long.MAX_VALUE, randomLong());
                condition.add(new Comparison(randomFrom("<", "<=", ">", ">="), constant, intLiteral));
            }
            conditions.add(condition);
        }
        Case c = caseOf(conditions);

        boolean withNulls = randomBoolean();
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        int positions = between(1, 1000);
        Long[] values = new Long[positions];
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(positions)) {
            for (int p = 0; p < positions; p++) {
                if (withNulls && randomInt(9) == 0) {
                    builder.appendNull();
                    continue;
                }
                // Values next to the constants find off-by-one errors at the edges
                Comparison near = randomFrom(randomFrom(conditions));
                values[p] = randomBoolean()
                    ? randomFrom(near.constant() - 1, near.constant(), near.constant() + 1)
                    : randomFrom(Long.MIN_VALUE, Long.MAX_VALUE, randomLong());
                builder.appendLong(values[p]);
            }
            Page page = new Page(builder.build());
            try (
                ExpressionEvaluator evaluator = AbstractFunctionTestCase.evaluator(c).get(driverContext);
                BytesRefBlock result = (BytesRefBlock) evaluator.eval(page)
            ) {
                assertThat(evaluator.toString(), containsString("CaseIntervalEvaluator"));
                if (withNulls == false) {
                    assertThat("a page without nulls is evaluated as ordinals", result.asOrdinals(), notNullValue());
                }
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < positions; p++) {
                    Long value = values[p];
                    int expected = arms;
                    for (int arm = 0; value != null && arm < arms; arm++) {
                        if (conditions.get(arm).stream().allMatch(cmp -> cmp.test(value))) {
                            expected = arm;
                            break;
                        }
                    }
                    String actual = result.getBytesRef(result.getFirstValueIndex(p), scratch).utf8ToString();
                    assertThat("value " + value, actual, equalTo("arm-" + expected));
                }
            } finally {
                page.releaseBlocks();
            }
        }
    }

    public void testOtherShapesAreNotIntervals() {
        Expression lt10 = new LessThan(Source.EMPTY, COLUMN, longLiteral(10));
        // A value that isn't a constant
        assertNotIntervals(new Case(Source.EMPTY, lt10, List.of(field("k", DataType.KEYWORD), arm(1))));
        // Values that aren't keywords
        assertNotIntervals(new Case(Source.EMPTY, lt10, List.of(longLiteral(1), longLiteral(2))));
        // A computed column, which could raise warnings
        Expression computed = new LessThan(
            Source.EMPTY,
            new Add(Source.EMPTY, COLUMN, longLiteral(1), EsqlTestUtils.TEST_CFG),
            longLiteral(10)
        );
        assertNotIntervals(new Case(Source.EMPTY, computed, List.of(arm(0), lt10, arm(1), arm(2))));
        // Two columns
        Expression other = new LessThan(Source.EMPTY, field("m", DataType.LONG), longLiteral(10));
        assertNotIntervals(new Case(Source.EMPTY, lt10, List.of(arm(0), other, arm(1), arm(2))));
        // A comparison that isn't an interval
        Expression equals = new Equals(Source.EMPTY, COLUMN, longLiteral(5));
        assertNotIntervals(new Case(Source.EMPTY, lt10, List.of(arm(0), equals, arm(1), arm(2))));
        // A constant that isn't an integer
        Expression decimal = new LessThan(Source.EMPTY, COLUMN, new Literal(Source.EMPTY, 2.5, DataType.DOUBLE));
        assertNotIntervals(new Case(Source.EMPTY, lt10, List.of(arm(0), decimal, arm(1), arm(2))));
    }

    public void testCircuitBreaker() {
        Case c = caseOf(List.of(List.of(new Comparison("<", 10, false)), List.of(new Comparison("<", 100, false))));
        int positions = 10_000;
        BlockFactory nonBreaking = TestBlockFactory.getNonBreakingInstance();
        try (LongBlock.Builder builder = nonBreaking.newLongBlockBuilder(positions)) {
            for (int p = 0; p < positions; p++) {
                builder.appendLong(p);
            }
            Page page = new Page(builder.build());
            BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(between(1, 30_000)))
                .withCircuitBreaking();
            CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
            breakers.add(breaker);
            DriverContext driverContext = new DriverContext(bigArrays, BlockFactory.builder(bigArrays).build(), null);
            try (ExpressionEvaluator evaluator = AbstractFunctionTestCase.evaluator(c).get(driverContext)) {
                expectThrows(CircuitBreakingException.class, () -> evaluator.eval(page));
            } finally {
                page.releaseBlocks();
            }
        }
    }

    private static Case caseOf(List<List<Comparison>> conditions) {
        List<Expression> rest = new ArrayList<>();
        Expression first = null;
        for (int arm = 0; arm < conditions.size(); arm++) {
            Expression condition = null;
            for (Comparison comparison : conditions.get(arm)) {
                condition = condition == null ? comparison.expression() : new And(Source.EMPTY, condition, comparison.expression());
            }
            if (first == null) {
                first = condition;
            } else {
                rest.add(condition);
            }
            rest.add(arm(arm));
        }
        rest.add(arm(conditions.size()));
        return new Case(Source.EMPTY, first, rest);
    }

    private void assertNotIntervals(Case c) {
        try (ExpressionEvaluator evaluator = AbstractFunctionTestCase.evaluator(c).get(driverContext())) {
            assertThat(evaluator.toString(), not(containsString("CaseIntervalEvaluator")));
        }
    }

    private static Literal arm(int arm) {
        return new Literal(Source.EMPTY, new BytesRef("arm-" + arm), DataType.KEYWORD);
    }

    private static Literal longLiteral(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private DriverContext driverContext() {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(256)).withCircuitBreaking();
        breakers.add(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        return new DriverContext(bigArrays, BlockFactory.builder(bigArrays).build(), null);
    }

    @After
    public void allMemoryReleased() {
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }
}
