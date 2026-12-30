/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.logical;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.score.ExpressionScoreMapper;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests the creation of the evaluator of a {@link BinaryLogic}, which creates the evaluators of its two sides one after the other.
 */
public class BooleanLogicExpressionEvaluatorTests extends ESTestCase {

    /**
     * When the evaluator of the right side cannot be created, such as on a circuit breaker trip, the evaluator of the left side that
     * was already created is closed.
     */
    public void testClosesTheLeftEvaluatorWhenTheRightCannotBeCreated() {
        Expression left = new ReferenceAttribute(Source.EMPTY, "left", DataType.BOOLEAN);
        Expression right = new ReferenceAttribute(Source.EMPTY, "right", DataType.BOOLEAN);
        BinaryLogic logic = randomBoolean() ? new And(Source.EMPTY, left, right) : new Or(Source.EMPTY, left, right);
        AtomicInteger created = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        EvaluatorMapper.ToEvaluator toEvaluator = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return expression == left ? counting(created, closed) : CANNOT_BE_CREATED;
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }
        };

        ExpressionEvaluator.Factory factory = logic.toEvaluator(toEvaluator);
        DriverContext context = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        expectThrows(CircuitBreakingException.class, () -> factory.get(context));
        assertEquals("the left evaluator was created", 1, created.get());
        assertEquals("the left evaluator was closed", 1, closed.get());
    }

    /**
     * Same as above for the scorer of a {@link BinaryLogic}, which creates the scorers of its two sides one after the other.
     */
    public void testClosesTheLeftScorerWhenTheRightCannotBeCreated() {
        Expression left = new ReferenceAttribute(Source.EMPTY, "left", DataType.BOOLEAN);
        Expression right = new ReferenceAttribute(Source.EMPTY, "right", DataType.BOOLEAN);
        // Or does not override BinaryLogic#toScorer, unlike And, which gates it with the truth value of the conjunction.
        BinaryLogic logic = new Or(Source.EMPTY, left, right);
        AtomicInteger created = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        ExpressionScoreMapper.ToScorer toScorer = new ExpressionScoreMapper.ToScorer() {
            @Override
            public ExpressionEvaluator.Factory toScorer(Expression expression) {
                return expression == left ? counting(created, closed) : CANNOT_BE_CREATED;
            }

            @Override
            public EvaluatorMapper.ToEvaluator toEvaluator() {
                throw new UnsupportedOperationException("the scorers of the sides do not evaluate their inputs");
            }
        };

        ExpressionEvaluator.Factory factory = logic.toScorer(toScorer);
        DriverContext context = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        expectThrows(CircuitBreakingException.class, () -> factory.get(context));
        assertEquals("the left scorer was created", 1, created.get());
        assertEquals("the left scorer was closed", 1, closed.get());
    }

    /** A factory that trips the circuit breaker when it is asked for an evaluator. */
    private static final ExpressionEvaluator.Factory CANNOT_BE_CREATED = context -> {
        throw new CircuitBreakingException("create", CircuitBreaker.Durability.TRANSIENT);
    };

    /** A factory of evaluators that count how many of them are created and closed. */
    private static ExpressionEvaluator.Factory counting(AtomicInteger created, AtomicInteger closed) {
        return context -> {
            created.incrementAndGet();
            return new ExpressionEvaluator() {
                @Override
                public Block eval(Page page) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public long baseRamBytesUsed() {
                    return 0;
                }

                @Override
                public void close() {
                    closed.incrementAndGet();
                }
            };
        };
    }
}
