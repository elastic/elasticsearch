/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.logical;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.AbstractRuntimeSearchEvaluatorTests;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.score.ScoreMapper;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

/**
 * Tests the scorer of {@link And}, which adds the score of its searches only for the rows where the conjunction is true.
 * <p>
 * The page holds the text of the searched field at channel 0. These tests stand in for the evaluation of the conditions
 * of the conjunction: the truth value of the whole conjunction is read from channel 1, so the tests cover how the scorer
 * uses it and not how the conditions are evaluated.
 */
public class AndScorerTests extends AbstractRuntimeSearchEvaluatorTests {

    private static final String TEXT = "quick fox";

    public void testScoresOnlyTheRowsWhereTheConjunctionIsTrue() {
        And and = and(runtimeMatch("quick"), runtimeMatch("fox"));
        // Both searches match every row, so the sum of their scores is 2.0 for all of them. Whether the conjunction is
        // true for the row (true, false, null, true) decides which rows keep it.
        Double[] scores = score(and, true, false, null, true);
        assertThat(scores, equalTo(new Double[] { 2.0, 0.0, 0.0, 2.0 }));
    }

    public void testTrueConjunctionAddsOnlyTheScoresOfTheSearchesThatMatch() {
        And and = and(runtimeMatch("quick"), runtimeMatch("dog"));
        // Only the first search matches, so the sum is 1.0 for both rows. The row where the conjunction is true keeps it,
        // and the row where it is false scores zero.
        Double[] scores = score(and, true, false);
        assertThat(scores, equalTo(new Double[] { 1.0, 0.0 }));
    }

    public void testNoSearchBelowMeansNothingToGate() {
        And and = new And(Source.EMPTY, Literal.TRUE, Literal.TRUE);
        EvaluatorMapper.ToEvaluator toEvaluator = new FixedToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                throw new AssertionError("a conjunction without a search does not need an evaluator for its truth value");
            }
        };

        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(and, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        Block field = bytesRefBlock(context.blockFactory(), builder -> {
            builder.appendBytesRef(new BytesRef(TEXT));
            builder.appendBytesRef(new BytesRef(TEXT));
        });
        try (ExpressionEvaluator scorer = factory.get(context)) {
            Page page = new Page(field);
            try (DoubleBlock scores = (DoubleBlock) scorer.eval(page)) {
                assertEquals(2, scores.getPositionCount());
                assertEquals(0.0, scores.getDouble(0), 0.0);
                assertEquals(0.0, scores.getDouble(1), 0.0);
            } finally {
                page.releaseBlocks();
            }
        }
    }

    /**
     * When the evaluation of the truth value of the conjunction fails on a page, such as on a circuit breaker trip, after
     * both sides have scored it, the scorer releases what it reserved. The end of each test checks that the breaker is
     * back to zero.
     */
    public void testReleasesMemoryWhenTheTruthValueFails() {
        And and = and(runtimeMatch("quick"), runtimeMatch("fox"));
        expectFailure(and);
    }

    /**
     * When the evaluator of the truth value of the conjunction cannot be created, such as on a circuit breaker trip, the
     * evaluators that the sides already created are closed.
     */
    public void testClosesTheSidesWhenTheTruthValueEvaluatorCannotBeCreated() {
        And and = and(runtimeMatch("quick"), runtimeMatch("fox"));
        AtomicInteger created = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        EvaluatorMapper.ToEvaluator toEvaluator = new FixedToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return expression == and ? CANNOT_BE_CREATED : countingField(created, closed);
            }
        };

        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(and, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        expectThrows(CircuitBreakingException.class, () -> factory.get(context));
        assertTrue("the sides created their evaluators", created.get() > 0);
        assertEquals(created.get(), closed.get());
    }

    /**
     * When the scorer of the right side cannot be created, such as on a circuit breaker trip, the scorer of the left side that was
     * already created is closed.
     */
    public void testClosesTheLeftSideWhenTheRightSideCannotBeCreated() {
        Match left = runtimeMatch("quick");
        Match right = runtimeMatch("fox");
        And and = and(left, right);
        AtomicInteger created = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        EvaluatorMapper.ToEvaluator toEvaluator = new FixedToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return expression == right.field() ? CANNOT_BE_CREATED : countingField(created, closed);
            }
        };

        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(and, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        expectThrows(CircuitBreakingException.class, () -> factory.get(context));
        assertTrue("the left side created its evaluator", created.get() > 0);
        assertEquals(created.get(), closed.get());
    }

    /** Scores {@code and} over a page whose evaluation of the truth value of {@code and} trips the circuit breaker. */
    private void expectFailure(And and) {
        EvaluatorMapper.ToEvaluator toEvaluator = new FixedToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return expression == and ? FAILING : FIELD_AT_0;
            }
        };
        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(and, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        Block field = bytesRefBlock(context.blockFactory(), builder -> builder.appendBytesRef(new BytesRef(TEXT)));
        Block truth = truth(context.blockFactory(), true);
        try (ExpressionEvaluator scorer = factory.get(context)) {
            Page page = new Page(field, truth);
            try {
                expectThrows(CircuitBreakingException.class, () -> scorer.eval(page));
            } finally {
                page.releaseBlocks();
            }
        }
        assertEquals(0, context.breaker().getUsed());
    }

    /** Scores the conjunction over rows that all hold {@link #TEXT}, with the truth value of the conjunction per row. */
    private Double[] score(And and, Boolean... truth) {
        EvaluatorMapper.ToEvaluator toEvaluator = new FixedToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return expression == and ? TRUTH_AT_1 : FIELD_AT_0;
            }
        };
        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(and, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        Block field = bytesRefBlock(context.blockFactory(), builder -> {
            for (int i = 0; i < truth.length; i++) {
                builder.appendBytesRef(new BytesRef(TEXT));
            }
        });
        Block truthBlock = truth(context.blockFactory(), truth);
        try (ExpressionEvaluator scorer = factory.get(context)) {
            Page page = new Page(field, truthBlock);
            try (DoubleBlock result = (DoubleBlock) scorer.eval(page)) {
                Double[] scores = new Double[result.getPositionCount()];
                for (int p = 0; p < scores.length; p++) {
                    scores[p] = result.getDouble(result.getFirstValueIndex(p));
                }
                return scores;
            } finally {
                page.releaseBlocks();
            }
        }
    }

    private static Block truth(BlockFactory factory, Boolean... truth) {
        try (BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(truth.length)) {
            for (Boolean value : truth) {
                if (value == null) {
                    builder.appendNull();
                } else {
                    builder.appendBoolean(value);
                }
            }
            return builder.build();
        }
    }

    private static And and(Match left, Match right) {
        return new And(Source.EMPTY, left, right);
    }

    private static Match runtimeMatch(String query) {
        ReferenceAttribute field = new ReferenceAttribute(Source.EMPTY, "field", DataType.TEXT);
        Match match = new Match(Source.EMPTY, field, Literal.keyword(Source.EMPTY, query), null);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    /** The text of the searched field: the block at channel 0 of the page. */
    private static final ExpressionEvaluator.Factory FIELD_AT_0 = channel(0);

    /** The truth value of the whole conjunction: the block at channel 1 of the page. */
    private static final ExpressionEvaluator.Factory TRUTH_AT_1 = channel(1);

    /** An evaluator that trips the circuit breaker. */
                                                       /** A factory that trips the circuit breaker when it is asked for an evaluator. */
    private static final ExpressionEvaluator.Factory CANNOT_BE_CREATED = context -> {
        throw new CircuitBreakingException("create", CircuitBreaker.Durability.TRANSIENT);
    };

    /** The text of the searched field, counting the evaluators of it that are created and closed. */
    private static ExpressionEvaluator.Factory countingField(AtomicInteger created, AtomicInteger closed) {
        return context -> {
            created.incrementAndGet();
            return new ExpressionEvaluator() {
                @Override
                public Block eval(Page page) {
                    Block block = page.getBlock(0);
                    block.incRef();
                    return block;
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

    private static final ExpressionEvaluator.Factory FAILING = context -> new ExpressionEvaluator() {
        @Override
        public Block eval(Page page) {
            throw new CircuitBreakingException("evaluation", CircuitBreaker.Durability.TRANSIENT);
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    };

    private static ExpressionEvaluator.Factory channel(int channel) {
        return context -> new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                Block block = page.getBlock(channel);
                block.incRef();
                return block;
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        };
    }

    /** The parts of a {@link EvaluatorMapper.ToEvaluator} these tests do not vary. */
    private abstract static class FixedToEvaluator implements EvaluatorMapper.ToEvaluator {
        @Override
        public FoldContext foldCtx() {
            return FoldContext.small();
        }

        @Override
        public Analyzer getAnalyzer(String name) {
            return AbstractRuntimeSearchEvaluatorTests.toEvaluator().getAnalyzer(name);
        }
    }
}
