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
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.AbstractRuntimeSearchEvaluatorTests;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.score.ScoreMapper;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests the scorer of {@link And} and {@link Or} when a side fails or has no score for a row.
 */
public class BinaryLogicScorerFailureTests extends AbstractRuntimeSearchEvaluatorTests {

    /**
     * When the scorer of one side fails on a page, such as on a circuit breaker trip, the scorer releases what it
     * reserved for that page.
     */
    public void testReleasesMemoryWhenASideFails() {
        Match fox = runtimeMatch("fox", null);
        Match dog = runtimeMatch("dog", null);
        BinaryLogic logic = randomBoolean() ? new And(Source.EMPTY, fox, dog) : new Or(Source.EMPTY, fox, dog);

        // Each side asks for the evaluator of its field once. One of the two gets a field evaluator that fails.
        int failingSide = between(0, 1);
        AtomicInteger sidesMapped = new AtomicInteger();
        EvaluatorMapper.ToEvaluator delegate = toEvaluator();
        EvaluatorMapper.ToEvaluator toEvaluator = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return sidesMapped.getAndIncrement() == failingSide ? FAILING_FIELD : delegate.apply(expression);
            }

            @Override
            public FoldContext foldCtx() {
                return delegate.foldCtx();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return delegate.getAnalyzer(name);
            }
        };

        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(logic, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        Block field = bytesRefBlock(context.blockFactory(), builder -> builder.appendBytesRef(new BytesRef("quick fox")));
        try (ExpressionEvaluator scorer = factory.get(context)) {
            Page page = new Page(field);
            try {
                expectThrows(CircuitBreakingException.class, () -> scorer.eval(page));
            } finally {
                page.releaseBlocks();
            }
        }
        assertEquals(0, context.breaker().getUsed());
    }

    /** The evaluator of a field whose read trips the circuit breaker. */
    private static final ExpressionEvaluator.Factory FAILING_FIELD = context -> new ExpressionEvaluator() {
        @Override
        public Block eval(Page page) {
            throw new CircuitBreakingException("field", CircuitBreaker.Durability.TRANSIENT);
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    };

    /**
     * A runtime {@code knn} has no score for a row whose vector has other dimensions than the query vector: its scorer
     * returns null. The side adds nothing for that row, and for an {@code OR} the other side's score stands. An {@code AND}
     * with a side that has no score is null, not true, so it adds nothing at all.
     */
    public void testNullSideAddsNothing() {
        ReferenceAttribute vector = new ReferenceAttribute(Source.EMPTY, "vector", DataType.DENSE_VECTOR);
        Knn twoDimKnn = new Knn(Source.EMPTY, vector, new Literal(Source.EMPTY, List.of(1.0f, 0.0f), DataType.DENSE_VECTOR), null);
        assertTrue("expected a runtime search, not a pushed-down query", twoDimKnn.isRuntimeSearch());
        Knn threeDimKnn = new Knn(Source.EMPTY, vector, new Literal(Source.EMPTY, List.of(1.0f, 0.0f, 0.0f), DataType.DENSE_VECTOR), null);
        boolean twoDimOnLeft = randomBoolean();
        Expression left = twoDimOnLeft ? twoDimKnn : threeDimKnn;
        Expression right = twoDimOnLeft ? threeDimKnn : twoDimKnn;
        BinaryLogic logic = randomBoolean() ? new And(Source.EMPTY, left, right) : new Or(Source.EMPTY, left, right);

        // The scorer of a conjunction also asks whether the conjunction is true. A knn that has no score warns and gives
        // null, so the conjunction is null for every row.
        EvaluatorMapper.ToEvaluator delegate = toEvaluator();
        EvaluatorMapper.ToEvaluator toEvaluator = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return expression == logic ? NULL_CONJUNCTION : delegate.apply(expression);
            }

            @Override
            public FoldContext foldCtx() {
                return delegate.foldCtx();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return delegate.getAnalyzer(name);
            }
        };

        ExpressionEvaluator.Factory factory = ScoreMapper.toScorer(logic, EmptyIndexedByShardId.instance(), toEvaluator);
        DriverContext context = driverContext();
        Block field;
        try (FloatBlock.Builder builder = context.blockFactory().newFloatBlockBuilder(5)) {
            // two dimensions: only the two-dimension knn scores it
            builder.beginPositionEntry().appendFloat(1.0f).appendFloat(0.0f).endPositionEntry();
            // three dimensions: only the three-dimension knn scores it
            builder.beginPositionEntry().appendFloat(1.0f).appendFloat(0.0f).appendFloat(0.0f).endPositionEntry();
            field = builder.build();
        }
        try (ExpressionEvaluator scorer = factory.get(context)) {
            Page page = new Page(field);
            try (DoubleBlock scores = (DoubleBlock) scorer.eval(page)) {
                assertEquals(2, scores.getPositionCount());
                assertFalse(scores.mayHaveNulls());
                double expected = logic instanceof And ? 0.0 : 1.0;
                assertEquals(expected, scores.getDouble(0), 0.0);
                assertEquals(expected, scores.getDouble(1), 0.0);
            } finally {
                page.releaseBlocks();
            }
        }
        assertEquals(0, context.breaker().getUsed());
    }

    /** Whether a conjunction is true, for a conjunction that has a side with no score: null for every row. */
    private static final ExpressionEvaluator.Factory NULL_CONJUNCTION = context -> new ExpressionEvaluator() {
        @Override
        public Block eval(Page page) {
            return context.blockFactory().newConstantNullBlock(page.getPositionCount());
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    };

    private static Match runtimeMatch(String query, MapExpression options) {
        ReferenceAttribute field = new ReferenceAttribute(Source.EMPTY, "field", DataType.TEXT);
        Match match = new Match(Source.EMPTY, field, Literal.keyword(Source.EMPTY, query), options);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }
}
