/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.logical;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DoubleBlock;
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
import org.elasticsearch.xpack.esql.score.ScoreMapper;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests the scorer of {@link And} and {@link Or}, which adds the scores of its two sides.
 */
public class BinaryLogicScorerTests extends AbstractRuntimeSearchEvaluatorTests {

    /**
     * Each side is mapped to its scorer factory once, however many drivers get a scorer from it. Mapping a side can be
     * expensive: a runtime {@code match} analyzes its query string, and with options compiles a Lucene query.
     */
    public void testSidesAreMappedOnce() {
        // With options a runtime match scores through a compiled Lucene query, without them through its analyzed query terms.
        MapExpression options = randomBoolean() ? mapOptions("operator", "AND") : null;
        Match fox = runtimeMatch("fox", options);
        Match dog = runtimeMatch("dog", options);
        BinaryLogic logic = randomBoolean() ? new And(Source.EMPTY, fox, dog) : new Or(Source.EMPTY, fox, dog);

        // A match asks for the evaluator of its field once each time it is mapped to a scorer factory.
        AtomicInteger sidesMapped = new AtomicInteger();
        EvaluatorMapper.ToEvaluator delegate = toEvaluator();
        EvaluatorMapper.ToEvaluator toEvaluator = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                if (expression == logic) {
                    // The scorer of a conjunction also asks for whether the conjunction is true, which is not a side
                    return ALWAYS_TRUE;
                }
                sidesMapped.incrementAndGet();
                return delegate.apply(expression);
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
        assertEquals(2, sidesMapped.get());

        int drivers = between(2, 5);
        for (int d = 0; d < drivers; d++) {
            DriverContext context = driverContext();
            Block field = bytesRefBlock(context.blockFactory(), builder -> {
                builder.appendBytesRef(new BytesRef("quick fox"));
                builder.appendBytesRef(new BytesRef("lazy dog"));
                builder.appendBytesRef(new BytesRef("fox and dog"));
                builder.appendBytesRef(new BytesRef("cat"));
            });
            try (ExpressionEvaluator scorer = factory.get(context)) {
                Page page = new Page(field);
                try (DoubleBlock scores = (DoubleBlock) scorer.eval(page)) {
                    assertEquals(4, scores.getPositionCount());
                    assertEquals(1.0, scores.getDouble(0), 0.0);
                    assertEquals(1.0, scores.getDouble(1), 0.0);
                    assertEquals(2.0, scores.getDouble(2), 0.0);
                    assertEquals(0.0, scores.getDouble(3), 0.0);
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(2, sidesMapped.get());
    }

    private static final ExpressionEvaluator.Factory ALWAYS_TRUE = context -> new ExpressionEvaluator() {
        @Override
        public Block eval(Page page) {
            return context.blockFactory().newConstantBooleanBlockWith(true, page.getPositionCount());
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
