/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.querydsl.query.MatchQuery;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.greaterThan;

/**
 * Checks that the evaluator factories of a runtime {@code match} charge their compiled query to the request breaker
 * while any of their evaluators is open.
 */
public class MemoryChargingEvaluatorFactoryTests extends ESTestCase {

    /** Counts the field evaluators that are open, so a test can tell that none leaked. */
    private final AtomicInteger openFieldEvaluators = new AtomicInteger();

    private final ExpressionEvaluator.Factory fieldFactory = context -> {
        openFieldEvaluators.incrementAndGet();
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
                openFieldEvaluators.decrementAndGet();
            }
        };
    };

    /**
     * Two drivers of one factory charge the query once, and the charge stays until the last evaluator closes.
     */
    public void testChargesOnceWhileEvaluatorsAreOpen() {
        MatchQuery query = fuzzyMatch();
        long expected = RuntimeSearch.compileQuery(query, Lucene.STANDARD_ANALYZER).ramBytes();
        assertThat(expected, greaterThan(0L));

        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(expected));
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        ExpressionEvaluator.Factory factory = evaluatorFactory(query);
        assertEquals(0, breaker.getUsed());

        ExpressionEvaluator first = factory.get(driverContext(parent));
        assertEquals(expected, breaker.getUsed());
        ExpressionEvaluator second = factory.get(driverContext(parent));
        assertEquals(expected, breaker.getUsed());

        first.close();
        assertEquals(expected, breaker.getUsed());
        second.close();
        assertEquals(0, breaker.getUsed());
        assertEquals(0, openFieldEvaluators.get());

        // The factory charges again for evaluators created after the last one closed
        try (ExpressionEvaluator third = factory.get(driverContext(parent))) {
            assertEquals(expected, breaker.getUsed());
        }
        assertEquals(0, breaker.getUsed());
    }

    /**
     * A breaker with less room than the query needs fails the evaluator's creation and keeps no reservation.
     */
    public void testBreaksWhenQueryDoesNotFit() {
        MatchQuery query = fuzzyMatch();
        long expected = RuntimeSearch.compileQuery(query, Lucene.STANDARD_ANALYZER).ramBytes();
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(randomLongBetween(0, expected - 1)));
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        ExpressionEvaluator.Factory factory = evaluatorFactory(query);

        expectThrows(CircuitBreakingException.class, () -> factory.get(driverContext(parent)));
        assertEquals(0, breaker.getUsed());
        assertEquals(0, openFieldEvaluators.get());
    }

    /**
     * When the wrapped factory fails to create its evaluator, the charge taken for it is released.
     */
    public void testReleasesChargeWhenEvaluatorCreationFails() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofKb(1));
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        ExpressionEvaluator.Factory failing = context -> { throw new IllegalStateException("no evaluator"); };
        ExpressionEvaluator.Factory factory = new MemoryChargingEvaluatorFactory(failing, 512);

        expectThrows(IllegalStateException.class, () -> factory.get(driverContext(parent)));
        assertEquals(0, breaker.getUsed());
    }

    /**
     * Drivers create and close their evaluators on their own threads. The charge never exceeds one query, and nothing
     * stays reserved at the end.
     */
    public void testConcurrentDrivers() {
        long bytes = between(1, 1024);
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(bytes));
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        ExpressionEvaluator.Factory factory = new MemoryChargingEvaluatorFactory(fieldFactory, bytes);

        startInParallel(between(2, 8), thread -> {
            for (int i = 0; i < 1000; i++) {
                try (ExpressionEvaluator evaluator = factory.get(driverContext(parent))) {
                    assertEquals(bytes, breaker.getUsed());
                }
            }
        });
        assertEquals(0, breaker.getUsed());
        assertEquals(0, openFieldEvaluators.get());
    }

    private ExpressionEvaluator.Factory evaluatorFactory(MatchQuery query) {
        return randomBoolean()
            ? RuntimeSearch.textEvaluatorForQuery(Source.EMPTY, fieldFactory, query, null, null)
            : RuntimeSearch.textScoreEvaluatorForQuery(Source.EMPTY, fieldFactory, query, null, null);
    }

    private static MatchQuery fuzzyMatch() {
        return new MatchQuery(Source.EMPTY, RuntimeSearch.CONTENT_FIELD, "brwon foxx", Map.of("lenient", true, "fuzziness", "AUTO"));
    }

    /** A driver context the way the planner builds it: a child block factory on a breaker local to the driver. */
    private static DriverContext driverContext(BlockFactory parent) {
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent.breaker(), 0, 0);
        return new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, parent.newChildFactory(local), null);
    }
}
