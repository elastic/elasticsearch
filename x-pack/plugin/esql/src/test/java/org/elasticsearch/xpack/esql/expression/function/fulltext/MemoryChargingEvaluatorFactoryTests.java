/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.util.BytesRef;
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
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.predicate.logical.BooleanLogicExpressionEvaluator;
import org.elasticsearch.xpack.esql.querydsl.query.MatchPhraseQuery;
import org.elasticsearch.xpack.esql.querydsl.query.MatchQuery;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Checks that the evaluator factories of a runtime {@code match} and {@code match_phrase} charge their compiled query
 * to the request breaker while any of their evaluators that has evaluated a page is open.
 */
public class MemoryChargingEvaluatorFactoryTests extends ESTestCase {

    /** Room the breaker needs on top of the query for the blocks an evaluator builds for one page. */
    private static final long ROOM_FOR_BLOCKS = ByteSizeValue.ofMb(1).getBytes();

    /** Builds the filter or the score evaluator factory of a query. */
    private static final List<BiFunction<ExpressionEvaluator.Factory, Query, ExpressionEvaluator.Factory>> EVALUATORS = List.of(
        (field, query) -> RuntimeSearch.textEvaluatorForQuery(Source.EMPTY, field, query, null, null),
        (field, query) -> RuntimeSearch.textScoreEvaluatorForQuery(Source.EMPTY, field, query, null, null)
    );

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
     * Two drivers of one factory charge the query once, from the first page one of them evaluates until the last of
     * them closes. Holds for the filter and the score evaluator of {@code match} and {@code match_phrase}.
     */
    public void testChargesOnceWhileEvaluatorsAreOpen() {
        for (Query query : List.of(fuzzyMatch(), matchPhrase())) {
            long expected = RuntimeSearch.compileQuery(query, Lucene.STANDARD_ANALYZER).ramBytes();
            assertThat(expected, greaterThan(0L));
            for (var evaluators : EVALUATORS) {
                CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(expected + ROOM_FOR_BLOCKS));
                BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
                ExpressionEvaluator.Factory factory = evaluators.apply(fieldFactory, query);

                ExpressionEvaluator first = factory.get(driverContext(parent));
                ExpressionEvaluator second = factory.get(driverContext(parent));
                assertEquals(0, breaker.getUsed());

                evalPage(first);
                assertEquals(expected, breaker.getUsed());
                evalPage(first);
                evalPage(second);
                assertEquals(expected, breaker.getUsed());

                first.close();
                assertEquals(expected, breaker.getUsed());
                second.close();
                assertEquals(0, breaker.getUsed());
                assertEquals(0, openFieldEvaluators.get());

                // The factory charges again for evaluators that run after the last one closed
                try (ExpressionEvaluator third = factory.get(driverContext(parent))) {
                    evalPage(third);
                    assertEquals(expected, breaker.getUsed());
                }
                assertEquals(0, breaker.getUsed());
            }
        }
    }

    /**
     * An evaluator that is closed without having evaluated a page charges nothing and releases nothing.
     */
    public void testEvaluatorWithoutPagesChargesNothing() {
        long bytes = between(1, 1024);
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(bytes));
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        ExpressionEvaluator.Factory factory = new MemoryChargingEvaluatorFactory(fieldFactory, bytes);

        ExpressionEvaluator running = factory.get(driverContext(parent));
        evalPage(running);
        factory.get(driverContext(parent)).close();
        assertEquals(bytes, breaker.getUsed());

        running.close();
        assertEquals(0, breaker.getUsed());
        assertEquals(0, openFieldEvaluators.get());
    }

    /**
     * A breaker with less room than the query needs fails the first page and keeps no reservation.
     */
    public void testBreaksWhenQueryDoesNotFit() {
        Query query = fuzzyMatch();
        long expected = RuntimeSearch.compileQuery(query, Lucene.STANDARD_ANALYZER).ramBytes();
        for (var evaluators : EVALUATORS) {
            CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(randomLongBetween(0, expected - 1)));
            BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);

            try (ExpressionEvaluator evaluator = evaluators.apply(fieldFactory, query).get(driverContext(parent))) {
                expectThrows(CircuitBreakingException.class, () -> evalPage(evaluator));
                assertEquals(0, breaker.getUsed());
            }
            assertEquals(0, breaker.getUsed());
            assertEquals(0, openFieldEvaluators.get());
        }
    }

    /**
     * The factory of {@code a AND b} creates the evaluator of {@code a} and does not close it when creating the one of
     * {@code b} fails. Such an evaluator must not leave bytes on the breaker.
     */
    public void testEvaluatorThatIsNeverClosedHoldsNoCharge() {
        long bytes = between(1, 1024);
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofBytes(bytes));
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        ExpressionEvaluator.Factory failing = context -> { throw new IllegalStateException("no evaluator"); };
        ExpressionEvaluator.Factory and = new BooleanLogicExpressionEvaluator.Factory(
            null,
            new MemoryChargingEvaluatorFactory(fieldFactory, bytes),
            failing
        );

        expectThrows(IllegalStateException.class, () -> and.get(driverContext(parent)));
        assertEquals(0, breaker.getUsed());
    }

    /**
     * Drivers run and close their evaluators on their own threads. The charge never exceeds one query, and nothing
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
                    evalPage(evaluator);
                    assertEquals(bytes, breaker.getUsed());
                }
            }
        });
        assertEquals(0, breaker.getUsed());
        assertEquals(0, openFieldEvaluators.get());
    }

    /**
     * A breaker that fails at random fails the charge or the blocks of a page. Either way nothing stays reserved once
     * the evaluator is closed.
     */
    public void testCrankyBreaker() {
        CircuitBreaker breaker = new CrankyCircuitBreakerService.CrankyCircuitBreaker();
        BlockFactory parent = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        for (var evaluators : EVALUATORS) {
            ExpressionEvaluator.Factory factory = evaluators.apply(fieldFactory, fuzzyMatch());
            for (int i = 0; i < 100; i++) {
                try (ExpressionEvaluator evaluator = factory.get(driverContext(parent))) {
                    evalPage(evaluator);
                } catch (CircuitBreakingException e) {
                    assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                }
                assertEquals(0, breaker.getUsed());
            }
        }
        assertEquals(0, openFieldEvaluators.get());
    }

    private static MatchQuery fuzzyMatch() {
        return new MatchQuery(Source.EMPTY, RuntimeSearch.CONTENT_FIELD, "brwon foxx", Map.of("lenient", true, "fuzziness", "AUTO"));
    }

    private static MatchPhraseQuery matchPhrase() {
        return new MatchPhraseQuery(Source.EMPTY, RuntimeSearch.CONTENT_FIELD, "brown fox", Map.of("slop", 1));
    }

    /** A driver context the way the planner builds it: a child block factory on a breaker local to the driver. */
    private static DriverContext driverContext(BlockFactory parent) {
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent.breaker(), 0, 0);
        return new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, parent.newChildFactory(local), null);
    }

    /** Evaluates one page of text. The page's own block is not charged to the breaker under test. */
    private static void evalPage(ExpressionEvaluator evaluator) {
        Block text = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(new BytesRef("the quick brown fox"), 2);
        try {
            evaluator.eval(new Page(text)).close();
        } finally {
            text.close();
        }
    }
}
