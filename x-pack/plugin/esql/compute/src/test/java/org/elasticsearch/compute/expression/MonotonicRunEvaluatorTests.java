/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.expression;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * Checks {@link MonotonicRunEvaluator} against row by row evaluation of a monotonic function, {@code floorDiv(x, step)},
 * on pages made of sorted stretches in both directions, like the timestamps of several time series, and on unsorted pages.
 */
public class MonotonicRunEvaluatorTests extends ComputeTestCase {

    public void testSameResultsAsPerRow() {
        BlockFactory factory = blockFactory();
        DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
        long step = randomLongBetween(1, 1000);
        AtomicLong evaluations = new AtomicLong();
        try (ExpressionEvaluator eval = runEvaluator(step, evaluations).get(ctx)) {
            for (int page = 0; page < 20; page++) {
                int positions = randomIntBetween(1, 5000);
                long[] inputs = randomBoolean() ? sortedStretches(positions) : randomLongs(positions);
                try (Page p = new Page(factory.newLongArrayVector(inputs, inputs.length).asBlock()); Block result = eval.eval(p)) {
                    assertResults((LongBlock) result, inputs, step);
                }
            }
        }
    }

    public void testLongRunsEvaluateFewTimes() {
        BlockFactory factory = blockFactory();
        DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
        long step = 1000;
        int positions = 8192;
        long[] inputs = new long[positions];
        for (int i = 0; i < positions; i++) {
            inputs[i] = 1_000_000L - i; // descending, like timestamps of one series, ~8 results
        }
        AtomicLong evaluations = new AtomicLong();
        try (
            ExpressionEvaluator eval = runEvaluator(step, evaluations).get(ctx);
            Page p = new Page(factory.newLongArrayVector(inputs, positions).asBlock());
            Block result = eval.eval(p)
        ) {
            assertResults((LongBlock) result, inputs, step);
            assertThat(evaluations.get(), lessThan(positions / 20L));
        }
    }

    public void testConstantResultIsConstantBlock() {
        BlockFactory factory = blockFactory();
        DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
        long[] inputs = new long[100];
        for (int i = 0; i < inputs.length; i++) {
            inputs[i] = 5000 + i;
        }
        try (
            ExpressionEvaluator eval = runEvaluator(1_000_000, new AtomicLong()).get(ctx);
            Page p = new Page(factory.newLongArrayVector(inputs, inputs.length).asBlock());
            LongBlock result = (LongBlock) eval.eval(p)
        ) {
            assertTrue(result.asVector().isConstant());
            assertThat(result.getLong(0), equalTo(0L));
        }
    }

    public void testNullResultFallsBackToPerRow() {
        BlockFactory factory = blockFactory();
        DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
        long[] inputs = new long[100];
        for (int i = 0; i < inputs.length; i++) {
            inputs[i] = i - 50; // the function is null for negative inputs
        }
        try (
            ExpressionEvaluator eval = runEvaluator(10, new AtomicLong()).get(ctx);
            Page p = new Page(factory.newLongArrayVector(inputs, inputs.length).asBlock());
            LongBlock result = (LongBlock) eval.eval(p)
        ) {
            for (int i = 0; i < inputs.length; i++) {
                if (inputs[i] < 0) {
                    assertTrue(result.isNull(i));
                } else {
                    assertThat(result.getLong(i), equalTo(Math.floorDiv(inputs[i], 10L)));
                }
            }
        }
    }

    private long[] sortedStretches(int positions) {
        long[] inputs = new long[positions];
        int p = 0;
        while (p < positions) {
            int length = Math.min(positions - p, randomIntBetween(1, 2000));
            long x = randomLongBetween(0, 1_000_000);
            boolean descending = randomBoolean();
            for (int i = 0; i < length; i++) {
                inputs[p++] = x;
                long delta = randomBoolean() ? 0 : randomLongBetween(1, 50);
                x = descending ? Math.max(0, x - delta) : x + delta;
            }
        }
        return inputs;
    }

    private long[] randomLongs(int positions) {
        long[] inputs = new long[positions];
        for (int i = 0; i < positions; i++) {
            inputs[i] = randomLongBetween(0, 1_000_000);
        }
        return inputs;
    }

    private static void assertResults(LongBlock result, long[] inputs, long step) {
        LongVector vector = result.asVector();
        for (int i = 0; i < inputs.length; i++) {
            assertThat("position " + i, vector.getLong(i), equalTo(Math.floorDiv(inputs[i], step)));
        }
    }

    private static ExpressionEvaluator.Factory runEvaluator(long step, AtomicLong evaluations) {
        return new MonotonicRunEvaluator.Factory(floorDiv(step, evaluations), floorDiv(step, evaluations), 0);
    }

    /**
     * {@code floorDiv(x, step)} of channel 0, null for negative {@code x}, counting the rows it evaluates.
     */
    private static ExpressionEvaluator.Factory floorDiv(long step, AtomicLong evaluations) {
        return context -> new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                LongBlock input = page.getBlock(0);
                int positions = input.getPositionCount();
                evaluations.addAndGet(positions);
                try (LongBlock.Builder builder = context.blockFactory().newLongBlockBuilder(positions)) {
                    for (int i = 0; i < positions; i++) {
                        long x = input.getLong(i);
                        if (x < 0) {
                            builder.appendNull();
                        } else {
                            builder.appendLong(Math.floorDiv(x, step));
                        }
                    }
                    return builder.build();
                }
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        };
    }
}
