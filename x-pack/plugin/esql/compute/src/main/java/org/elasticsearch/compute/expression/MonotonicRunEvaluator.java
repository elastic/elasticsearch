/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.expression;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;

/**
 * Evaluates a monotonic function of one {@code long} input once per run of rows with the same result. For a monotonic
 * function, if {@code f(a) == f(b)} then every input between {@code a} and {@code b} has the same result. So the
 * evaluator computes the function at every {@link #STRIDES 64th} position, and fills the rows between two of them
 * whose results agree and whose inputs all lie between theirs. Where that fails, at a change of result or where the
 * inputs are not sorted, it samples every 8th position in between, and then every position. Rows of a time series
 * sorted by timestamp, with time buckets, cost about one evaluation per 64 rows plus a few per bucket.
 * <p>
 * The function is evaluated on the sampled inputs in one batch per round by {@code probe}, which reads its input from
 * channel 0. Pages whose input has nulls or multivalues, and pages on which the function returns null, go to
 * {@code perRow}, which also owns {@code toString}. Per-page scratch arrays are bounded by the page size and not
 * tracked by the circuit breaker, like those of the hashes. Instances are created per driver and are not thread-safe.
 */
public final class MonotonicRunEvaluator implements ExpressionEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(MonotonicRunEvaluator.class);
    /** Distances between sampled positions, one sampling round each. The last must be 1. */
    static final int[] STRIDES = { 64, 8, 1 };

    public record Factory(ExpressionEvaluator.Factory perRow, ExpressionEvaluator.Factory probe, int inputChannel)
        implements
            ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            ExpressionEvaluator row = perRow.get(context);
            try {
                return new MonotonicRunEvaluator(row, probe.get(context), inputChannel, context.blockFactory());
            } catch (RuntimeException e) {
                Releasables.closeExpectNoException(row);
                throw e;
            }
        }

        @Override
        public boolean eagerEvalSafeInLazy() {
            return perRow.eagerEvalSafeInLazy();
        }

        @Override
        public String toString() {
            return perRow.toString();
        }
    }

    private final ExpressionEvaluator perRow;
    private final ExpressionEvaluator probe;
    private final int inputChannel;
    private final BlockFactory blockFactory;

    /** Positions sampled in the current round. */
    private int[] samples = new int[256];
    private int sampleCount;
    /** Results by position, valid at the sampled positions. */
    private long[] results = new long[0];
    /** Pairs of sampled positions whose rows in between are not filled yet, as {@code start, end, start, end...}. */
    private int[] gaps = new int[256];
    private int gapCount;
    private int[] nextGaps = new int[256];
    private int nextGapCount;

    private MonotonicRunEvaluator(ExpressionEvaluator perRow, ExpressionEvaluator probe, int inputChannel, BlockFactory blockFactory) {
        this.perRow = perRow;
        this.probe = probe;
        this.inputChannel = inputChannel;
        this.blockFactory = blockFactory;
    }

    @Override
    public Block eval(Page page) {
        LongVector input = ((LongBlock) page.getBlock(inputChannel)).asVector();
        if (input == null || input.getPositionCount() < STRIDES[0]) {
            return perRow.eval(page);
        }
        Block result = evalRuns(input);
        return result != null ? result : perRow.eval(page);
    }

    /**
     * Evaluates by runs, or returns {@code null} if the function returned null somewhere, leaving the page to
     * {@code perRow} so its warnings and nulls are reported as usual.
     */
    private Block evalRuns(LongVector input) {
        final int positionCount = input.getPositionCount();
        if (results.length < positionCount) {
            results = new long[positionCount];
        }
        try (LongVector.FixedBuilder builder = blockFactory.newLongVectorFixedBuilder(positionCount, true)) {
            sampleCount = 0;
            gapCount = 0;
            int previous = 0;
            sample(0);
            for (int p = STRIDES[0]; p < positionCount - 1; p += STRIDES[0]) {
                sample(p);
                addGap(previous, p);
                previous = p;
            }
            sample(positionCount - 1);
            addGap(previous, positionCount - 1);
            for (int round = 1; round <= STRIDES.length; round++) {
                if (evaluateSamples(input, builder) == false) {
                    return null;
                }
                if (round == STRIDES.length) {
                    break;
                }
                boolean allFilled = refine(input, builder, STRIDES[round]);
                if (round == 1 && allFilled && results[0] == results[positionCount - 1]) {
                    // every gap agrees with its ends, so the page is one run
                    return blockFactory.newConstantLongBlockWith(results[0], positionCount);
                }
            }
            return builder.build().asBlock();
        }
    }

    /**
     * Fills the gaps whose ends agree, and samples the others every {@code stride} positions for the next round.
     * Returns {@code true} if every gap was filled.
     */
    private boolean refine(LongVector input, LongVector.FixedBuilder builder, int stride) {
        sampleCount = 0;
        nextGapCount = 0;
        boolean allFilled = true;
        for (int g = 0; g < gapCount; g += 2) {
            final int start = gaps[g];
            final int end = gaps[g + 1];
            if (end - start <= 1 || fill(input, builder, start, end)) {
                continue;
            }
            allFilled = false;
            int previous = start;
            for (int p = start + stride; p < end; p += stride) {
                sample(p);
                addNextGap(previous, p);
                previous = p;
            }
            addNextGap(previous, end);
        }
        int[] swap = gaps;
        gaps = nextGaps;
        nextGaps = swap;
        gapCount = nextGapCount;
        return allFilled;
    }

    /**
     * Fills the rows between {@code start} and {@code end} with their result if both ends have the same result and
     * every input in between lies between theirs, which for a monotonic function means the same result too.
     */
    private boolean fill(LongVector input, LongVector.FixedBuilder builder, int start, int end) {
        final long result = results[start];
        if (result != results[end]) {
            return false;
        }
        final long a = input.getLong(start);
        final long b = input.getLong(end);
        final long min = Math.min(a, b);
        final long max = Math.max(a, b);
        for (int p = start + 1; p < end; p++) {
            final long x = input.getLong(p);
            if (x < min || x > max) {
                return false;
            }
            builder.appendLong(p, result);
        }
        return true;
    }

    /**
     * Evaluates the function on the inputs at the sampled positions in one batch. Returns {@code false} if it
     * returned null for any of them.
     */
    private boolean evaluateSamples(LongVector input, LongVector.FixedBuilder builder) {
        if (sampleCount == 0) {
            return true;
        }
        try (LongVector.FixedBuilder inputs = blockFactory.newLongVectorFixedBuilder(sampleCount, true)) {
            for (int i = 0; i < sampleCount; i++) {
                inputs.appendLong(i, input.getLong(samples[i]));
            }
            Page samplePage = new Page(inputs.build().asBlock());
            try (LongBlock evaluated = (LongBlock) probe.eval(samplePage)) {
                LongVector vector = evaluated.asVector();
                if (vector == null) {
                    return false;
                }
                for (int i = 0; i < sampleCount; i++) {
                    final long result = vector.getLong(i);
                    results[samples[i]] = result;
                    builder.appendLong(samples[i], result);
                }
                return true;
            } finally {
                samplePage.releaseBlocks();
            }
        }
    }

    private void sample(int position) {
        if (sampleCount == samples.length) {
            samples = Arrays.copyOf(samples, sampleCount << 1);
        }
        samples[sampleCount++] = position;
    }

    private void addGap(int start, int end) {
        if (gapCount + 2 > gaps.length) {
            gaps = Arrays.copyOf(gaps, gaps.length << 1);
        }
        gaps[gapCount++] = start;
        gaps[gapCount++] = end;
    }

    private void addNextGap(int start, int end) {
        if (nextGapCount + 2 > nextGaps.length) {
            nextGaps = Arrays.copyOf(nextGaps, nextGaps.length << 1);
        }
        nextGaps[nextGapCount++] = start;
        nextGaps[nextGapCount++] = end;
    }

    @Override
    public long baseRamBytesUsed() {
        return BASE_RAM_BYTES_USED + perRow.baseRamBytesUsed() + probe.baseRamBytesUsed();
    }

    @Override
    public String toString() {
        return perRow.toString();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(perRow, probe);
    }
}
