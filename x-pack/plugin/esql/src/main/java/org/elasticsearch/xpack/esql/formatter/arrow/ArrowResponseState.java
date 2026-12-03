/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

/**
 * State shared by all the {@link BlockArrowFormatter}s of one {@link ArrowResponse}, so that they don't each have to allocate
 * the scratch space they need to write a buffer.
 * <p>
 * Everything here lives on the heap and its size doesn't depend on the number of rows: a scratch array holds at most
 * {@link #SCRATCH_VALUES} values. The heap isn't accounted for by any circuit breaker, so anything that grows with the data
 * must not be kept here. Formatters must not allocate off-heap memory, such as Arrow buffers backed by an allocator, either.
 * <p>
 * An instance is not thread safe. Formatters use it while a response encodes a page, one at a time, and a scratch array is
 * only valid until the same kind of array is requested again, which is within a single {@link BlockArrowFormatter.BufWriter}
 * call at most.
 */
final class ArrowResponseState {

    /**
     * Number of values copied from a vector at once. 128 values keeps the arrays small, 1 KiB for longs, while keeping most of
     * the speedup of writing values in bulk: 64 is no cheaper in practice, and 512 allocates several times more for no extra
     * speed.
     */
    static final int SCRATCH_VALUES = 128;

    private long[] longs;
    private int[] ints;
    private double[] doubles;

    /**
     * An array to copy longs into before writing them, of at most {@link #SCRATCH_VALUES} values (or fewer if
     * {@code wanted} is smaller). Its contents are unspecified.
     */
    long[] longs(int wanted) {
        int length = Math.min(wanted, SCRATCH_VALUES);
        if (longs == null || longs.length < length) {
            longs = new long[length];
        }
        return longs;
    }

    /** Same as {@link #longs} for ints. */
    int[] ints(int wanted) {
        int length = Math.min(wanted, SCRATCH_VALUES);
        if (ints == null || ints.length < length) {
            ints = new int[length];
        }
        return ints;
    }

    /** Same as {@link #longs} for doubles. */
    double[] doubles(int wanted) {
        int length = Math.min(wanted, SCRATCH_VALUES);
        if (doubles == null || doubles.length < length) {
            doubles = new double[length];
        }
        return doubles;
    }
}
