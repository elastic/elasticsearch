/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.core.Releasable;

import java.util.Arrays;

/**
 * State shared by all the {@link BlockArrowFormatter}s of one {@link ArrowResponse}, so that they don't each have to allocate
 * the scratch space they need to write a buffer.
 * <p>
 * Everything here lives on the heap and its size doesn't depend on the number of rows: a scratch array holds at most
 * {@link #SCRATCH_VALUES} values. The one exception is the cursor's scratch bytes, which hold a copy of a value stored off-heap
 * (Arrow-backed strings) and so can keep the largest single such value until {@link #close}.
 * <p>
 * The heap isn't accounted for by any circuit breaker, so anything that grows with the data must not be kept here.
 * Formatters must not allocate off-heap memory, such as Arrow buffers backed by an allocator, either.
 * <p>
 * An instance is not thread safe. Formatters use it while a response encodes a page, one at a time, and a scratch array is
 * only valid until the same kind of array is requested again, which is within a single {@link BlockArrowFormatter.BufWriter}
 * call at most.
 */
final class ArrowResponseState implements Releasable {

    /**
     * Number of values copied from a vector at once. 128 values keeps the arrays small, 1 KiB for longs, while keeping most of
     * the speedup of writing values in bulk: 64 is no cheaper in practice, and 512 allocates several times more for no extra
     * speed.
     */
    static final int SCRATCH_VALUES = 128;

    private long[] longs;
    private int[] ints;
    private double[] doubles;
    private PagedBytesCursor cursor;
    private BytesRef chunk;
    private static final ArrowBuf[] NO_HANDLES = new ArrowBuf[0];

    private ArrowBuf[] handles = NO_HANDLES;
    private int usedHandles;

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

    /**
     * A cursor to read values of a {@code BytesRefBlock} without copying them. It is only valid until the next call to this
     * method that a different caller makes, so it can't be held across {@link BlockArrowFormatter.BufWriter} calls. Pages
     * of bytes it points to stay reachable until the next value is read, or {@link #close}.
     */
    PagedBytesCursor cursor() {
        if (cursor == null) {
            cursor = new PagedBytesCursor();
        }
        return cursor;
    }

    /** A holder for the chunk of a value that {@link PagedBytesCursor#readPageChunk} returns. */
    BytesRef chunk() {
        if (chunk == null) {
            chunk = new BytesRef();
        }
        return chunk;
    }

    /**
     * Starts the encoding of a page: the handles that {@link #sizeHandle} returned are available again.
     */
    void startPage() {
        usedHandles = 0;
    }

    /**
     * An {@link ArrowBuf} that only has a size, for Arrow to compute where buffers are in a record batch. It has no memory
     * behind it: no allocator, no reference manager. Handles are reused from one page to the next, so they are only valid until
     * {@link #startPage} is called again, and the handles of a page never outnumber its buffers.
     */
    ArrowBuf sizeHandle(long size) {
        if (usedHandles == handles.length) {
            handles = Arrays.copyOf(handles, Math.max(16, handles.length * 2));
        }
        ArrowBuf handle = handles[usedHandles];
        if (handle == null) {
            handle = BlockArrowFormatter.dummyArrowBuf(0);
            handles[usedHandles] = handle;
        }
        usedHandles++;
        return handle.writerIndex(size);
    }

    /** Same as {@link #longs} for doubles. */
    double[] doubles(int wanted) {
        int length = Math.min(wanted, SCRATCH_VALUES);
        if (doubles == null || doubles.length < length) {
            doubles = new double[length];
        }
        return doubles;
    }

    /** Drops everything, so that the response doesn't keep pages of bytes alive. The state can still be used afterwards. */
    @Override
    public void close() {
        longs = null;
        ints = null;
        doubles = null;
        cursor = null;
        chunk = null;
        handles = NO_HANDLES;
        usedHandles = 0;
    }
}
