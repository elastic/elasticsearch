/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import java.util.IdentityHashMap;
import java.util.Map;

/**
 * Coalesces releases of a shared dictionary {@link BytesRefVector} on one driver or worker.
 * <p>
 * A Parquet column chunk publishes one dictionary vector and every ordinal page holds a
 * reference. Those pages are closed from many threads, and a per-page atomic decrement
 * bounces that vector's cache line. This records the releases as plain ints and applies
 * them with one {@link AbstractBlockRefCounted#releaseRefs(int)} per vector.
 * <p>
 * The map is not thread-safe. The owner runs on one thread at a time; a {@link ThreadLocal}
 * publishes the map to that thread for the duration of the slice. Counts stay on this object
 * when the thread changes, until {@link #flush()}.
 */
public final class SharedDictionaryReleases {

    /** Apply pending releases after this many page closes, so a long slice cannot retain every dictionary. */
    static final int FLUSH_INTERVAL = 64;

    private static final ThreadLocal<Frame> CURRENT = new ThreadLocal<>();

    private final Map<AbstractBlockRefCounted, Integer> pending = new IdentityHashMap<>();
    private int releases;
    private boolean flushing;

    /**
     * Makes {@code buffer} the target of {@link #closeVector} on this thread.
     * Nested activations are restored by {@link #deactivate()}.
     */
    public static void activate(SharedDictionaryReleases buffer) {
        CURRENT.set(new Frame(buffer, CURRENT.get()));
    }

    /**
     * Pops the activation from {@link #activate} and {@link #flush()}es that buffer.
     * Flushing here, not only from {@code DriverContext#finish}, covers a slice that blocks
     * or moves to another thread before the driver finishes.
     */
    public static void deactivate() {
        Frame frame = CURRENT.get();
        if (frame == null) {
            return;
        }
        try {
            frame.buffer.flush();
        } finally {
            if (frame.previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(frame.previous);
            }
        }
    }

    /**
     * Closes a dictionary vector. Inside an {@link #activate activation}, a vector marked with
     * {@link AbstractBlockRefCounted#enableBatchedReleases()} is recorded instead of released.
     * Every other vector is closed immediately.
     */
    public static void closeVector(BytesRefVector vector) {
        Frame frame = CURRENT.get();
        if (frame != null && vector instanceof AbstractBlockRefCounted counted && counted.batchedReleases()) {
            frame.buffer.release(counted);
        } else {
            vector.close();
        }
    }

    /** Records one release. Flushes when {@link #FLUSH_INTERVAL} releases have been recorded. */
    void release(AbstractBlockRefCounted vector) {
        pending.merge(vector, 1, Integer::sum);
        if (flushing) {
            return;
        }
        if (++releases >= FLUSH_INTERVAL) {
            flush();
        }
    }

    /**
     * Applies every recorded release. Entries are removed before {@code releaseRefs}, so a second
     * call is a no-op and a close that records another release cannot double-apply the batch
     * under iteration.
     */
    public void flush() {
        if (flushing) {
            return;
        }
        flushing = true;
        RuntimeException failure = null;
        try {
            while (pending.isEmpty() == false) {
                Map<AbstractBlockRefCounted, Integer> batch = new IdentityHashMap<>(pending);
                pending.clear();
                releases = 0;
                for (Map.Entry<AbstractBlockRefCounted, Integer> entry : batch.entrySet()) {
                    try {
                        entry.getKey().releaseRefs(entry.getValue());
                    } catch (RuntimeException e) {
                        if (failure == null) {
                            failure = e;
                        } else {
                            failure.addSuppressed(e);
                        }
                    }
                }
            }
        } finally {
            flushing = false;
        }
        if (failure != null) {
            throw failure;
        }
    }

    private record Frame(SharedDictionaryReleases buffer, Frame previous) {}
}
