/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.common.unit.ByteSizeValue;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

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
 * <p>
 * A recorded release may hold the last reference to a dictionary whose owner has
 * {@link AbstractBlockRefCounted#releaseOwnerReference() released} it, so its bytes stay on the
 * breaker until the flush. The size of each such pending vector is summed and a flush is forced
 * once that reaches a cap, bounding what one buffer (not the node) retains. Vectors whose owner
 * still holds them are not counted: flushing them early would free nothing.
 */
public final class SharedDictionaryReleases {

    /** Apply pending releases after this many page closes, so a long slice cannot retain every dictionary. */
    static final int FLUSH_INTERVAL = 64;
    /** Default cap on the summed size of pending owner-released vectors before a forced flush. */
    static final long MAX_PENDING_BYTES = ByteSizeValue.ofMb(4).getBytes();

    private static final ThreadLocal<Frame> CURRENT = new ThreadLocal<>();

    private final Map<AbstractBlockRefCounted, Integer> pending = new IdentityHashMap<>();
    /** Pending vectors whose size is in {@link #pendingBytes}. */
    private final Set<AbstractBlockRefCounted> sized = Collections.newSetFromMap(new IdentityHashMap<>());
    private final long maxPendingBytes;
    private int releases;
    private long pendingBytes;
    private boolean flushing;

    public SharedDictionaryReleases() {
        this(MAX_PENDING_BYTES);
    }

    SharedDictionaryReleases(long maxPendingBytes) {
        this.maxPendingBytes = maxPendingBytes;
    }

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

    /**
     * Records one release. Flushes when {@link #FLUSH_INTERVAL} releases have been recorded, or
     * when the pending owner-released vectors reach {@code maxPendingBytes}.
     */
    void release(AbstractBlockRefCounted vector) {
        pending.merge(vector, 1, Integer::sum);
        if (vector.ownerReleased() && vector instanceof Accountable accountable && sized.add(vector)) {
            pendingBytes += accountable.ramBytesUsed();
        }
        if (flushing) {
            return;
        }
        if (++releases >= FLUSH_INTERVAL || pendingBytes >= maxPendingBytes) {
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
                sized.clear();
                releases = 0;
                pendingBytes = 0;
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
