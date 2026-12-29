/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene;

import org.elasticsearch.index.search.stats.ShardSearchStats;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * The slices of a shard not read yet, in all and per window when the segments of the shard span several windows, see
 * {@link ShardContext#addUnfinishedSlices(int, long)}. Called from several drivers at once.
 */
public final class UnfinishedSlices {
    private final AtomicInteger total = new AtomicInteger();
    /**
     * Per window, created by the first slice that reads windows.
     */
    private volatile AtomicIntegerArray perWindow;
    /**
     * The number of windows the slices read so far, so that {@link #windows()} only looks at those.
     */
    private final AtomicInteger windowsRead = new AtomicInteger();

    /**
     * Adds {@code delta} slices that read {@code windows}, bit {@code w} for window {@code w}, or 0 when the segments of the shard
     * need no split.
     */
    public void add(int delta, long windows) {
        total.addAndGet(delta);
        if (windows != 0) {
            AtomicIntegerArray counts = perWindow();
            windowsRead.accumulateAndGet(Long.SIZE - Long.numberOfLeadingZeros(windows), Math::max);
            for (long remaining = windows; remaining != 0; remaining &= remaining - 1) {
                counts.addAndGet(Long.numberOfTrailingZeros(remaining), delta);
            }
        }
    }

    private AtomicIntegerArray perWindow() {
        AtomicIntegerArray counts = perWindow;
        if (counts == null) {
            synchronized (this) {
                counts = perWindow;
                if (counts == null) {
                    counts = perWindow = new AtomicIntegerArray(Long.SIZE);
                }
            }
        }
        return counts;
    }

    /**
     * Whether a slice is not read yet. The supplier holds only the counts.
     */
    public BooleanSupplier any() {
        return () -> total.get() > 0;
    }

    /**
     * The windows with a slice not read yet, or {@link ShardSearchStats#ALL_WINDOWS} when the segments of the shard need no split.
     */
    public LongSupplier windows() {
        return () -> {
            AtomicIntegerArray counts = perWindow;
            if (counts == null) {
                return ShardSearchStats.ALL_WINDOWS;
            }
            long windows = 0;
            for (int w = 0, read = windowsRead.get(); w < read; w++) {
                if (counts.get(w) > 0) {
                    windows |= 1L << w;
                }
            }
            return windows;
        };
    }

    public int count() {
        return total.get();
    }
}
