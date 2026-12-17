/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.lucene;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

/// Measures how long closing a local, not-yet-uploaded index input takes.
///
/// [IndexDirectory#openInput] used to rewrite `READONCE` to `DEFAULT` for local files, so every one-pass read (compound-file build,
/// checksum, upload) was mmap-ed in a *shared* arena, and closing a shared arena is a JVM-wide thread handshake. Under load those
/// handshakes serialized behind each other and dominated the final flush of a primary relocation. Such reads now go through NIO
/// ([org.elasticsearch.index.store.Store.StreamRead]), and this tracker is what shows whether closes still cost anything. It records
/// each close
/// node-wide (a histogram of close latency and a counter) and per shard (count, total and max since the last reset), so a
/// relocation can report how much of its flush went into closes.
public final class LocalFileCloseTracker {

    public static final String CLOSE_TIME_METRIC_IN_SECONDS = "es.stateless.index.local_file.close.time";
    public static final String CLOSE_TOTAL_METRIC = "es.stateless.index.local_file.close.total";

    public static final LocalFileCloseTracker NOOP = new LocalFileCloseTracker(MeterRegistry.NOOP);

    private final DoubleHistogram closeTime;
    private final LongCounter closeCount;

    public LocalFileCloseTracker(MeterRegistry meterRegistry) {
        this.closeTime = meterRegistry.registerDoubleHistogram(
            CLOSE_TIME_METRIC_IN_SECONDS,
            "Time to close a local (not yet uploaded) index input on the indexing tier",
            "seconds"
        );
        this.closeCount = meterRegistry.registerLongCounter(
            CLOSE_TOTAL_METRIC,
            "Number of local (not yet uploaded) index inputs closed on the indexing tier",
            "count"
        );
    }

    public ShardStats newShardStats() {
        return new ShardStats(this);
    }

    /// Per-shard close statistics. `maxNanos` is the longest close since the last [#startWindow], so a caller measuring a window
    /// starts it there and reads [#snapshot] at its end. A window may name a thread: the closes that thread does are counted
    /// separately, so a flush can tell its own closes from those of merges and uploads on the same shard.
    public static final class ShardStats {
        private final LocalFileCloseTracker tracker;
        private final LongAdder count = new LongAdder();
        private final LongAdder totalNanos = new LongAdder();
        private final LongAccumulator maxNanos = new LongAccumulator(Math::max, 0L);
        @Nullable
        private volatile Thread windowThread;
        private final LongAdder onThreadCount = new LongAdder();
        private final LongAdder onThreadNanos = new LongAdder();

        private ShardStats(LocalFileCloseTracker tracker) {
            this.tracker = tracker;
        }

        void record(long nanos) {
            count.increment();
            totalNanos.add(nanos);
            maxNanos.accumulate(nanos);
            if (Thread.currentThread() == windowThread) {
                onThreadCount.increment();
                onThreadNanos.add(nanos);
            }
            tracker.closeTime.record(nanos / 1_000_000_000.0);
            tracker.closeCount.increment();
        }

        public Snapshot snapshot() {
            return new Snapshot(count.sum(), totalNanos.sum(), maxNanos.get(), onThreadCount.sum(), onThreadNanos.sum());
        }

        /// Starts a window: resets the max and, if `thread` is not null, counts that thread's closes separately from now on.
        /// Returns the snapshot to pass to [Snapshot#since] at the end of the window.
        public Snapshot startWindow(@Nullable Thread thread) {
            windowThread = thread;
            final var snapshot = snapshot();
            maxNanos.reset();
            return snapshot;
        }

        public void endWindow() {
            windowThread = null;
        }
    }

    /// Cumulative counters at one point in time; [#since] turns two of them into the closes of a window.
    public record Snapshot(long count, long totalNanos, long maxNanos, long onThreadCount, long onThreadNanos) {

        public static final Snapshot EMPTY = new Snapshot(0L, 0L, 0L, 0L, 0L);

        /// The closes between `start` (taken with [ShardStats#startWindow]) and this snapshot. The max is this snapshot's,
        /// which is the max since that reset.
        public Snapshot since(Snapshot start) {
            return new Snapshot(
                count - start.count,
                totalNanos - start.totalNanos,
                maxNanos,
                onThreadCount - start.onThreadCount,
                onThreadNanos - start.onThreadNanos
            );
        }

        public long totalMillis() {
            return totalNanos / 1_000_000L;
        }

        public long maxMillis() {
            return maxNanos / 1_000_000L;
        }

        public long onThreadMillis() {
            return onThreadNanos / 1_000_000L;
        }
    }
}
