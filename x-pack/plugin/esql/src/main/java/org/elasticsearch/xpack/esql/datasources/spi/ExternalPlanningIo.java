/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Releasable;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Query-scoped tally of coordinator planning I/O against external storage and streamed-refill scan
 * accounting: received bytes and request count from schema resolution, split-discovery probes,
 * metadata GETs that never hit {@code newStream}, and refill-time planning I/O during execution,
 * plus post-prune pre-coalesce scan counts accumulated across appended refill pages. Not attached
 * to node {@link ExternalSourceMetrics} (NOOP sink). Distinct from execution-time
 * {@code bytes_scanned}.
 * <p>
 * Shared across fan-out threads via {@link #activate(ExternalPlanningIo)}; thread-safe
 * {@link AtomicLong} and {@link LongAdder} counters are the only mutable state.
 */
public final class ExternalPlanningIo {

    private static final ThreadLocal<ExternalPlanningIo> CURRENT = new ThreadLocal<>();

    private final AtomicLong bytesRead = new AtomicLong();
    private final LongAdder requestCount = new LongAdder();
    private final AtomicLong refillFilesScanned = new AtomicLong();
    private final AtomicLong refillSplitsScanned = new AtomicLong();
    private final AtomicLong refillBytesPlanned = new AtomicLong();
    private final AtomicLong refillPages = new AtomicLong();
    private final AtomicLong refillEmptyWaits = new AtomicLong();
    private final DiskCacheStatsCounters diskCacheStats = DiskCacheStatsCounters.root();

    /**
     * Post-prune, pre-coalesce external scan totals accumulated across appended refill pages.
     * Exact on full scans (where queue claims establish happens-before with the completion fold);
     * under early stop ({@code LIMIT}, async STOP), counts only pages appended before the
     * fold and {@link #snapshotAndResetRefillScanStats()} may observe a torn snapshot across the
     * three counters if a late refill races with the fold.
     */
    public record RefillScanStats(int filesScanned, int splitsScanned, long bytesPlanned) {}

    /**
     * Continuation refill page and empty-queue wait counts accumulated on coordinator
     * {@code ExternalSliceQueue} instances beyond Page 1.
     */
    public record RefillPagingStats(int refillPages, int emptyWaits) {}

    public static ExternalPlanningIo current() {
        return CURRENT.get();
    }

    /**
     * Installs {@code io} as the current planning tally. Restores the previous holder on close
     * (or clears when this call installed the first one).
     */
    public static Releasable activate(ExternalPlanningIo io) {
        if (io == null) {
            return () -> {};
        }
        ExternalPlanningIo prev = CURRENT.get();
        CURRENT.set(io);
        return () -> {
            if (prev == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(prev);
            }
        };
    }

    /** Folds a finished planning object's snapshot into the current holder, if any. */
    public static void fold(StorageObject object) {
        ExternalPlanningIo io = CURRENT.get();
        if (io == null || object == null) {
            return;
        }
        io.add(object.metrics());
    }

    /**
     * Counts a metadata GET that never went through {@code newStream} (S3 first-byte range GET / HEAD).
     * Planning holder only — does not touch execution APM {@code storage.requests.total}.
     */
    public static void addMetadataGet(long bytes) {
        ExternalPlanningIo io = CURRENT.get();
        if (io == null) {
            return;
        }
        io.requestCount.increment();
        saturatingAdd(io.bytesRead, bytes);
    }

    public void add(StorageObjectMetrics metrics) {
        if (metrics == null || metrics.isZero()) {
            return;
        }
        saturatingAdd(bytesRead, metrics.bytesRead());
        requestCount.add(metrics.requestCount());
    }

    /** Adds raw byte and request totals from a finished sub-tally. */
    public void add(long bytes, long requests) {
        if (bytes > 0L) {
            saturatingAdd(bytesRead, bytes);
        }
        if (requests > 0L) {
            requestCount.add(requests);
        }
    }

    /** Received stream bytes while this holder is current. */
    public static void addStreamBytes(long bytes) {
        ExternalPlanningIo io = CURRENT.get();
        if (io != null) {
            io.recordStreamBytes(bytes);
        }
    }

    /** One completed storage request (including {@code addRequest(nanos, 0)} sync opens). */
    public static void addRequest(long bytes) {
        ExternalPlanningIo io = CURRENT.get();
        if (io != null) {
            io.recordRequest(bytes);
        }
    }

    void recordStreamBytes(long bytes) {
        saturatingAdd(bytesRead, bytes);
    }

    void recordRequest(long bytes) {
        requestCount.increment();
        saturatingAdd(bytesRead, bytes);
    }

    /**
     * Takes the current totals and zeros the adders so a later snapshot (schema vs split-discovery)
     * does not double-count.
     */
    public long[] snapshotAndReset() {
        return new long[] { bytesRead.getAndSet(0L), requestCount.sumThenReset() };
    }

    /**
     * Internal — called only by {@code ExternalSliceQueue} when appending a refill page. Records
     * post-prune, pre-coalesce scan counts for that page.
     */
    public void addRefillScanStats(long files, long splits, long bytesPlanned) {
        saturatingAdd(refillFilesScanned, files);
        saturatingAdd(refillSplitsScanned, splits);
        saturatingAdd(refillBytesPlanned, bytesPlanned);
    }

    /**
     * Internal — called only by {@code ExternalSliceQueue} when appending a continuation refill
     * page beyond Page 1.
     */
    public void incRefillPages() {
        refillPages.incrementAndGet();
    }

    /**
     * Internal — called only by {@code ExternalSliceQueue} when a split claim waits on an empty
     * continuation queue during refill.
     */
    public void incRefillEmptyWaits() {
        refillEmptyWaits.incrementAndGet();
    }

    /**
     * Internal — called only by {@code EsqlQueryProfile} at query completion. Takes the
     * accumulated refill page and empty-wait totals and zeros the counters so repeat folds are
     * idempotent. Saturates {@code int} counters at {@link Integer#MAX_VALUE}.
     */
    public RefillPagingStats snapshotAndResetRefillPagingStats() {
        return new RefillPagingStats(saturatingInt(refillPages.getAndSet(0L)), saturatingInt(refillEmptyWaits.getAndSet(0L)));
    }

    /**
     * Internal — called only by {@code EsqlQueryProfile} at query completion. Takes the
     * accumulated refill scan totals and zeros the counters so repeat folds are idempotent.
     * Saturates {@code int} counters at {@link Integer#MAX_VALUE} and {@code long} byte totals
     * at {@link Long#MAX_VALUE} so telemetry overflow never fails or wraps a successful query.
     */
    public RefillScanStats snapshotAndResetRefillScanStats() {
        return new RefillScanStats(
            saturatingInt(refillFilesScanned.getAndSet(0L)),
            saturatingInt(refillSplitsScanned.getAndSet(0L)),
            refillBytesPlanned.getAndSet(0L)
        );
    }

    private static void saturatingAdd(AtomicLong target, long delta) {
        if (delta <= 0) {
            return;
        }
        target.getAndUpdate(current -> current > Long.MAX_VALUE - delta ? Long.MAX_VALUE : current + delta);
    }

    private static int saturatingInt(long value) {
        if (value <= 0) {
            return 0;
        }
        return value >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) value;
    }

    /**
     * Returns the per-query disk-cache counter collector for this planning tally.
     */
    public DiskCacheStatsCounters diskCacheStats() {
        return diskCacheStats;
    }

    /**
     * Takes the current per-query disk-cache snapshot and zeros the adders so a later fold does
     * not double-count.
     */
    public DiskCacheStats snapshotAndResetDiskCacheStats() {
        return diskCacheStats.snapshotAndReset();
    }

    public long bytesRead() {
        return bytesRead.get();
    }

    public long requestCount() {
        return requestCount.sum();
    }
}
