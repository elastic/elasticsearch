/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;

import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe per-query/per-object disk-cache counter collector backed by {@link LongAdder}s so
 * hot read/write paths perform plain increments with no per-operation allocation.
 *
 * <p>A storage object's collector may be attached to a query/operator-owned sink via
 * {@link #attachSink(DiskCacheStatsCounters)} so async background writer callbacks (writes,
 * drops, evictions) arriving after object turnover still attribute directly to the query without
 * waiting for disk writes to finish.
 *
 * <p>The attached fast path is lock-free and allocation-free (single volatile read and forward).
 * On attachable collectors, unattached increments synchronize only on this collector to serialize
 * against {@link #attachSink(DiskCacheStatsCounters)} and prevent stranding a local increment
 * after drain. Root sinks created via {@link #root()} cannot be attached to another sink and stay
 * completely lock-free.
 */
public final class DiskCacheStatsCounters {

    private final boolean attachable;

    @Nullable
    private volatile DiskCacheStatsCounters sink;

    private final LongAdder dataHits = new LongAdder();
    private final LongAdder dataBytesFromCache = new LongAdder();
    private final LongAdder dataMisses = new LongAdder();
    private final LongAdder dataBytesFromSource = new LongAdder();
    private final LongAdder dataBypassOversized = new LongAdder();
    private final LongAdder dataBypassOversizedBytes = new LongAdder();
    private final LongAdder dataBypassSync = new LongAdder();
    private final LongAdder dataBypassStream = new LongAdder();
    private final LongAdder dataBypassOther = new LongAdder();
    private final LongAdder dataNotAdmitted = new LongAdder();
    private final LongAdder dataDropped = new LongAdder();
    private final LongAdder dataWrites = new LongAdder();
    private final LongAdder dataBytesWritten = new LongAdder();
    private final LongAdder dataEvictions = new LongAdder();

    private final LongAdder metadataHits = new LongAdder();
    private final LongAdder metadataBytesFromCache = new LongAdder();
    private final LongAdder metadataMisses = new LongAdder();
    private final LongAdder metadataBytesFromSource = new LongAdder();
    private final LongAdder metadataDropped = new LongAdder();
    private final LongAdder metadataWrites = new LongAdder();
    private final LongAdder metadataBytesWritten = new LongAdder();
    private final LongAdder metadataEvictions = new LongAdder();

    /** Creates an attachable collector safe for concurrent handoff via {@link #attachSink}. */
    public DiskCacheStatsCounters() {
        this(true);
    }

    private DiskCacheStatsCounters(boolean attachable) {
        this.attachable = attachable;
    }

    /**
     * Creates a terminal (non-attachable) sink whose {@link LongAdder} increments remain
     * lock-free under high concurrency. Calling {@link #attachSink} on it throws
     * {@link IllegalStateException}.
     */
    public static DiskCacheStatsCounters root() {
        return new DiskCacheStatsCounters(false);
    }

    /**
     * Redirects this collector (and any already-captured references, such as in-flight cache
     * write tasks) into {@code target}, draining any previously recorded local counts once without
     * stranding concurrent unattached increments. {@code target.add} runs outside this collector's
     * monitor to avoid lock-ordering cycles.
     */
    public void attachSink(@Nullable DiskCacheStatsCounters target) {
        if (target == null || target == this) {
            return;
        }
        if (attachable == false) {
            throw new IllegalStateException("cannot attach sink to a root DiskCacheStatsCounters");
        }
        if (this.sink == target) {
            return;
        }
        DiskCacheStats drained;
        synchronized (this) {
            if (this.sink == target) {
                return;
            }
            this.sink = target;
            drained = snapshotAndReset();
        }
        target.add(drained);
    }

    public void recordDataHit(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataHit(bytes);
            return;
        }
        if (attachable == false) {
            dataHits.increment();
            if (bytes > 0) {
                dataBytesFromCache.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataHits.increment();
                if (bytes > 0) {
                    dataBytesFromCache.add(bytes);
                }
                return;
            }
        }
        target.recordDataHit(bytes);
    }

    public void recordDataMiss() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataMiss();
            return;
        }
        if (attachable == false) {
            dataMisses.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataMisses.increment();
                return;
            }
        }
        target.recordDataMiss();
    }

    public void recordDataBytesFromSource(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataBytesFromSource(bytes);
            return;
        }
        if (attachable == false) {
            if (bytes > 0) {
                dataBytesFromSource.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                if (bytes > 0) {
                    dataBytesFromSource.add(bytes);
                }
                return;
            }
        }
        target.recordDataBytesFromSource(bytes);
    }

    public void recordDataBypassOversized(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataBypassOversized(bytes);
            return;
        }
        if (attachable == false) {
            dataBypassOversized.increment();
            if (bytes > 0) {
                dataBypassOversizedBytes.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataBypassOversized.increment();
                if (bytes > 0) {
                    dataBypassOversizedBytes.add(bytes);
                }
                return;
            }
        }
        target.recordDataBypassOversized(bytes);
    }

    public void recordDataBypassSync() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataBypassSync();
            return;
        }
        if (attachable == false) {
            dataBypassSync.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataBypassSync.increment();
                return;
            }
        }
        target.recordDataBypassSync();
    }

    public void recordDataBypassStream() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataBypassStream();
            return;
        }
        if (attachable == false) {
            dataBypassStream.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataBypassStream.increment();
                return;
            }
        }
        target.recordDataBypassStream();
    }

    public void recordDataBypassOther() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataBypassOther();
            return;
        }
        if (attachable == false) {
            dataBypassOther.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataBypassOther.increment();
                return;
            }
        }
        target.recordDataBypassOther();
    }

    public void recordDataNotAdmitted() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataNotAdmitted();
            return;
        }
        if (attachable == false) {
            dataNotAdmitted.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataNotAdmitted.increment();
                return;
            }
        }
        target.recordDataNotAdmitted();
    }

    public void recordDataDropped() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataDropped();
            return;
        }
        if (attachable == false) {
            dataDropped.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataDropped.increment();
                return;
            }
        }
        target.recordDataDropped();
    }

    public void recordDataWrite(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataWrite(bytes);
            return;
        }
        if (attachable == false) {
            dataWrites.increment();
            if (bytes > 0) {
                dataBytesWritten.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataWrites.increment();
                if (bytes > 0) {
                    dataBytesWritten.add(bytes);
                }
                return;
            }
        }
        target.recordDataWrite(bytes);
    }

    public void recordDataEviction() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordDataEviction();
            return;
        }
        if (attachable == false) {
            dataEvictions.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                dataEvictions.increment();
                return;
            }
        }
        target.recordDataEviction();
    }

    public void recordMetadataHit(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordMetadataHit(bytes);
            return;
        }
        if (attachable == false) {
            metadataHits.increment();
            if (bytes > 0) {
                metadataBytesFromCache.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                metadataHits.increment();
                if (bytes > 0) {
                    metadataBytesFromCache.add(bytes);
                }
                return;
            }
        }
        target.recordMetadataHit(bytes);
    }

    public void recordMetadataMiss() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordMetadataMiss();
            return;
        }
        if (attachable == false) {
            metadataMisses.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                metadataMisses.increment();
                return;
            }
        }
        target.recordMetadataMiss();
    }

    public void recordMetadataBytesFromSource(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordMetadataBytesFromSource(bytes);
            return;
        }
        if (attachable == false) {
            if (bytes > 0) {
                metadataBytesFromSource.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                if (bytes > 0) {
                    metadataBytesFromSource.add(bytes);
                }
                return;
            }
        }
        target.recordMetadataBytesFromSource(bytes);
    }

    public void recordMetadataDropped() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordMetadataDropped();
            return;
        }
        if (attachable == false) {
            metadataDropped.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                metadataDropped.increment();
                return;
            }
        }
        target.recordMetadataDropped();
    }

    public void recordMetadataWrite(long bytes) {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordMetadataWrite(bytes);
            return;
        }
        if (attachable == false) {
            metadataWrites.increment();
            if (bytes > 0) {
                metadataBytesWritten.add(bytes);
            }
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                metadataWrites.increment();
                if (bytes > 0) {
                    metadataBytesWritten.add(bytes);
                }
                return;
            }
        }
        target.recordMetadataWrite(bytes);
    }

    public void recordMetadataEviction() {
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.recordMetadataEviction();
            return;
        }
        if (attachable == false) {
            metadataEvictions.increment();
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                metadataEvictions.increment();
                return;
            }
        }
        target.recordMetadataEviction();
    }

    public void add(DiskCacheStats stats) {
        if (stats == null || stats.isZero()) {
            return;
        }
        DiskCacheStatsCounters target = this.sink;
        if (target != null) {
            target.add(stats);
            return;
        }
        if (attachable == false) {
            addLocal(stats);
            return;
        }
        synchronized (this) {
            target = this.sink;
            if (target == null) {
                addLocal(stats);
                return;
            }
        }
        target.add(stats);
    }

    private void addLocal(DiskCacheStats stats) {
        addIfPositive(dataHits, stats.dataHits());
        addIfPositive(dataBytesFromCache, stats.dataBytesFromCache());
        addIfPositive(dataMisses, stats.dataMisses());
        addIfPositive(dataBytesFromSource, stats.dataBytesFromSource());
        addIfPositive(dataBypassOversized, stats.dataBypassOversized());
        addIfPositive(dataBypassOversizedBytes, stats.dataBypassOversizedBytes());
        addIfPositive(dataBypassSync, stats.dataBypassSync());
        addIfPositive(dataBypassStream, stats.dataBypassStream());
        addIfPositive(dataBypassOther, stats.dataBypassOther());
        addIfPositive(dataNotAdmitted, stats.dataNotAdmitted());
        addIfPositive(dataDropped, stats.dataDropped());
        addIfPositive(dataWrites, stats.dataWrites());
        addIfPositive(dataBytesWritten, stats.dataBytesWritten());
        addIfPositive(dataEvictions, stats.dataEvictions());
        addIfPositive(metadataHits, stats.metadataHits());
        addIfPositive(metadataBytesFromCache, stats.metadataBytesFromCache());
        addIfPositive(metadataMisses, stats.metadataMisses());
        addIfPositive(metadataBytesFromSource, stats.metadataBytesFromSource());
        addIfPositive(metadataDropped, stats.metadataDropped());
        addIfPositive(metadataWrites, stats.metadataWrites());
        addIfPositive(metadataBytesWritten, stats.metadataBytesWritten());
        addIfPositive(metadataEvictions, stats.metadataEvictions());
    }

    public DiskCacheStats snapshot() {
        long dHits = dataHits.sum();
        long dBytesFromCache = dataBytesFromCache.sum();
        long dMisses = dataMisses.sum();
        long dBytesFromSource = dataBytesFromSource.sum();
        long dBypassOversized = dataBypassOversized.sum();
        long dBypassOversizedBytes = dataBypassOversizedBytes.sum();
        long dBypassSync = dataBypassSync.sum();
        long dBypassStream = dataBypassStream.sum();
        long dBypassOther = dataBypassOther.sum();
        long dNotAdmitted = dataNotAdmitted.sum();
        long dDropped = dataDropped.sum();
        long dWrites = dataWrites.sum();
        long dBytesWritten = dataBytesWritten.sum();
        long dEvictions = dataEvictions.sum();
        long mHits = metadataHits.sum();
        long mBytesFromCache = metadataBytesFromCache.sum();
        long mMisses = metadataMisses.sum();
        long mBytesFromSource = metadataBytesFromSource.sum();
        long mDropped = metadataDropped.sum();
        long mWrites = metadataWrites.sum();
        long mBytesWritten = metadataBytesWritten.sum();
        long mEvictions = metadataEvictions.sum();
        if (dHits == 0
            && dBytesFromCache == 0
            && dMisses == 0
            && dBytesFromSource == 0
            && dBypassOversized == 0
            && dBypassOversizedBytes == 0
            && dBypassSync == 0
            && dBypassStream == 0
            && dBypassOther == 0
            && dNotAdmitted == 0
            && dDropped == 0
            && dWrites == 0
            && dBytesWritten == 0
            && dEvictions == 0
            && mHits == 0
            && mBytesFromCache == 0
            && mMisses == 0
            && mBytesFromSource == 0
            && mDropped == 0
            && mWrites == 0
            && mBytesWritten == 0
            && mEvictions == 0) {
            return DiskCacheStats.ZERO;
        }
        return new DiskCacheStats(
            dHits,
            dBytesFromCache,
            dMisses,
            dBytesFromSource,
            dBypassOversized,
            dBypassOversizedBytes,
            dBypassSync,
            dBypassStream,
            dBypassOther,
            dNotAdmitted,
            dDropped,
            dWrites,
            dBytesWritten,
            dEvictions,
            mHits,
            mBytesFromCache,
            mMisses,
            mBytesFromSource,
            mDropped,
            mWrites,
            mBytesWritten,
            mEvictions
        );
    }

    public DiskCacheStats snapshotAndReset() {
        long dHits = dataHits.sumThenReset();
        long dBytesFromCache = dataBytesFromCache.sumThenReset();
        long dMisses = dataMisses.sumThenReset();
        long dBytesFromSource = dataBytesFromSource.sumThenReset();
        long dBypassOversized = dataBypassOversized.sumThenReset();
        long dBypassOversizedBytes = dataBypassOversizedBytes.sumThenReset();
        long dBypassSync = dataBypassSync.sumThenReset();
        long dBypassStream = dataBypassStream.sumThenReset();
        long dBypassOther = dataBypassOther.sumThenReset();
        long dNotAdmitted = dataNotAdmitted.sumThenReset();
        long dDropped = dataDropped.sumThenReset();
        long dWrites = dataWrites.sumThenReset();
        long dBytesWritten = dataBytesWritten.sumThenReset();
        long dEvictions = dataEvictions.sumThenReset();
        long mHits = metadataHits.sumThenReset();
        long mBytesFromCache = metadataBytesFromCache.sumThenReset();
        long mMisses = metadataMisses.sumThenReset();
        long mBytesFromSource = metadataBytesFromSource.sumThenReset();
        long mDropped = metadataDropped.sumThenReset();
        long mWrites = metadataWrites.sumThenReset();
        long mBytesWritten = metadataBytesWritten.sumThenReset();
        long mEvictions = metadataEvictions.sumThenReset();
        if (dHits == 0
            && dBytesFromCache == 0
            && dMisses == 0
            && dBytesFromSource == 0
            && dBypassOversized == 0
            && dBypassOversizedBytes == 0
            && dBypassSync == 0
            && dBypassStream == 0
            && dBypassOther == 0
            && dNotAdmitted == 0
            && dDropped == 0
            && dWrites == 0
            && dBytesWritten == 0
            && dEvictions == 0
            && mHits == 0
            && mBytesFromCache == 0
            && mMisses == 0
            && mBytesFromSource == 0
            && mDropped == 0
            && mWrites == 0
            && mBytesWritten == 0
            && mEvictions == 0) {
            return DiskCacheStats.ZERO;
        }
        return new DiskCacheStats(
            dHits,
            dBytesFromCache,
            dMisses,
            dBytesFromSource,
            dBypassOversized,
            dBypassOversizedBytes,
            dBypassSync,
            dBypassStream,
            dBypassOther,
            dNotAdmitted,
            dDropped,
            dWrites,
            dBytesWritten,
            dEvictions,
            mHits,
            mBytesFromCache,
            mMisses,
            mBytesFromSource,
            mDropped,
            mWrites,
            mBytesWritten,
            mEvictions
        );
    }

    private static void addIfPositive(LongAdder adder, long delta) {
        if (delta > 0) {
            adder.add(delta);
        }
    }
}
