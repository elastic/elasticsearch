/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable snapshot of per-query disk-cache counters split into {@code data} and {@code metadata}
 * sections. Serializes to a generic {@code Map<String, Object>} so future counter keys can be
 * added without introducing a new {@code TransportVersion}.
 *
 * <p>Notes:
 * <ul>
 * <li>{@code writes} and {@code bytes_written} count successful index publications, not raw
 *     physical I/O bytes.</li>
 * <li>{@code bypass_oversized_bytes} records the requested read length at the early-return
 *     key-rejection point ({@code length > maxEntryBytes}); actual source bytes returned for
 *     bypassed reads are not recorded.</li>
 * <li>{@code evictions} counts slab evictions, attributed to whichever query's write triggered
 *     them.</li>
 * <li>Metadata reads and writes without an active {@link ExternalPlanningIo} (for example on
 *     data nodes) are unattributed.</li>
 * </ul>
 */
public record DiskCacheStats(
    long dataHits,
    long dataBytesFromCache,
    long dataMisses,
    long dataBytesFromSource,
    long dataBypassOversized,
    long dataBypassOversizedBytes,
    long dataBypassSync,
    long dataBypassStream,
    long dataBypassOther,
    long dataNotAdmitted,
    long dataDropped,
    long dataWrites,
    long dataBytesWritten,
    long dataEvictions,
    long metadataHits,
    long metadataBytesFromCache,
    long metadataMisses,
    long metadataBytesFromSource,
    long metadataDropped,
    long metadataWrites,
    long metadataBytesWritten,
    long metadataEvictions
) {

    public static final String SECTION_DATA = "data";
    public static final String SECTION_METADATA = "metadata";

    public static final String HITS = "hits";
    public static final String BYTES_FROM_CACHE = "bytes_from_cache";
    public static final String MISSES = "misses";
    public static final String BYTES_FROM_SOURCE = "bytes_from_source";
    public static final String BYPASS_OVERSIZED = "bypass_oversized";
    public static final String BYPASS_OVERSIZED_BYTES = "bypass_oversized_bytes";
    public static final String BYPASS_SYNC = "bypass_sync";
    public static final String BYPASS_STREAM = "bypass_stream";
    public static final String BYPASS_OTHER = "bypass_other";
    public static final String NOT_ADMITTED = "not_admitted";
    public static final String DROPPED = "dropped";
    public static final String WRITES = "writes";
    public static final String BYTES_WRITTEN = "bytes_written";
    public static final String EVICTIONS = "evictions";

    public static final DiskCacheStats ZERO = new DiskCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    public boolean isDataZero() {
        return dataHits == 0
            && dataBytesFromCache == 0
            && dataMisses == 0
            && dataBytesFromSource == 0
            && dataBypassOversized == 0
            && dataBypassOversizedBytes == 0
            && dataBypassSync == 0
            && dataBypassStream == 0
            && dataBypassOther == 0
            && dataNotAdmitted == 0
            && dataDropped == 0
            && dataWrites == 0
            && dataBytesWritten == 0
            && dataEvictions == 0;
    }

    public boolean isMetadataZero() {
        return metadataHits == 0
            && metadataBytesFromCache == 0
            && metadataMisses == 0
            && metadataBytesFromSource == 0
            && metadataDropped == 0
            && metadataWrites == 0
            && metadataBytesWritten == 0
            && metadataEvictions == 0;
    }

    public boolean isZero() {
        return isDataZero() && isMetadataZero();
    }

    public DiskCacheStats add(DiskCacheStats other) {
        if (other == null || other.isZero()) {
            return this;
        }
        if (this.isZero()) {
            return other;
        }
        return new DiskCacheStats(
            dataHits + other.dataHits,
            dataBytesFromCache + other.dataBytesFromCache,
            dataMisses + other.dataMisses,
            dataBytesFromSource + other.dataBytesFromSource,
            dataBypassOversized + other.dataBypassOversized,
            dataBypassOversizedBytes + other.dataBypassOversizedBytes,
            dataBypassSync + other.dataBypassSync,
            dataBypassStream + other.dataBypassStream,
            dataBypassOther + other.dataBypassOther,
            dataNotAdmitted + other.dataNotAdmitted,
            dataDropped + other.dataDropped,
            dataWrites + other.dataWrites,
            dataBytesWritten + other.dataBytesWritten,
            dataEvictions + other.dataEvictions,
            metadataHits + other.metadataHits,
            metadataBytesFromCache + other.metadataBytesFromCache,
            metadataMisses + other.metadataMisses,
            metadataBytesFromSource + other.metadataBytesFromSource,
            metadataDropped + other.metadataDropped,
            metadataWrites + other.metadataWrites,
            metadataBytesWritten + other.metadataBytesWritten,
            metadataEvictions + other.metadataEvictions
        );
    }

    /** Returns {@code max(0, this - baseline)} per counter. */
    public DiskCacheStats subtractClamped(DiskCacheStats baseline) {
        if (baseline == null || baseline.isZero()) {
            return this;
        }
        if (this.isZero()) {
            return ZERO;
        }
        long dHits = clampDiff(dataHits, baseline.dataHits);
        long dBytesFromCache = clampDiff(dataBytesFromCache, baseline.dataBytesFromCache);
        long dMisses = clampDiff(dataMisses, baseline.dataMisses);
        long dBytesFromSource = clampDiff(dataBytesFromSource, baseline.dataBytesFromSource);
        long dBypassOversized = clampDiff(dataBypassOversized, baseline.dataBypassOversized);
        long dBypassOversizedBytes = clampDiff(dataBypassOversizedBytes, baseline.dataBypassOversizedBytes);
        long dBypassSync = clampDiff(dataBypassSync, baseline.dataBypassSync);
        long dBypassStream = clampDiff(dataBypassStream, baseline.dataBypassStream);
        long dBypassOther = clampDiff(dataBypassOther, baseline.dataBypassOther);
        long dNotAdmitted = clampDiff(dataNotAdmitted, baseline.dataNotAdmitted);
        long dDropped = clampDiff(dataDropped, baseline.dataDropped);
        long dWrites = clampDiff(dataWrites, baseline.dataWrites);
        long dBytesWritten = clampDiff(dataBytesWritten, baseline.dataBytesWritten);
        long dEvictions = clampDiff(dataEvictions, baseline.dataEvictions);
        long mHits = clampDiff(metadataHits, baseline.metadataHits);
        long mBytesFromCache = clampDiff(metadataBytesFromCache, baseline.metadataBytesFromCache);
        long mMisses = clampDiff(metadataMisses, baseline.metadataMisses);
        long mBytesFromSource = clampDiff(metadataBytesFromSource, baseline.metadataBytesFromSource);
        long mDropped = clampDiff(metadataDropped, baseline.metadataDropped);
        long mWrites = clampDiff(metadataWrites, baseline.metadataWrites);
        long mBytesWritten = clampDiff(metadataBytesWritten, baseline.metadataBytesWritten);
        long mEvictions = clampDiff(metadataEvictions, baseline.metadataEvictions);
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
            return ZERO;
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

    /**
     * Converts non-zero sections to a deterministic generic map suitable for
     * {@code StreamOutput#writeGenericMap} and XContent output. Returns {@code Map.of()} when all
     * counters are zero.
     */
    public Map<String, Object> toMap() {
        if (isZero()) {
            return Map.of();
        }
        Map<String, Object> root = new LinkedHashMap<>();
        if (isDataZero() == false) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put(HITS, dataHits);
            data.put(BYTES_FROM_CACHE, dataBytesFromCache);
            data.put(MISSES, dataMisses);
            data.put(BYTES_FROM_SOURCE, dataBytesFromSource);
            data.put(BYPASS_OVERSIZED, dataBypassOversized);
            data.put(BYPASS_OVERSIZED_BYTES, dataBypassOversizedBytes);
            data.put(BYPASS_SYNC, dataBypassSync);
            data.put(BYPASS_STREAM, dataBypassStream);
            data.put(BYPASS_OTHER, dataBypassOther);
            data.put(NOT_ADMITTED, dataNotAdmitted);
            data.put(DROPPED, dataDropped);
            data.put(WRITES, dataWrites);
            data.put(BYTES_WRITTEN, dataBytesWritten);
            data.put(EVICTIONS, dataEvictions);
            root.put(SECTION_DATA, Collections.unmodifiableMap(data));
        }
        if (isMetadataZero() == false) {
            Map<String, Object> meta = new LinkedHashMap<>();
            meta.put(HITS, metadataHits);
            meta.put(BYTES_FROM_CACHE, metadataBytesFromCache);
            meta.put(MISSES, metadataMisses);
            meta.put(BYTES_FROM_SOURCE, metadataBytesFromSource);
            meta.put(DROPPED, metadataDropped);
            meta.put(WRITES, metadataWrites);
            meta.put(BYTES_WRITTEN, metadataBytesWritten);
            meta.put(EVICTIONS, metadataEvictions);
            root.put(SECTION_METADATA, Collections.unmodifiableMap(meta));
        }
        return Collections.unmodifiableMap(root);
    }

    private static long clampDiff(long current, long baseline) {
        long diff = current - baseline;
        return diff > 0L ? diff : 0L;
    }
}
