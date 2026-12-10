/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;

/**
 * Extension of {@link FormatReader} for columnar formats (Parquet, ORC) that support
 * row-group-level split parallelism.
 * <p>
 * Unlike line-oriented formats that use {@link SegmentableFormatReader} with byte-range
 * views, columnar formats need full-file access (e.g. Parquet's footer is at EOF) but
 * can selectively read row groups within a byte range. This interface separates the
 * range specification from the file access, allowing the reader to open the full file
 * and use format-native range filtering (e.g. {@code ParquetReadOptions.withRange()}).
 * <p>
 * The split discovery flow:
 * <ol>
 *   <li>{@link #discoverSplitRanges} reads file metadata (e.g. Parquet footer) and
 *       returns byte ranges for each independently readable unit (e.g. row group).</li>
 *   <li>The framework creates one split per range, distributed across drivers/nodes.</li>
 *   <li>At read time, {@link #readRange} receives the full-file object and the assigned
 *       byte range, reading only the relevant row groups.</li>
 * </ol>
 */
public interface RangeAwareFormatReader extends FormatReader {

    /**
     * A byte range within a file with optional per-range statistics (e.g. per-row-group
     * Parquet statistics). Statistics use the same {@code _stats.*} key convention as
     * {@code sourceMetadata} for consistency with {@code SourceStatisticsSerializer}.
     * <p>
     * {@code fileColumnTypes} is the ES|QL type the file's own metadata gives each column (physical name, the same
     * map schema inference would produce for this file), or {@code null} when the reader does not report it. The
     * statistics are expressed in those types. Split discovery needs them to interpret a file whose types resolution
     * never captured (a {@code first_file_wins} sibling of the anchor on a cold cache): without them every column of
     * that file has to be treated as untrusted.
     */
    record SplitRange(
        long offset,
        long length,
        Map<String, Object> statistics,
        @Nullable Map<String, DataType> fileColumnTypes,
        // Derived from {@code statistics} when a reader has already parsed the map. The SPI type,
        // not the compact implementation: a caller that needs that class casts. Ignored by
        // equals/hashCode: two equal maps can yield different SplitStats column orders.
        @Nullable SplitStats splitStats
    ) {
        public SplitRange {
            if (statistics == null) {
                statistics = Map.of();
            }
        }

        public SplitRange(long offset, long length, Map<String, Object> statistics, @Nullable Map<String, DataType> fileColumnTypes) {
            this(offset, length, statistics, fileColumnTypes, null);
        }

        public SplitRange(long offset, long length, Map<String, Object> statistics) {
            this(offset, length, statistics, null);
        }

        public SplitRange(long offset, long length) {
            this(offset, length, Map.of());
        }

        /** This range with {@code types} as its {@link #fileColumnTypes}. Keeps {@link #splitStats}. */
        public SplitRange withFileColumnTypes(@Nullable Map<String, DataType> types) {
            return new SplitRange(offset, length, statistics, types, splitStats);
        }

        /** This range with {@code stats} as its {@link #splitStats}. */
        public SplitRange withSplitStats(@Nullable SplitStats stats) {
            return new SplitRange(offset, length, statistics, fileColumnTypes, stats);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj instanceof SplitRange other) {
                return offset == other.offset
                    && length == other.length
                    && statistics.equals(other.statistics)
                    && Objects.equals(fileColumnTypes, other.fileColumnTypes);
            }
            return false;
        }

        @Override
        public int hashCode() {
            return Objects.hash(offset, length, statistics, fileColumnTypes);
        }
    }

    /**
     * Discovers independently readable byte ranges within a file by reading its metadata.
     * Each range typically corresponds to one row group (Parquet) or stripe (ORC).
     * <p>
     * Returns a list of {@link SplitRange} objects. An empty list means the
     * file cannot be split (e.g. single row group) and should be read as a whole.
     *
     * @param object the storage object representing the full file
     * @return list of split ranges with optional per-range statistics
     */
    List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException;

    /**
     * Asynchronously discovers independently readable byte ranges within a file.
     * <p>
     * The default wraps the synchronous {@link #discoverSplitRanges(StorageObject)} on {@code executor}.
     * Formats whose footer/tail read can be issued without holding an executor thread across the network
     * round-trip (e.g. Parquet via {@link StorageObject#readBytesAsync}) should override this so Phase-2
     * fan-out is bounded by in-flight GETs rather than pinned threads. Cache hits should complete with
     * CPU-only work on {@code executor} and must not issue a GET.
     */
    default void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
        executor.execute(() -> {
            try {
                listener.onResponse(discoverSplitRanges(object));
            } catch (Exception e) {
                listener.onFailure(e);
            }
        });
    }

    /**
     * Returns split ranges from an already-parsed footer cache, or {@code null} on a miss.
     * A miss (including formats with no parsed-footer cache) must go through
     * {@link #discoverSplitRangesAsync}. An empty list is a hit that is not range-splittable.
     * <p>
     * Must not I/O. The cache key is {@code (path, length, version)} from the listing, so the caller can
     * peek before acquiring a {@link org.elasticsearch.common.util.concurrent.ThrottledIterator}
     * permit. Phase-2 uses this to keep cache hits off the GET throttle.
     */
    default List<SplitRange> cachedSplitRanges(StorageObject object) {
        return null;
    }

    /**
     * Reads only the row groups / stripes that fall within the given byte range.
     * The storage object must represent the full file (not a range-limited view),
     * because columnar formats need access to file-level metadata (e.g. footer).
     *
     * @param object  the full-file storage object
     * @param context per-split read parameters and optional cross-split file context
     * @return an iterator that yields pages from the matching row groups
     */
    CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) throws IOException;

    /**
     * Returns {@code true} if this reader supports batch multi-file reads via
     * {@link #readAll}. When supported the execution framework calls {@link #readAll}
     * for a batch of files instead of calling {@link #readRange} once per split,
     * allowing the reader to process multiple files concurrently in a single call.
     * <p>
     * Only enabled when there are no per-file virtual partition columns (those require
     * per-split injection that is incompatible with a unified batch iterator).
     * The default implementation returns {@code false}.
     * <p>
     * No reader overrides this today — the sole implementation was the native parquet reader, since then
     * removed — so {@link #readAll} and {@link SplitRef} below are currently unreachable. Both are kept as
     * the entry point for the next reader that can fetch several files concurrently.
     */
    default boolean supportsBatchRead() {
        return false;
    }

    /**
     * Reads all given objects in a single batched call, returning a unified page iterator.
     * Called by the framework instead of {@link #readRange} when {@link #supportsBatchRead()}
     * returns {@code true}.
     * <p>
     * The reader is responsible for applying any pushed filters and projections internally.
     * The returned iterator may interleave pages from different files.
     *
     * @param splits           per-split descriptors; each carries a storage object plus the byte
     *                         range {@code [offset, offset+length)} that identifies which row
     *                         groups within the file belong to this split
     * @param projectedColumns columns to project, or {@code null} for all columns
     * @param batchSize        target page size in rows
     */
    default CloseableIterator<Page> readAll(List<SplitRef> splits, List<String> projectedColumns, int batchSize) throws IOException {
        throw new UnsupportedOperationException("readAll not supported by " + getClass().getSimpleName());
    }

    /**
     * Row count of the single row group whose bytes lie in {@code [rangeStart, rangeEnd)}, read from a footer
     * this reader has already parsed. {@code -1} when the range is not exactly one group, the file cannot be
     * sliced by row, or the footer is not cached. Must not read storage: a miss means the caller leaves the
     * split whole.
     */
    default long cachedSingleRowGroupRows(StorageObject object, long rangeStart, long rangeEnd) {
        return -1;
    }

    /**
     * Per-split descriptor passed to {@link #readAll}. Carries the storage object together
     * with the byte range {@code [offset, offset+length)} that identifies the row groups
     * belonging to this split within the file.
     */
    record SplitRef(StorageObject object, long offset, long length) {}
}
