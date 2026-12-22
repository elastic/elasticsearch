/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;

/**
 * Fetches column chunk data for a Parquet row group in parallel via {@link CoalescedRangeReader}.
 *
 * <p>Column chunks within a row group are typically stored sequentially but may be spread across
 * a wide byte range. For remote storage (S3, HTTP), issuing a single large GET is wasteful when
 * only a subset of columns is projected. Instead, this class computes the byte ranges for the
 * needed column chunks, merges nearby ranges (via {@link CoalescedRangeReader#mergeRanges}),
 * and fetches them using synchronous or asynchronous coalesced reads. The holes of a merged
 * range never exceed its useful bytes, so a read buffers at most twice what it needs.
 *
 * <p>The prefetched data is stored in a position-indexed map that
 * {@link ParquetStorageObjectAdapter} can consult before issuing its own I/O.
 *
 * <p><b>Threading model:</b> {@link #fetchSync} runs on the {@code esql_worker} thread.
 * {@link #prefetchAsync} dispatches native async storage I/O to the provider; for local/default
 * storage, the default {@link StorageObject#readBytesAsync} runs inline via {@code Runnable::run}.
 */
final class ColumnChunkPrefetcher {

    private static final Logger logger = LogManager.getLogger(ColumnChunkPrefetcher.class);

    /** Data-column merges bound their holes like pre-warm, see {@link CoalescedRangeReader#mergeRanges(List, long, boolean)}. */
    private static final boolean BOUND_WASTE = true;

    private ColumnChunkPrefetcher() {}

    /**
     * Result of a prefetch: the chunks indexed by file position, plus a {@link Releasable} that
     * owns the underlying buffers. The caller must close {@link #release()} once the
     * chunks are no longer needed (typically at row-group rollover).
     */
    record PrefetchedChunks(NavigableMap<Long, PrefetchedChunk> chunks, Releasable release) {}

    /**
     * Synchronously fetches all selected column chunks.
     *
     * @param storageObject the storage backend
     * @param block metadata for the row group to prefetch
     * @param projectedColumns column paths to include (null = all columns)
     * @param breaker circuit breaker charged for each merged-range buffer
     * @return the chunk index plus a {@link Releasable}
     */
    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker
    ) {
        return fetchSync(storageObject, block, projectedColumns, breaker, null);
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark
    ) {
        return fetchSync(storageObject, block, projectedColumns, breaker, ioWatermark, null);
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes
    ) {
        return fetchSync(storageObject, block, projectedColumns, breaker, ioWatermark, footerBytes, ParquetIoWatermark.ByteGate.UNGATED);
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        return fetchSync(storageObject, block, projectedColumns, breaker, ioWatermark, footerBytes, byteGate, null);
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        return fetchSyncMatching(
            storageObject,
            block,
            columnMatcher(projectedColumns),
            breaker,
            ioWatermark,
            footerBytes,
            byteGate,
            admitHold
        );
    }

    static PrefetchedChunks fetchSyncForPaths(
        StorageObject storageObject,
        BlockMetaData block,
        Set<ColumnPath> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        return fetchSyncMatching(
            storageObject,
            block,
            exactColumnMatcher(projectedColumns),
            breaker,
            ioWatermark,
            footerBytes,
            byteGate,
            admitHold
        );
    }

    private static PrefetchedChunks fetchSyncMatching(
        StorageObject storageObject,
        BlockMetaData block,
        Predicate<ColumnPath> includes,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        try {
            List<CoalescedRangeReader.ByteRange> ranges = computeColumnChunkRangesMatching(block, includes);
            if (ranges.isEmpty()) {
                return new PrefetchedChunks(new TreeMap<>(), () -> {});
            }
            logger.debug(
                "Synchronously fetching [{}] column chunk ranges for row group at [{}] ({} bytes)",
                ranges.size(),
                block.getStartingPos(),
                block.getTotalByteSize()
            );
            validateSyncRanges(block, includes, ranges);
            return buildPrefetched(
                CoalescedRangeReader.readCoalescedSync(
                    storageObject,
                    ranges,
                    CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
                    breaker,
                    ioWatermark,
                    footerBytes,
                    byteGate,
                    admitHold,
                    BOUND_WASTE
                )
            );
        } catch (Exception e) {
            throw ParquetReadFailures.wrap(e, "Failed to fetch column chunks for row group at [" + block.getStartingPos() + "]");
        }
    }

    /**
     * Asynchronous variant that dispatches the coalesced read and returns immediately.
     * The future completes on whatever thread the storage I/O completes on.
     */
    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker
    ) {
        return prefetchAsync(storageObject, block, projectedColumns, breaker, null);
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark
    ) {
        return prefetchAsync(storageObject, block, projectedColumns, breaker, ioWatermark, null, null);
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold
    ) {
        return prefetchAsync(storageObject, block, projectedColumns, breaker, ioWatermark, admitHold, null);
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes
    ) {
        return prefetchAsync(
            storageObject,
            block,
            projectedColumns,
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            admitHold != null ? ParquetIoWatermark.ByteGate.GROUP_HOLD : ParquetIoWatermark.ByteGate.UNGATED
        );
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        return prefetchAsyncMatching(
            storageObject,
            block,
            columnMatcher(projectedColumns),
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            byteGate
        );
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsyncForPaths(
        StorageObject storageObject,
        BlockMetaData block,
        Set<ColumnPath> projectedColumns,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        return prefetchAsyncMatching(
            storageObject,
            block,
            exactColumnMatcher(projectedColumns),
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            byteGate
        );
    }

    private static CompletableFuture<PrefetchedChunks> prefetchAsyncMatching(
        StorageObject storageObject,
        BlockMetaData block,
        Predicate<ColumnPath> includes,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        List<CoalescedRangeReader.ByteRange> ranges = computeColumnChunkRangesMatching(block, includes);
        if (ranges.isEmpty()) {
            return CompletableFuture.completedFuture(new PrefetchedChunks(new TreeMap<>(), () -> {}));
        }

        logger.debug(
            "Async prefetching [{}] column chunk ranges for row group at [{}] ({} bytes)",
            ranges.size(),
            block.getStartingPos(),
            block.getTotalByteSize()
        );

        return prefetchCoalesced(storageObject, ranges, breaker, ioWatermark, admitHold, footerBytes, byteGate);
    }

    /**
     * Computes the heap that a prefetch would actually occupy for the given row group and
     * projection. This accounts for coalescing gaps between column chunks (up to
     * {@link CoalescedRangeReader#DEFAULT_MAX_COALESCE_GAP} bytes per gap, and no more than the
     * useful bytes per merged range) so the estimate matches
     * what {@link CoalescedRangeReader#readCoalesced} will allocate. See
     * {@link #computePrefetchBytes(List)} for the unit.
     */
    static long computePrefetchBytes(BlockMetaData block, Set<String> projectedColumns) {
        return computePrefetchBytes(computeColumnChunkRanges(block, projectedColumns));
    }

    static long computePrefetchBytesForPaths(BlockMetaData block, Set<ColumnPath> projectedColumns) {
        return computePrefetchBytes(computeColumnChunkRangesForPaths(block, projectedColumns));
    }

    /**
     * Heap that the coalesced buffers of {@code ranges} will occupy, matching
     * {@link CoalescedRangeReader#readCoalesced}: the sum of {@link HeapFootprint#byteArrayBytes} of each merged range,
     * not of their payload lengths. Look-ahead admission reserves this figure, and the buffers it admits are charged
     * and accounted by the same footprint, so a 6 MiB range admits the 8 MiB it occupies at 4 MiB G1 regions instead
     * of overshooting the cap by the rounding.
     */
    static long computePrefetchBytes(List<CoalescedRangeReader.ByteRange> ranges) {
        if (ranges.isEmpty()) {
            return 0;
        }
        List<CoalescedRangeReader.MergedRange> merged = CoalescedRangeReader.mergeRanges(
            ranges,
            CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
            BOUND_WASTE
        );
        long totalBytes = 0;
        for (CoalescedRangeReader.MergedRange mr : merged) {
            if (mr.length() > 0) {
                totalBytes += HeapFootprint.byteArrayBytes(mr.length());
            }
        }
        return totalBytes;
    }

    /** Total coalesced GET bytes that {@link CoalescedRangeReader} will request for {@code ranges}. */
    static long computeMergedRangeBytes(List<CoalescedRangeReader.ByteRange> ranges) {
        if (ranges.isEmpty()) {
            return 0L;
        }
        long totalBytes = 0L;
        for (CoalescedRangeReader.MergedRange mr : CoalescedRangeReader.mergeRanges(
            ranges,
            CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
            BOUND_WASTE
        )) {
            totalBytes += mr.length();
        }
        return totalBytes;
    }

    private static Predicate<ColumnPath> columnMatcher(@Nullable Set<String> projectedColumns) {
        return projectedColumns == null ? path -> true : path -> projectedColumns.contains(path.toDotString());
    }

    private static Predicate<ColumnPath> exactColumnMatcher(@Nullable Set<ColumnPath> projectedColumns) {
        return projectedColumns == null ? path -> true : projectedColumns::contains;
    }

    /**
     * Computes the byte ranges for column chunks in a row group. Each column chunk has a
     * starting position and total size in the file metadata.
     */
    static List<CoalescedRangeReader.ByteRange> computeColumnChunkRanges(BlockMetaData block, Set<String> projectedColumns) {
        return computeColumnChunkRangesMatching(block, columnMatcher(projectedColumns));
    }

    static List<CoalescedRangeReader.ByteRange> computeColumnChunkRangesForPaths(BlockMetaData block, Set<ColumnPath> projectedColumns) {
        return computeColumnChunkRangesMatching(block, exactColumnMatcher(projectedColumns));
    }

    private static List<CoalescedRangeReader.ByteRange> computeColumnChunkRangesMatching(
        BlockMetaData block,
        Predicate<ColumnPath> includes
    ) {
        List<CoalescedRangeReader.ByteRange> ranges = new ArrayList<>();
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (includes.test(col.getPath()) == false) {
                continue;
            }
            long startPos = col.getStartingPos();
            long totalSize = col.getTotalSize();
            if (totalSize > 0) {
                ranges.add(new CoalescedRangeReader.ByteRange(startPos, totalSize));
            }
        }
        return ranges;
    }

    /**
     * Computes byte ranges for only the surviving data pages within each column chunk.
     * Pages whose row span does not overlap with {@code rowRanges} are excluded, reducing
     * the number of bytes fetched from remote storage.
     *
     * <p>Dictionary pages are included via {@link #dictionaryPageRange} when encodings
     * advertise one and the OffsetIndex leaves a positive gap before the first data page.
     * Nothing is merged here: a hole would pass for useful bytes when the read bounds its waste, and
     * a run of adjacent pages could no longer be split across reads at the merged-range cap.
     *
     * @param block metadata for the row group
     * @param rowRanges selected row ranges (null = fall back to whole chunks)
     * @param metadata preloaded row group metadata with offset indexes
     * @param rowGroupOrdinal ordinal of the row group in the file
     * @param projectedColumns column paths to include (null = all columns)
     * @param rowGroupRowCount total rows in the row group
     * @return the ranges to read: surviving pages, dictionary pages, whole chunks lacking an OffsetIndex
     */
    static List<CoalescedRangeReader.ByteRange> computeFilteredPageRanges(
        BlockMetaData block,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        Set<String> projectedColumns,
        long rowGroupRowCount
    ) {
        return computeFilteredPageRangesMatching(
            block,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            columnMatcher(projectedColumns),
            rowGroupRowCount
        );
    }

    static List<CoalescedRangeReader.ByteRange> computeFilteredPageRangesForPaths(
        BlockMetaData block,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        Set<ColumnPath> projectedColumns,
        long rowGroupRowCount
    ) {
        return computeFilteredPageRangesMatching(
            block,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            exactColumnMatcher(projectedColumns),
            rowGroupRowCount
        );
    }

    private static List<CoalescedRangeReader.ByteRange> computeFilteredPageRangesMatching(
        BlockMetaData block,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        Predicate<ColumnPath> includes,
        long rowGroupRowCount
    ) {
        if (rowRanges == null || rowRanges.isAll()) {
            return computeColumnChunkRangesMatching(block, includes);
        }

        List<CoalescedRangeReader.ByteRange> ranges = new ArrayList<>();
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (includes.test(col.getPath()) == false) {
                continue;
            }

            OffsetIndex oi = metadata.getOffsetIndex(rowGroupOrdinal, col.getPath());
            if (oi == null) {
                long totalSize = col.getTotalSize();
                if (totalSize > 0) {
                    ranges.add(new CoalescedRangeReader.ByteRange(col.getStartingPos(), totalSize));
                }
                continue;
            }

            int pageCount = oi.getPageCount();
            if (pageCount > 0) {
                CoalescedRangeReader.ByteRange dictRange = dictionaryPageRange(col, oi.getOffset(0));
                if (dictRange != null) {
                    ranges.add(dictRange);
                }
            }

            for (int p = 0; p < pageCount; p++) {
                long pageStart = oi.getFirstRowIndex(p);
                long pageEnd = (p + 1 < pageCount) ? oi.getFirstRowIndex(p + 1) : rowGroupRowCount;
                if (rowRanges.overlaps(pageStart, pageEnd)) {
                    ranges.add(new CoalescedRangeReader.ByteRange(oi.getOffset(p), oi.getCompressedPageSize(p)));
                }
            }
        }
        return ranges;
    }

    /**
     * Byte range covering the dictionary page of a filtered column chunk, or {@code null} when
     * there is no dictionary to fetch.
     *
     * <p>{@code dictionary_page_offset == 0} means the Thrift field was omitted, not file offset
     * 0 ({@code PAR1}). When encodings advertise a dictionary and that field is unset, the page
     * sits in {@code [getStartingPos(), firstIndexedDataPageOffset)} — the same gap a sequential
     * walk already consumes as {@code DICTIONARY_PAGE}. Writers may leave {@code data_page_offset}
     * equal to the chunk start while the OffsetIndex points at the first real data page, so the
     * offset-index bound is the one that locates the gap.
     *
     * @param column column chunk metadata
     * @param firstIndexedDataPageOffset {@link OffsetIndex#getOffset(int) OffsetIndex.getOffset(0)} for this column
     * @return range {@code [dictStart, firstIndexedDataPageOffset)}, or {@code null}
     */
    static CoalescedRangeReader.ByteRange dictionaryPageRange(ColumnChunkMetaData column, long firstIndexedDataPageOffset) {
        if (column.hasDictionaryPage() == false) {
            return null;
        }
        long dictOffset = column.getDictionaryPageOffset();
        long dictStart = dictOffset > 0 ? dictOffset : column.getStartingPos();
        if (dictStart > 0 && dictStart < firstIndexedDataPageOffset) {
            return new CoalescedRangeReader.ByteRange(dictStart, firstIndexedDataPageOffset - dictStart);
        }
        return null;
    }

    /**
     * Synchronously fetches the selected pages of the selected column chunks.
     */
    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker
    ) {
        return fetchSync(storageObject, block, projectedColumns, rowRanges, metadata, rowGroupOrdinal, rowGroupRowCount, breaker, null);
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark
    ) {
        return fetchSync(
            storageObject,
            block,
            projectedColumns,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            null
        );
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes
    ) {
        return fetchSync(
            storageObject,
            block,
            projectedColumns,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            footerBytes,
            ParquetIoWatermark.ByteGate.UNGATED
        );
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        return fetchSync(
            storageObject,
            block,
            projectedColumns,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            footerBytes,
            byteGate,
            null
        );
    }

    static PrefetchedChunks fetchSync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        return fetchSyncFilteredMatching(
            storageObject,
            block,
            columnMatcher(projectedColumns),
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            footerBytes,
            byteGate,
            admitHold
        );
    }

    static PrefetchedChunks fetchSyncForPaths(
        StorageObject storageObject,
        BlockMetaData block,
        Set<ColumnPath> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        return fetchSyncFilteredMatching(
            storageObject,
            block,
            exactColumnMatcher(projectedColumns),
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            footerBytes,
            byteGate,
            admitHold
        );
    }

    private static PrefetchedChunks fetchSyncFilteredMatching(
        StorageObject storageObject,
        BlockMetaData block,
        Predicate<ColumnPath> includes,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        try {
            List<CoalescedRangeReader.ByteRange> ranges = computeFilteredPageRangesMatching(
                block,
                rowRanges,
                metadata,
                rowGroupOrdinal,
                includes,
                rowGroupRowCount
            );
            if (ranges.isEmpty()) {
                return new PrefetchedChunks(new TreeMap<>(), () -> {});
            }
            logger.debug(
                "Synchronously fetching [{}] filtered page ranges for row group at [{}] (row ranges: {} selected of {})",
                ranges.size(),
                block.getStartingPos(),
                rowRanges != null ? rowRanges.selectedRowCount() : rowGroupRowCount,
                rowGroupRowCount
            );
            validateSyncRanges(block, includes, ranges);
            return buildPrefetched(
                CoalescedRangeReader.readCoalescedSync(
                    storageObject,
                    ranges,
                    CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
                    breaker,
                    ioWatermark,
                    footerBytes,
                    byteGate,
                    admitHold,
                    BOUND_WASTE
                )
            );
        } catch (Exception e) {
            throw ParquetReadFailures.wrap(e, "Failed to fetch column chunks for row group at [" + block.getStartingPos() + "]");
        }
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker
    ) {
        return prefetchAsync(storageObject, block, projectedColumns, rowRanges, metadata, rowGroupOrdinal, rowGroupRowCount, breaker, null);
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark
    ) {
        return prefetchAsync(
            storageObject,
            block,
            projectedColumns,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            null
        );
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold
    ) {
        return prefetchAsync(
            storageObject,
            block,
            projectedColumns,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            admitHold,
            null
        );
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes
    ) {
        return prefetchAsync(
            storageObject,
            block,
            projectedColumns,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            admitHold != null ? ParquetIoWatermark.ByteGate.GROUP_HOLD : ParquetIoWatermark.ByteGate.UNGATED
        );
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsync(
        StorageObject storageObject,
        BlockMetaData block,
        Set<String> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        return prefetchAsyncFilteredMatching(
            storageObject,
            block,
            columnMatcher(projectedColumns),
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            byteGate
        );
    }

    static CompletableFuture<PrefetchedChunks> prefetchAsyncForPaths(
        StorageObject storageObject,
        BlockMetaData block,
        Set<ColumnPath> projectedColumns,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        return prefetchAsyncFilteredMatching(
            storageObject,
            block,
            exactColumnMatcher(projectedColumns),
            rowRanges,
            metadata,
            rowGroupOrdinal,
            rowGroupRowCount,
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            byteGate
        );
    }

    private static CompletableFuture<PrefetchedChunks> prefetchAsyncFilteredMatching(
        StorageObject storageObject,
        BlockMetaData block,
        Predicate<ColumnPath> includes,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata metadata,
        int rowGroupOrdinal,
        long rowGroupRowCount,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        if (rowRanges == null || rowRanges.isAll()) {
            return prefetchAsyncMatching(storageObject, block, includes, breaker, ioWatermark, admitHold, footerBytes, byteGate);
        }

        List<CoalescedRangeReader.ByteRange> ranges = computeFilteredPageRangesMatching(
            block,
            rowRanges,
            metadata,
            rowGroupOrdinal,
            includes,
            rowGroupRowCount
        );
        if (ranges.isEmpty()) {
            return CompletableFuture.completedFuture(new PrefetchedChunks(new TreeMap<>(), () -> {}));
        }

        logger.debug("Async prefetching [{}] filtered page ranges for row group at [{}]", ranges.size(), block.getStartingPos());

        return prefetchCoalesced(storageObject, ranges, breaker, ioWatermark, admitHold, footerBytes, byteGate);
    }

    /**
     * Dispatches a coalesced async read and wires wrapper-future cancel to the in-flight GETs.
     */
    private static CompletableFuture<PrefetchedChunks> prefetchCoalesced(
        StorageObject storageObject,
        List<CoalescedRangeReader.ByteRange> ranges,
        CircuitBreaker breaker,
        ParquetIoWatermark ioWatermark,
        ParquetIoWatermark.AdmitHold admitHold,
        @Nullable FooterByteCache footerBytes,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        CompletableFuture<PrefetchedChunks> result = new CompletableFuture<>();
        Releasable cancelIo = CoalescedRangeReader.readCoalesced(
            storageObject,
            ranges,
            CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
            breaker,
            ioWatermark,
            admitHold,
            footerBytes,
            byteGate,
            BOUND_WASTE,
            Runnable::run,
            new ActionListener<>() {
                @Override
                public void onResponse(CoalescedRangeReader.CoalescedRangeResult fetched) {
                    try {
                        PrefetchedChunks chunks = buildPrefetched(fetched);
                        if (result.complete(chunks) == false) {
                            // The future was cancelled between I/O completion and here; release
                            // the buffers we just allocated so the breaker charge returns.
                            chunks.release().close();
                        }
                    } catch (Throwable e) {
                        // buildPrefetched failed mid-way; the helper has already released its
                        // tracked buffers — surface the failure. Catching Throwable (not just
                        // RuntimeException) is intentional: buildPrefetched re-throws Errors
                        // such as OutOfMemoryError, and if those escaped here the future would
                        // never complete, permanently hanging any caller that joins it.
                        result.completeExceptionally(e);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    result.completeExceptionally(e);
                }
            }
        );
        result.whenComplete((ignored, error) -> {
            if (result.isCancelled()) {
                cancelIo.close();
            }
        });
        return result;
    }

    private static void validateSyncRanges(
        BlockMetaData block,
        Predicate<ColumnPath> includes,
        List<CoalescedRangeReader.ByteRange> ranges
    ) {
        for (CoalescedRangeReader.ByteRange range : ranges) {
            if (range.length() <= Integer.MAX_VALUE) {
                continue;
            }
            String column = columnForRangeOffset(block, includes, range.offset());
            String subject = column == null ? "Range at offset [" + range.offset() + "]" : "Range for column [" + column + "]";
            throw new IllegalArgumentException(
                subject
                    + " has length ["
                    + range.length()
                    + "], which exceeds the maximum supported synchronous read size ["
                    + Integer.MAX_VALUE
                    + "]"
            );
        }
    }

    private static String columnForRangeOffset(BlockMetaData block, Predicate<ColumnPath> includes, long offset) {
        for (ColumnChunkMetaData column : block.getColumns()) {
            if (includes.test(column.getPath()) == false) {
                continue;
            }
            if (column.getStartingPos() == offset || (column.getDictionaryPageOffset() > 0 && column.getDictionaryPageOffset() == offset)) {
                return column.getPath().toDotString();
            }
        }
        return null;
    }

    /**
     * Assembles a {@link PrefetchedChunks} with one indexed chunk per merged read. Heap buffers
     * stay heap and the coalesced reader normalizes each buffer's position.
     */
    private static PrefetchedChunks buildPrefetched(CoalescedRangeReader.CoalescedRangeResult fetched) {
        NavigableMap<Long, PrefetchedChunk> prefetched = new TreeMap<>();
        try {
            for (CoalescedRangeReader.MergedBuffer merged : fetched.mergedRanges()) {
                CoalescedRangeReader.MergedRange range = merged.range();
                PrefetchedChunk previous = prefetched.put(
                    range.offset(),
                    new PrefetchedChunk(range.offset(), range.length(), merged.data())
                );
                assert previous == null : "coalesced ranges must have unique start offsets";
            }
        } catch (Throwable t) {
            // Release the read result before re-throwing so the caller sees a clean failure with
            // no outstanding breaker reservation. We catch Throwable (not just RuntimeException)
            // so that Errors like OutOfMemoryError also run the cleanup path; otherwise the
            // breaker reservation would leak for the lifetime of the JVM.
            try {
                fetched.release().close();
            } catch (Throwable releaseFailure) {
                t.addSuppressed(releaseFailure);
            }
            throw t;
        }
        return new PrefetchedChunks(prefetched, fetched.release());
    }

    /**
     * Finds the newest chunk that covers the requested range. Two-phase reads can combine
     * overlapping Phase 1 and Phase 2 chunks, so the nearest entry is not always the covering one.
     */
    @Nullable
    static PrefetchedChunk findCoveringChunk(NavigableMap<Long, PrefetchedChunk> chunks, long position, int requestedLength) {
        Map.Entry<Long, PrefetchedChunk> entry = chunks.floorEntry(position);
        while (entry != null) {
            if (entry.getValue().covers(position, requestedLength)) {
                return entry.getValue();
            }
            entry = chunks.lowerEntry(entry.getKey());
        }
        return null;
    }

    /**
     * A prefetched chunk of column data at a specific file position.
     */
    record PrefetchedChunk(long offset, long length, ByteBuffer data) {
        boolean covers(long position, int requestedLength) {
            return position >= offset && position + requestedLength <= offset + length;
        }

        ByteBuffer slice(long position, int requestedLength) {
            int offsetInChunk = Math.toIntExact(position - offset);
            ByteBuffer slice = data.duplicate();
            int start = slice.position() + offsetInChunk;
            slice.position(start);
            slice.limit(start + requestedLength);
            return slice.slice();
        }
    }
}
