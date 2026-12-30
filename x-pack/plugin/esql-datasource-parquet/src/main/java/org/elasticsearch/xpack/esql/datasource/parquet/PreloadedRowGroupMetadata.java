/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.hadoop.metadata.IndexReference;
import org.apache.parquet.schema.MessageType;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasource.parquet.CoalescedRangeReader.ByteRange;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetBloomProbe.ProbeResult;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetBloomProbe.SpeculativeLayout;
import org.elasticsearch.xpack.esql.datasources.InlineCompletionDrain;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Holds pre-fetched metadata for a Parquet file's row groups: column indexes, offset indexes, and
 * optionally raw byte buffers for the dictionary pages and bloom filters of <em>predicate</em>
 * columns. When a {@link StorageObject} is provided, uses {@link CoalescedRangeReader} to batch
 * all of these byte ranges into minimal I/O requests — critical for remote storage (S3) where
 * each GET has ~50-100ms latency.
 *
 * <p>The pre-warmed dictionary/bloom buffers are exposed via {@link #preWarmedChunks()} so that
 * {@link ParquetStorageObjectAdapter#installPreWarmedChunks} can serve subsequent
 * {@code RowGroupFilter} reads from memory instead of issuing one synchronous range GET per row
 * group.
 *
 * <p>This class is populated once during file open. Parsed column and offset indexes and
 * the schema are immutable after construction. Raw dictionary and bloom buffers are released
 * after the row-group filter via {@link #releaseRawBuffers()} so they do not pin untracked
 * bytes while the driver waits for tickets.
 */
final class PreloadedRowGroupMetadata implements Releasable {

    private static final Logger logger = LogManager.getLogger(PreloadedRowGroupMetadata.class);

    private final Map<String, ColumnIndex> columnIndexes;
    private final Map<String, OffsetIndex> offsetIndexes;

    /**
     * Pre-fetched dictionary-page and bloom-filter byte chunks for predicate columns, keyed by
     * file offset. Empty when no predicate columns were supplied or when batch fetching was not
     * possible. Consumed by {@link ParquetStorageObjectAdapter#installPreWarmedChunks} so parquet-mr's
     * subsequent {@code RowGroupFilter} reads hit memory instead of issuing per-row-group GETs.
     */
    private final NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks;

    /**
     * File-level Parquet schema, captured at preload time. Consumers that need to disambiguate
     * the physical primitive type behind a column (e.g. FLOAT vs DOUBLE, or DECIMAL-encoded
     * columns mapped to ESQL DOUBLE) look it up here rather than from a separate per-call
     * parameter. Always non-null; {@link #empty()} uses a fields-free placeholder.
     */
    private final MessageType schema;

    /**
     * Owns the breaker-accounted buffers holding {@link #preWarmedChunks} (and the
     * temporary buffers used by the coalesced index fetch). Released by
     * {@link #releaseRawBuffers()} after the row-group filter, or by {@link #close()} if
     * that never ran. Never null; {@link #empty()} uses a no-op releasable.
     */
    private final Releasable releasable;
    @Nullable
    private final ProbeResult[] selectiveBloomResults;

    private final AtomicBoolean closed = new AtomicBoolean();

    private static final MessageType EMPTY_SCHEMA = new MessageType("empty");

    PreloadedRowGroupMetadata(Map<String, ColumnIndex> columnIndexes, Map<String, OffsetIndex> offsetIndexes, MessageType schema) {
        this(columnIndexes, offsetIndexes, new TreeMap<>(), schema, () -> {}, null);
    }

    PreloadedRowGroupMetadata(
        Map<String, ColumnIndex> columnIndexes,
        Map<String, OffsetIndex> offsetIndexes,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        MessageType schema,
        Releasable releasable
    ) {
        this(columnIndexes, offsetIndexes, preWarmedChunks, schema, releasable, null);
    }

    PreloadedRowGroupMetadata(
        Map<String, ColumnIndex> columnIndexes,
        Map<String, OffsetIndex> offsetIndexes,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        MessageType schema,
        Releasable releasable,
        @Nullable ProbeResult[] selectiveBloomResults
    ) {
        this.columnIndexes = Map.copyOf(columnIndexes);
        this.offsetIndexes = Map.copyOf(offsetIndexes);
        // Defensive copy: the caller's map is no longer referenced after construction.
        this.preWarmedChunks = preWarmedChunks.isEmpty() ? new TreeMap<>() : new TreeMap<>(preWarmedChunks);
        this.schema = schema;
        this.releasable = releasable;
        this.selectiveBloomResults = selectiveBloomResults;
    }

    static PreloadedRowGroupMetadata empty() {
        return new PreloadedRowGroupMetadata(Map.of(), Map.of(), EMPTY_SCHEMA);
    }

    /**
     * Maximum aggregate heap footprint allowed for a single deferred {@link OffsetIndex} preload
     * batch. Larger requests fail open to whole-chunk extraction rather than retaining unbounded
     * metadata buffers.
     */
    static final long MAX_DEFERRED_OFFSET_INDEX_PRELOAD_BYTES = 16L * 1024 * 1024;

    /**
     * Validates a footer {@link IndexReference} for an {@link OffsetIndex} before constructing a
     * {@link ByteRange}, rejecting negative offsets, non-positive lengths, overflow, and ranges
     * extending past {@code fileLength} (when positive).
     */
    static boolean isValidOffsetIndexReference(@Nullable IndexReference oiRef, long fileLength) {
        if (oiRef == null) {
            return false;
        }
        long offset = oiRef.getOffset();
        int length = oiRef.getLength();
        if (offset < 0 || length <= 0 || Long.MAX_VALUE - offset < length) {
            return false;
        }
        return fileLength <= 0 || offset + length <= fileLength;
    }

    /**
     * Validates a parsed {@link OffsetIndex} against its row group and column chunk bounds:
     * non-empty page list, starts at row 0, strictly increasing {@code firstRowIndex} values
     * below {@code rowGroupRowCount}, page 0 aligned with {@code col.getFirstDataPageOffset()},
     * and positive non-overlapping page offsets/compressed sizes contained within the column
     * chunk (and file length when positive) with the final page ending at the column chunk end.
     */
    static boolean isValidOffsetIndex(@Nullable OffsetIndex oi, ColumnChunkMetaData col, long rowGroupRowCount, long fileLength) {
        if (oi == null || OptimizedParquetColumnIterator.isValidOffsetIndex(oi, rowGroupRowCount) == false) {
            return false;
        }
        long chunkStart = col.getStartingPos();
        long chunkSize = col.getTotalSize();
        long chunkEnd = chunkSize > 0 ? chunkStart + chunkSize : -1L;
        long firstDataPageOffset = col.getFirstDataPageOffset();
        if (chunkStart < 0 || chunkSize <= 0 || chunkEnd < chunkStart || firstDataPageOffset <= 0) {
            return false;
        }
        if (fileLength > 0 && chunkEnd > fileLength) {
            return false;
        }
        if (oi.getOffset(0) != firstDataPageOffset) {
            return false;
        }
        long prevEnd = firstDataPageOffset;
        int pageCount = oi.getPageCount();
        for (int p = 0; p < pageCount; p++) {
            long offset = oi.getOffset(p);
            long size = oi.getCompressedPageSize(p);
            if (offset < 0 || size <= 0) {
                return false;
            }
            long pageEnd = offset + size;
            if (pageEnd < offset || offset < prevEnd || pageEnd > chunkEnd) {
                return false;
            }
            prevEnd = pageEnd;
        }
        return prevEnd == chunkEnd;
    }

    /**
     * Loads {@link OffsetIndex} entries for {@code visitedRowGroups} × {@code flatProjectedColumns}
     * in one waste-bounded coalesced read for deferred page-filtered extraction. Returns
     * {@code null} immediately (zero GETs) when no matching column advertises an offset index, when
     * the merged preload exceeds admission bounds, or when a non-cancellation read failure occurs
     * so callers fail open to whole-chunk prefetch. Invalid footer references and parsed indexes
     * failing row-coverage, first-page alignment, or byte-bounds validation are dropped per column.
     * The raw fetched buffers are released before this method returns; only the validated
     * {@link OffsetIndex} objects are retained.
     */
    @Nullable
    static PreloadedRowGroupMetadata preloadOffsetIndexes(
        ParquetMetadata footer,
        Set<Integer> visitedRowGroups,
        Set<String> flatProjectedColumns,
        @Nullable StorageObject storageObject,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes
    ) {
        return preloadOffsetIndexes(
            footer,
            visitedRowGroups,
            flatProjectedColumns,
            storageObject,
            breaker,
            ioWatermark,
            footerBytes,
            QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS
        );
    }

    /**
     * Same as {@link #preloadOffsetIndexes(ParquetMetadata, Set, Set, StorageObject, CircuitBreaker,
     * ParquetIoWatermark, FooterByteCache)} with an explicit watermark admission timeout for tests.
     *
     * <p>Callers must not hold {@link ParquetIoWatermark} permits when calling this method:
     * {@code ParquetColumnExtractor.materialize} runs it before dispatching column prefetches.
     * When all merged ranges are served from heap-backed {@link FooterByteCache}, the watermark is
     * skipped completely. Otherwise, contention on {@link ParquetIoWatermark#tryAdmit} waits on
     * {@link ParquetIoWatermark#admitAsync} (bounded by {@code admitTimeoutMs}, cancelled promptly
     * on {@link StorageRetryCancellation} or bound {@link RowGroupIo} cancellation, and refused
     * immediately when {@link InlineCompletionDrain#draining()} is true) instead of dropping back
     * to much larger whole-chunk reads.
     */
    @Nullable
    static PreloadedRowGroupMetadata preloadOffsetIndexes(
        ParquetMetadata footer,
        Set<Integer> visitedRowGroups,
        Set<String> flatProjectedColumns,
        @Nullable StorageObject storageObject,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long admitTimeoutMs
    ) {
        if (storageObject == null || visitedRowGroups.isEmpty() || flatProjectedColumns.isEmpty()) {
            return null;
        }
        List<BlockMetaData> rowGroups = footer.getBlocks();
        record CandidateRef(int rowGroupIdx, ColumnChunkMetaData col, IndexReference ref) {}
        List<CandidateRef> candidates = new ArrayList<>();
        for (int rgIdx : visitedRowGroups) {
            if (rgIdx < 0 || rgIdx >= rowGroups.size()) {
                continue;
            }
            for (ColumnChunkMetaData col : rowGroups.get(rgIdx).getColumns()) {
                String path = col.getPath().toDotString();
                if (flatProjectedColumns.contains(path) == false) {
                    continue;
                }
                IndexReference oiRef = col.getOffsetIndexReference();
                if (isValidOffsetIndexReference(oiRef, -1L)) {
                    candidates.add(new CandidateRef(rgIdx, col, oiRef));
                } else if (oiRef != null) {
                    logger.debug(
                        "Dropping invalid [OFFSET_INDEX] reference for [{}] in row group [{}]: offset={}, length={}",
                        col.getPath(),
                        rgIdx,
                        oiRef.getOffset(),
                        oiRef.getLength()
                    );
                }
            }
        }
        if (candidates.isEmpty()) {
            return null;
        }
        if (StorageRetryCancellation.isCancelled()) {
            throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
        }
        long fileLength = -1L;
        try {
            fileLength = storageObject.length();
        } catch (IOException e) {
            logger.debug("Unable to read length for OffsetIndex bounds check: {}", e.getMessage());
        }
        if (StorageRetryCancellation.isCancelled()) {
            throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
        }
        List<ByteRange> ranges = new ArrayList<>(candidates.size());
        List<RangeMeta> rangeMetas = new ArrayList<>(candidates.size());
        for (CandidateRef candidate : candidates) {
            if (isValidOffsetIndexReference(candidate.ref(), fileLength)) {
                addRange(
                    ranges,
                    rangeMetas,
                    candidate.ref().getOffset(),
                    candidate.ref().getLength(),
                    candidate.rowGroupIdx(),
                    candidate.col(),
                    RangeKind.OFFSET_INDEX
                );
            } else {
                logger.debug(
                    "Dropping out-of-bounds [OFFSET_INDEX] reference for [{}] in row group [{}]: offset={}, length={}, fileLength={}",
                    candidate.col().getPath(),
                    candidate.rowGroupIdx(),
                    candidate.ref().getOffset(),
                    candidate.ref().getLength(),
                    fileLength
                );
            }
        }
        if (ranges.isEmpty()) {
            return null;
        }
        List<CoalescedRangeReader.MergedRange> merged = CoalescedRangeReader.mergeRanges(
            ranges,
            CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
            true
        );
        long mergedBytes = 0L;
        for (CoalescedRangeReader.MergedRange mr : merged) {
            long bytes = HeapFootprint.byteArrayBytes(mr.length());
            if (bytes < 0L || Long.MAX_VALUE - mergedBytes < bytes) {
                return null;
            }
            mergedBytes += bytes;
        }
        long maxPreloadBytes = ioWatermark != null
            ? Math.min(MAX_DEFERRED_OFFSET_INDEX_PRELOAD_BYTES, ioWatermark.limit())
            : MAX_DEFERRED_OFFSET_INDEX_PRELOAD_BYTES;
        if (mergedBytes > maxPreloadBytes) {
            logger.debug(
                "Deferred OffsetIndex preload size [{}] exceeds limit [{}], falling back to whole-chunk extraction",
                mergedBytes,
                maxPreloadBytes
            );
            return null;
        }
        ParquetIoWatermark.AdmitHold hold = null;
        RowGroupIo lease = null;
        if (ioWatermark != null && allCoveredByFooterCache(storageObject, merged, footerBytes) == false) {
            hold = ioWatermark.tryAdmit(mergedBytes);
            if (hold == null) {
                lease = new RowGroupIo();
                storageObject.bindRowGroup(lease);
                try {
                    hold = admitOffsetIndexHold(ioWatermark, mergedBytes, lease, admitTimeoutMs);
                } catch (TaskCancelledException | CancellationException e) {
                    dropHoldAndClearOwner(ioWatermark, null, lease);
                    throw e;
                } catch (ElasticsearchTimeoutException e) {
                    boolean leaseCancelled = lease.isCancelled();
                    dropHoldAndClearOwner(ioWatermark, null, lease);
                    if (leaseCancelled || StorageRetryCancellation.isCancelled()) {
                        throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                    }
                    if (InlineCompletionDrain.draining() || Thread.currentThread().isInterrupted()) {
                        throw e;
                    }
                    logger.debug(
                        "Deferred OffsetIndex preload [{}] bytes timed out waiting for IO watermark, falling back: {}",
                        mergedBytes,
                        e.getMessage()
                    );
                    return null;
                } catch (Exception e) {
                    boolean leaseCancelled = lease.isCancelled();
                    dropHoldAndClearOwner(ioWatermark, null, lease);
                    if (leaseCancelled || StorageRetryCancellation.isCancelled()) {
                        throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw e;
                    }
                    logger.debug("Deferred OffsetIndex preload [{}] bytes failed IO watermark admission, falling back: {}", mergedBytes, e);
                    return null;
                }
            }
        }
        CoalescedRangeReader.CoalescedRangeResult fetched;
        try {
            StartedCoalescedRead started = startCoalescedRead(
                storageObject,
                ranges,
                breaker,
                ioWatermark,
                footerBytes,
                /* boundWasteToUseful = */ true,
                hold
            );
            fetched = awaitCoalescedCancellable(started, QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS);
        } catch (TaskCancelledException | CancellationException e) {
            dropHoldAndClearOwner(ioWatermark, hold, lease);
            throw e;
        } catch (Exception e) {
            boolean leaseCancelled = lease != null && lease.isCancelled();
            dropHoldAndClearOwner(ioWatermark, hold, lease);
            if (leaseCancelled || StorageRetryCancellation.isCancelled()) {
                throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
            }
            if (Thread.currentThread().isInterrupted()) {
                throw e;
            }
            if (e instanceof ElasticsearchTimeoutException && InlineCompletionDrain.draining()) {
                throw e;
            }
            logger.debug("Deferred OffsetIndex preload failed, falling back to whole-chunk extraction: {}", e.getMessage());
            return null;
        }
        Map<String, OffsetIndex> offsetIndexes = new HashMap<>();
        try (Releasable ignored = fetched.release()) {
            for (RangeMeta meta : rangeMetas) {
                ByteBuffer buf = fetched.ranges().get(meta.range());
                if (buf == null) {
                    continue;
                }
                try {
                    byte[] bytes = toByteArray(buf);
                    org.apache.parquet.format.OffsetIndex thriftOI = Util.readOffsetIndex(new ByteArrayInputStream(bytes));
                    if (thriftOI != null) {
                        OffsetIndex oi = ParquetMetadataConverter.fromParquetOffsetIndex(thriftOI);
                        long rgRowCount = rowGroups.get(meta.rowGroupIdx()).getRowCount();
                        if (oi != null && isValidOffsetIndex(oi, meta.col(), rgRowCount, fileLength)) {
                            offsetIndexes.put(key(meta.rowGroupIdx(), meta.col()), oi);
                        } else if (oi != null) {
                            logger.debug(
                                "Dropping invalid [OFFSET_INDEX] for [{}] in row group [{}]",
                                meta.col().getPath(),
                                meta.rowGroupIdx()
                            );
                        }
                    }
                } catch (Exception e) {
                    logger.debug(
                        "Failed to parse [OFFSET_INDEX] for [{}] in row group [{}]: {}",
                        meta.col().getPath(),
                        meta.rowGroupIdx(),
                        e.getMessage()
                    );
                }
            }
        } finally {
            dropHoldAndClearOwner(ioWatermark, hold, lease);
        }
        if (offsetIndexes.isEmpty()) {
            return null;
        }
        return new PreloadedRowGroupMetadata(Map.of(), offsetIndexes, footer.getFileMetaData().getSchema());
    }

    private static boolean allCoveredByFooterCache(
        StorageObject storageObject,
        List<CoalescedRangeReader.MergedRange> merged,
        @Nullable FooterByteCache footerBytes
    ) {
        if (footerBytes == null || footerBytes.activeStore().isHeapBacked() == false) {
            return false;
        }
        for (CoalescedRangeReader.MergedRange mr : merged) {
            if (mr.length() <= 0L
                || mr.length() > Integer.MAX_VALUE
                || CoalescedRangeReader.isCoveredByFooterCache(storageObject, mr.offset(), (int) mr.length(), footerBytes) == false) {
                return false;
            }
        }
        return true;
    }

    private static ParquetIoWatermark.AdmitHold admitOffsetIndexHold(
        ParquetIoWatermark ioWatermark,
        long mergedBytes,
        RowGroupIo lease,
        long admitTimeoutMs
    ) {
        if (InlineCompletionDrain.draining()) {
            throw new ElasticsearchTimeoutException("OffsetIndex watermark admission from a grant continuation; refusing to wait");
        }
        if (StorageRetryCancellation.isCancelled() || lease.isCancelled()) {
            throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
        }
        AtomicBoolean abandoned = new AtomicBoolean();
        BooleanSupplier ambient = StorageRetryCancellation.current();
        BooleanSupplier captured = ambient == null ? () -> false : ambient;
        BooleanSupplier cancel = () -> abandoned.get() || captured.getAsBoolean() || lease.isCancelled();
        CompletableFuture<ParquetIoWatermark.AdmitHold> future = new CompletableFuture<>();
        ioWatermark.admitAsync(mergedBytes, lease, cancel, Runnable::run).addListener(ActionListener.wrap(granted -> {
            if (abandoned.get()) {
                dropHoldAndClearOwner(ioWatermark, granted, lease);
                return;
            }
            if (future.complete(granted) == false) {
                dropHoldAndClearOwner(ioWatermark, granted, lease);
                return;
            }
            if (abandoned.get()) {
                dropHoldAndClearOwner(ioWatermark, granted, lease);
            }
        }, future::completeExceptionally));
        try {
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(admitTimeoutMs);
            while (true) {
                if (StorageRetryCancellation.isCancelled() || lease.isCancelled()) {
                    throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                }
                long remainingMs = remainingMs(deadlineNanos);
                long waitMs = remainingMs <= 0L ? 0L : Math.min(50L, remainingMs);
                try {
                    return future.get(waitMs, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    if (remainingMs <= 0L) {
                        throw new ElasticsearchTimeoutException(
                            "timed out after [{}]ms waiting for OffsetIndex IO watermark admission of [{}] bytes",
                            e,
                            admitTimeoutMs,
                            mergedBytes
                        );
                    }
                } catch (CancellationException e) {
                    throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                } catch (ExecutionException e) {
                    if (lease.isCancelled() || StorageRetryCancellation.isCancelled()) {
                        throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                    }
                    Throwable cause = e.getCause() == null ? e : e.getCause();
                    if (cause instanceof RuntimeException runtime) {
                        throw runtime;
                    }
                    throw new ElasticsearchException("OffsetIndex IO watermark admission failed", cause);
                }
            }
        } catch (Throwable t) {
            abandoned.set(true);
            FutureUtils.cancel(future);
            ioWatermark.nodeByteBudget().wakeWaiters();
            ParquetIoWatermark.AdmitHold late = peekCompletedHold(future);
            dropHoldAndClearOwner(ioWatermark, late, lease);
            throw t;
        }
    }

    @Nullable
    private static ParquetIoWatermark.AdmitHold peekCompletedHold(CompletableFuture<ParquetIoWatermark.AdmitHold> future) {
        if (future.isDone() && future.isCompletedExceptionally() == false && future.isCancelled() == false) {
            try {
                return future.getNow(null);
            } catch (CancellationException | CompletionException ignored) {
                return null;
            }
        }
        return null;
    }

    private static void dropHoldAndClearOwner(
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable ParquetIoWatermark.AdmitHold hold,
        @Nullable RowGroupIo lease
    ) {
        if (hold != null) {
            hold.drop();
        }
        if (lease != null) {
            lease.finish();
            if (ioWatermark != null) {
                ioWatermark.clearOwner(lease);
            }
        }
    }

    /**
     * Releases the raw dictionary and bloom byte chunks (and leftover coalesced index-page
     * buffers already copied into parsed objects). Idempotent. Parsed {@link #getOffsetIndex},
     * {@link #getColumnIndex}, and {@link #schema()} stay valid.
     * <p>
     * The row-group filter is the last reader of these buffers. Holding them until iterator
     * end would pin untracked {@code forceAdd} bytes while the driver waits for tickets.
     * Refunds the original breaker and node-budget charges; the
     * {@link org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer} close path does
     * that outside any adapter lock.
     */
    void releaseRawBuffers() {
        if (closed.compareAndSet(false, true) == false) {
            return;
        }
        preWarmedChunks.clear();
        releasable.close();
    }

    /**
     * Idempotent and safe to call from multiple threads. Releases whatever raw buffers remain
     * ({@link #releaseRawBuffers()} if it has not already run). Parsed indexes stay valid;
     * getters do not check this flag. {@code DirectReadBuffer.close()} is itself CAS-guarded,
     * and this {@link AtomicBoolean} matches {@link PrefetchedPageReader#close()} so both
     * components have identical close semantics.
     */
    @Override
    public void close() {
        releaseRawBuffers();
    }

    /**
     * Preloads column indexes and offset indexes for all row groups.
     *
     * <p>When a {@link StorageObject} is provided, index ranges and dictionary/bloom ranges
     * are collected and fetched in one {@link CoalescedRangeReader#readCoalesced} GET when the
     * needed span is at most 64 KiB (unadmitted), or at most a budget-sized step up to 1 MiB
     * that {@code tryAdmit} grants (only when dictionary or bloom ranges exist). Otherwise two
     * batches — indexes with the 1 MiB gap, dictionary/bloom with waste bounded to useful
     * bytes — dispatched together so they share one round trip. Adjacent ranges merge; each
     * batch issues parallel async reads. This reduces hundreds of sequential I/O operations to a
     * handful of coalesced requests.
     *
     * <p><b>Threading model:</b> This method is called from {@code ParquetFormatReader.read()}
     * and {@code readRange()}, which in production are always dispatched on the
     * {@code esql_worker} thread pool by {@code AsyncExternalSourceOperatorFactory}
     * ({@code executor.execute(() -> formatReader.read(...))}). The coalesced reads use
     * {@code Runnable::run} as the async executor, which means:
     * <ul>
     *   <li><b>S3 / native async:</b> {@code S3StorageObject.readBytesAsync()} ignores the
     *       executor entirely — the AWS SDK's Netty event loop handles I/O. Reads are truly
     *       parallel and non-blocking.</li>
     *   <li><b>Local / default async:</b> The default {@code StorageObject.readBytesAsync()}
     *       wraps sync {@code newStream()} on the provided executor. With {@code Runnable::run},
     *       this runs inline on the calling {@code esql_worker} thread. Local I/O is fast
     *       enough that a dedicated thread pool adds more overhead than it saves.</li>
     * </ul>
     *
     * <p>Falls back to {@link ParquetFileReader}'s sequential reading when no storage object
     * is provided (e.g., in-memory test files).
     */
    static PreloadedRowGroupMetadata preload(ParquetFileReader reader, StorageObject storageObject, CircuitBreaker breaker) {
        return preload(reader, storageObject, null, breaker);
    }

    /**
     * Variant that additionally batch-fetches dictionary pages and bloom filters for the
     * supplied predicate columns. Pre-warming these byte ranges before {@code RowGroupFilter}
     * runs collapses what would be hundreds of synchronous per-row-group S3 GETs into a single
     * coalesced async batch — the dominant cost of filtered queries on remote storage.
     *
     * <p>Pass {@code null} or an empty set when no predicate columns exist; the result will then
     * carry no pre-warmed chunks and the caller can install nothing into the adapter.
     */
    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        CircuitBreaker breaker
    ) {
        return preload(reader, storageObject, predicateColumnPaths, breaker, QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS);
    }

    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        CircuitBreaker breaker,
        long coalescedJoinTimeoutMs
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            null,
            null,
            Integer.MAX_VALUE,
            breaker,
            null,
            null,
            coalescedJoinTimeoutMs
        );
    }

    /**
     * Restricts which columns contribute ColumnIndex and OffsetIndex byte-range fetches. The page
     * indexes are only consumed by a subset of plans:
     * <ul>
     *   <li>ColumnIndex: predicate columns (page-level {@code RowRanges} computation) and the
     *       dynamic-threshold / top-N sort column (page skipping).</li>
     *   <li>OffsetIndex: the above, plus projected columns when a filter is active (filtered reads
     *       skip non-surviving pages via the offset index) or when unfiltered LIMIT clips the
     *       first-window prefix (then only the first K covering row groups are fetched).</li>
     * </ul>
     * For a full scan with no filter and no threshold, no plan consumes the page indexes, so the
     * caller passes empty sets and zero index ranges are fetched.
     *
     * <p>A {@code null} set means "unrestricted" — fetch the index for every column. This preserves
     * the legacy behavior for callers (and tests) that cannot enumerate the consuming columns.
     *
     * <p>{@code offsetIndexRowGroupLimit} caps OffsetIndex fetches to the first K row groups.
     * ColumnIndex and dictionary/bloom pre-warm ranges are not capped. {@code Integer.MAX_VALUE}
     * (or any value {@code >=} the block count) is "all groups".
     *
     * @param columnIndexPaths dot-string paths of columns whose ColumnIndex should be fetched, or
     *            {@code null} to fetch for all columns
     * @param offsetIndexPaths dot-string paths of columns whose OffsetIndex should be fetched, or
     *            {@code null} to fetch for all columns
     */
    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            columnIndexPaths,
            offsetIndexPaths,
            offsetIndexRowGroupLimit,
            breaker,
            null
        );
    }

    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            columnIndexPaths,
            offsetIndexPaths,
            offsetIndexRowGroupLimit,
            breaker,
            ioWatermark,
            null
        );
    }

    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            columnIndexPaths,
            offsetIndexPaths,
            offsetIndexRowGroupLimit,
            breaker,
            ioWatermark,
            footerBytes,
            QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS
        );
    }

    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long coalescedJoinTimeoutMs
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            columnIndexPaths,
            offsetIndexPaths,
            offsetIndexRowGroupLimit,
            breaker,
            ioWatermark,
            footerBytes,
            coalescedJoinTimeoutMs,
            1
        );
    }

    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long coalescedJoinTimeoutMs,
        int externalIoThreads
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            columnIndexPaths,
            offsetIndexPaths,
            offsetIndexRowGroupLimit,
            breaker,
            ioWatermark,
            footerBytes,
            coalescedJoinTimeoutMs,
            externalIoThreads,
            null,
            null,
            null
        );
    }

    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long coalescedJoinTimeoutMs,
        int externalIoThreads,
        @Nullable boolean[] dictUseful,
        @Nullable boolean[] bloomUseful,
        @Nullable List<Set<String>> dictionaryColumns
    ) {
        return preload(
            reader,
            storageObject,
            predicateColumnPaths,
            columnIndexPaths,
            offsetIndexPaths,
            offsetIndexRowGroupLimit,
            breaker,
            ioWatermark,
            footerBytes,
            coalescedJoinTimeoutMs,
            externalIoThreads,
            dictUseful,
            bloomUseful,
            dictionaryColumns,
            null,
            null
        );
    }

    /**
     * Same as the no-mask preload, with per-row-group flags for dictionary and bloom pre-warm
     * and for the page indexes. A {@code null} mask means every row group (today's behaviour).
     * A {@code false} bit in {@code dictUseful} / {@code bloomUseful} skips dictionary / bloom
     * ranges for that group. A {@code false} bit in {@code rowGroupSurvives} skips every range for
     * that group, ColumnIndex and OffsetIndex included: the group was already dropped by
     * STATISTICS or footer pruning, so nothing reads its page indexes.
     *
     * @param dictUseful  per-row-group dictionary pre-warm, or {@code null} for every group
     * @param bloomUseful per-row-group bloom pre-warm, or {@code null} for every group
     * @param dictionaryColumns per-row-group columns whose dictionary pages are fetched, or
     *                          {@code null} for every predicate column. An empty set fetches none.
     * @param rowGroupSurvives per-row-group survivor mask (STATISTICS / footer pruning), or {@code null} for every group
     */
    static PreloadedRowGroupMetadata preload(
        ParquetFileReader reader,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long coalescedJoinTimeoutMs,
        int externalIoThreads,
        @Nullable boolean[] dictUseful,
        @Nullable boolean[] bloomUseful,
        @Nullable List<Set<String>> dictionaryColumns,
        @Nullable boolean[] rowGroupSurvives,
        @Nullable ParquetBloomProbe.Request selectiveBloom
    ) {
        List<BlockMetaData> rowGroups = reader.getRowGroups();
        if (rowGroups.isEmpty()) {
            return empty();
        }
        assert rowGroupSurvives == null || rowGroupSurvives.length == rowGroups.size()
            : "survivor mask length [" + rowGroupSurvives.length + "] != row groups [" + rowGroups.size() + "]";

        if (storageObject != null) {
            try {
                return preloadCoalesced(
                    reader,
                    rowGroups,
                    storageObject,
                    predicateColumnPaths,
                    columnIndexPaths,
                    offsetIndexPaths,
                    offsetIndexRowGroupLimit,
                    breaker,
                    ioWatermark,
                    footerBytes,
                    coalescedJoinTimeoutMs,
                    externalIoThreads,
                    dictUseful,
                    bloomUseful,
                    dictionaryColumns,
                    rowGroupSurvives,
                    selectiveBloom
                );
            } catch (ElasticsearchTimeoutException e) {
                throw e;
            } catch (Exception e) {
                logger.debug("Coalesced metadata preload failed, falling back to sequential: {}", e.getMessage());
            }
        }
        return preloadSequential(reader, rowGroups, columnIndexPaths, offsetIndexPaths, offsetIndexRowGroupLimit, rowGroupSurvives);
    }

    /**
     * Batched preloading via {@link CoalescedRangeReader}. Collects all column index and
     * offset index byte ranges across all row groups, plus dictionary-page and bloom-filter
     * ranges for predicate columns when supplied, then a single coalesced GET when the needed
     * span is at most 64 KiB, or at most a budget-sized power-of-two step (64 KiB–1 MiB) that
     * {@code tryAdmit} grants. Otherwise two fetches dispatched together: indexes with the
     * 1 MiB gap, dictionary/bloom with waste bounded to useful bytes. Parses index ranges
     * into typed objects and retains dictionary/bloom ranges as raw byte chunks for
     * {@link ParquetStorageObjectAdapter} pre-warming.
     *
     * <p>Open-time {@code forceAdd} is at most 64 KiB per open on the unadmitted single-GET
     * path (node-wide: external I/O threads × 64 KiB), or one admitted span of at most
     * {@code byteArrayBytes(1 MiB)} when the budget has room and dictionary or bloom ranges
     * exist, or — on the split — twice the predicate columns' dictionary and bloom bytes plus
     * the <em>index span</em> (first needed column/offset-index offset to last needed end;
     * the 1 MiB gap also pulls unrequested indexes that sit between them) plus one window.
     * Transient: released after the row-group filter. Split leftovers stay outside the node
     * cap until a later ticket; the admitted single-GET path holds from dispatch through await.
     *
     * <p><b>Parallelism:</b> {@link CoalescedRangeReader#readCoalesced} dispatches one
     * {@code readBytesAsync} call per merged range back-to-back without waiting between calls.
     * Dictionary and bloom ranges merge only when the gap is at most the remaining waste
     * budget (useful bytes minus holes already merged, and at most 1 MiB), so they do not
     * swallow the data pages between small row groups. Index ranges keep the 1 MiB gap. For
     * native async storage backends like S3, the SDK runs those requests on its own event loop
     * in parallel. For local/default
     * storage the dispatch is sequential on the calling thread, but local reads are microseconds
     * so the lack of parallelism is moot.
     */
    static PreloadedRowGroupMetadata preloadCoalesced(
        ParquetFileReader reader,
        List<BlockMetaData> rowGroups,
        StorageObject storageObject,
        Set<String> predicateColumnPaths,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long coalescedJoinTimeoutMs,
        int externalIoThreads,
        @Nullable boolean[] dictUseful,
        @Nullable boolean[] bloomUseful,
        @Nullable List<Set<String>> dictionaryColumns,
        @Nullable boolean[] rowGroupSurvives,
        @Nullable ParquetBloomProbe.Request selectiveBloom
    ) {
        List<ByteRange> ranges = new ArrayList<>();
        List<RangeMeta> rangeMetas = new ArrayList<>();
        List<SelectivePlan> selectivePlans = new ArrayList<>();

        boolean fetchPreWarm = predicateColumnPaths != null && predicateColumnPaths.isEmpty() == false;
        boolean selectiveEligible = selectiveBloom != null
            && storageObject.supportsNativeAsync()
            && reader.getFileMetaData().getEncryptionType() == FileMetaData.EncryptionType.UNENCRYPTED;
        for (int rgIdx = 0; rgIdx < rowGroups.size(); rgIdx++) {
            if (maskAllows(rowGroupSurvives, rgIdx) == false) {
                continue;
            }
            BlockMetaData block = rowGroups.get(rgIdx);
            boolean dictForRg = maskAllows(dictUseful, rgIdx);
            boolean bloomForRg = maskAllows(bloomUseful, rgIdx);
            for (ColumnChunkMetaData col : block.getColumns()) {
                String path = col.getPath().toDotString();
                IndexReference ciRef = col.getColumnIndexReference();
                // A null path set means "unrestricted"; otherwise only fetch the index for columns
                // a plan will actually consume (predicate / threshold for ColumnIndex; plus
                // projected columns for OffsetIndex). Full scans pass empty sets -> zero ranges.
                if (ciRef != null && ciRef.getLength() > 0 && (columnIndexPaths == null || columnIndexPaths.contains(path))) {
                    addRange(ranges, rangeMetas, ciRef.getOffset(), ciRef.getLength(), rgIdx, col, RangeKind.COLUMN_INDEX);
                }
                IndexReference oiRef = col.getOffsetIndexReference();
                // Omitted dictionary_page_offset needs OffsetIndex[0] as the data-page bound.
                // Include that index in the first batch even when the column is predicate-only.
                boolean dictForColumn = dictForRg && dictionaryColumnSelected(dictionaryColumns, rgIdx, path);
                boolean needOiForOmittedDict = fetchPreWarm
                    && dictForColumn
                    && predicateColumnPaths.contains(path)
                    && col.hasDictionaryPage()
                    && col.getDictionaryPageOffset() <= 0;
                if (oiRef != null
                    && oiRef.getLength() > 0
                    && rgIdx < offsetIndexRowGroupLimit
                    && (offsetIndexPaths == null || offsetIndexPaths.contains(path) || needOiForOmittedDict)) {
                    addRange(ranges, rangeMetas, oiRef.getOffset(), oiRef.getLength(), rgIdx, col, RangeKind.OFFSET_INDEX);
                }
                if (fetchPreWarm && predicateColumnPaths.contains(path)) {
                    if (dictForColumn) {
                        addDictionaryRange(ranges, rangeMetas, rgIdx, col);
                    }
                    if (bloomForRg) {
                        ParquetBloomProbe.PlannedProbe planned = selectiveEligible
                            && selectivePlans.size() < ParquetBloomProbe.MAX_SELECTIVE_BLOOM_PROBES
                                ? ParquetBloomProbe.tryPlan(storageObject, footerBytes, block, col, selectiveBloom)
                                : null;
                        if (planned != null) {
                            long off = col.getBloomFilterOffset();
                            SpeculativeLayout layout = planned.layout();
                            var hdr = new ByteRange(off, layout.headerLength());
                            var blk = new ByteRange(off + layout.blockRelativeOffset(), 32);
                            selectivePlans.add(new SelectivePlan(rgIdx, layout, planned.candidate().hash(), hdr, blk, false));
                        } else {
                            addBloomFilterRange(ranges, rangeMetas, rgIdx, col);
                        }
                    }
                }
            }
        }

        // No byte ranges to fetch. This is the expected, optimized outcome for a full scan (no
        // plan consumes the page indexes) and when statistics dropped every row group (the
        // survivor mask skips them all), so return empty metadata directly rather than falling
        // back to the sequential reader — that fallback would re-fetch the indexes
        // synchronously, defeating the gating.
        if (ranges.isEmpty() && selectivePlans.isEmpty()) {
            return new PreloadedRowGroupMetadata(Map.of(), Map.of(), reader.getFileMetaData().getSchema());
        }

        logger.debug("Coalesced metadata preload: [{}] ranges across [{}] row groups", ranges.size(), rowGroups.size());

        List<CoalescedRangeReader.ByteRange> indexRanges = new ArrayList<>();
        List<CoalescedRangeReader.ByteRange> preWarmRanges = new ArrayList<>();
        for (RangeMeta meta : rangeMetas) {
            switch (meta.kind()) {
                case COLUMN_INDEX, OFFSET_INDEX -> indexRanges.add(meta.range());
                case DICTIONARY_PAGE, BLOOM_FILTER -> preWarmRanges.add(meta.range());
                default -> throw new AssertionError(meta.kind());
            }
        }

        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(coalescedJoinTimeoutMs);
        long span = neededSpan(ranges);
        // Floor first so VPC-sized opens never take the budget lock to count waiters.
        boolean singleBatch = span > 0L && span <= ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES;
        ParquetIoWatermark.AdmitHold hold = null;
        if (selectivePlans.isEmpty() && singleBatch == false && preWarmRanges.isEmpty() == false) {
            long allowance = singleBatchAllowance(ioWatermark, externalIoThreads);
            hold = tryAdmitSingleBatch(ioWatermark, span, allowance, preWarmRanges.isEmpty() == false);
            singleBatch = hold != null;
        }
        logger.debug(
            "Coalesced metadata preload path [{}] span [{}] pre-warm ranges [{}]",
            singleBatch ? (hold != null ? "admitted-single" : "unadmitted-single") : "split",
            span,
            preWarmRanges.size()
        );
        CoalescedRangeReader.CoalescedRangeResult indexFetched = null;
        CoalescedRangeReader.CoalescedRangeResult preWarmFetched = null;
        ProbeResult[] selectiveBloomResults = null;
        StartedCoalescedRead indexStarted = null, preWarmStarted = null, selectiveStarted = null;
        try {
            if (singleBatch) {
                List<ByteRange> selRanges = selectivePlans.isEmpty()
                    ? List.of()
                    : collectUncoveredSelectiveRanges(
                        selectivePlans,
                        CoalescedRangeReader.mergeRanges(ranges, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, false),
                        List.of()
                    );
                indexStarted = startCoalescedRead(storageObject, ranges, breaker, ioWatermark, footerBytes, false, hold);
                if (selRanges.isEmpty() == false) {
                    selectiveStarted = startCoalescedRead(storageObject, selRanges, breaker, ioWatermark, footerBytes, true);
                }
                indexFetched = awaitCoalesced(indexStarted.future(), remainingMs(deadlineNanos));
                preWarmFetched = CoalescedRangeReader.CoalescedRangeResult.empty();
            } else {
                var idxMerged = selectivePlans.isEmpty() || indexRanges.isEmpty()
                    ? List.<CoalescedRangeReader.MergedRange>of()
                    : CoalescedRangeReader.mergeRanges(indexRanges, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, false);
                var pwMerged = selectivePlans.isEmpty() || preWarmRanges.isEmpty()
                    ? List.<CoalescedRangeReader.MergedRange>of()
                    : CoalescedRangeReader.mergeRanges(preWarmRanges, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true);
                List<ByteRange> selRanges = selectivePlans.isEmpty()
                    ? List.of()
                    : collectUncoveredSelectiveRanges(selectivePlans, idxMerged, pwMerged);
                indexStarted = startCoalescedRead(storageObject, indexRanges, breaker, ioWatermark, footerBytes, false);
                preWarmStarted = startCoalescedRead(storageObject, preWarmRanges, breaker, ioWatermark, footerBytes, true);
                if (selRanges.isEmpty() == false) {
                    selectiveStarted = startCoalescedRead(storageObject, selRanges, breaker, ioWatermark, footerBytes, true);
                }
                indexFetched = awaitCoalesced(indexStarted.future(), remainingMs(deadlineNanos));
                preWarmFetched = awaitCoalesced(preWarmStarted.future(), remainingMs(deadlineNanos));
            }
            CoalescedRangeReader.CoalescedRangeResult sf = null;
            if (selectiveStarted != null) {
                try {
                    sf = awaitCoalesced(selectiveStarted.future(), remainingMs(deadlineNanos));
                    selectiveStarted = null;
                } catch (ElasticsearchTimeoutException timeoutOrDrain) {
                    throw timeoutOrDrain;
                } catch (Exception selectiveFailure) {
                    if (Thread.currentThread().isInterrupted()) {
                        throw selectiveFailure;
                    }
                    logger.debug("Selective Bloom preload failed, keeping groups eligible", selectiveFailure);
                    StartedCoalescedRead s = selectiveStarted;
                    selectiveStarted = null;
                    releaseOrAbandon(s, null, selectiveFailure);
                }
            }
            if (selectivePlans.isEmpty() == false) {
                try (Releasable r = sf != null ? sf.release() : () -> {}) {
                    selectiveBloomResults = probeSelective(selectivePlans, indexFetched, preWarmFetched, sf, rowGroups.size());
                }
            }
        } catch (Throwable t) {
            releaseOrAbandon(indexStarted, indexFetched, t);
            releaseOrAbandon(preWarmStarted, preWarmFetched, t);
            releaseOrAbandon(selectiveStarted, null, t);
            throw t;
        } finally {
            if (hold != null) {
                try {
                    hold.drop();
                } catch (Throwable dropFailure) {
                    closeFetched(indexFetched, dropFailure);
                    closeFetched(preWarmFetched, dropFailure);
                    throw dropFailure;
                }
            }
        }
        Releasable readRelease = Releasables.wrap(indexFetched.release(), preWarmFetched.release());
        Map<CoalescedRangeReader.ByteRange, ByteBuffer> fetched;
        try {
            fetched = new HashMap<>(indexFetched.ranges());
            fetched.putAll(preWarmFetched.ranges());
        } catch (Throwable t) {
            try {
                readRelease.close();
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }

        Map<String, ColumnIndex> columnIndexes = new HashMap<>();
        Map<String, OffsetIndex> offsetIndexes = new HashMap<>();
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks = new TreeMap<>();
        Releasable omittedDictRelease = () -> {};

        try {
            for (RangeMeta meta : rangeMetas) {
                ByteBuffer buf = fetched.get(meta.range());
                if (buf == null) {
                    continue;
                }
                String k = key(meta.rowGroupIdx(), meta.col());
                try {
                    switch (meta.kind()) {
                        case COLUMN_INDEX -> {
                            byte[] bytes = toByteArray(buf);
                            org.apache.parquet.format.ColumnIndex thriftCI = Util.readColumnIndex(new ByteArrayInputStream(bytes));
                            if (thriftCI != null) {
                                ColumnIndex ci = ParquetMetadataConverter.fromParquetColumnIndex(meta.col().getPrimitiveType(), thriftCI);
                                if (ci != null) {
                                    columnIndexes.put(k, ci);
                                }
                            }
                        }
                        case OFFSET_INDEX -> {
                            byte[] bytes = toByteArray(buf);
                            org.apache.parquet.format.OffsetIndex thriftOI = Util.readOffsetIndex(new ByteArrayInputStream(bytes));
                            if (thriftOI != null) {
                                OffsetIndex oi = ParquetMetadataConverter.fromParquetOffsetIndex(thriftOI);
                                if (oi != null) {
                                    offsetIndexes.put(k, oi);
                                }
                            }
                        }
                        case DICTIONARY_PAGE, BLOOM_FILTER -> {
                            // Retain the raw buffer for the pre-warm cache. CoalescedRangeReader
                            // delivers slices with position == relativeOffset within the merged range,
                            // not 0. PrefetchedSource.slice() treats offsetInChunk as 0-based, so
                            // normalise here via slice() — same fix as buildPrefetched in
                            // ColumnChunkPrefetcher.
                            preWarmedChunks.put(
                                meta.range().offset(),
                                new ColumnChunkPrefetcher.PrefetchedChunk(meta.range().offset(), meta.range().length(), buf.slice())
                            );
                        }
                    }
                } catch (Exception e) {
                    logger.debug(
                        "Failed to parse [{}] for [{}] in row group [{}]: {}",
                        meta.kind(),
                        meta.col().getPath(),
                        meta.rowGroupIdx(),
                        e.getMessage()
                    );
                }
            }
        } catch (Throwable t) {
            try {
                readRelease.close();
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }

        if (fetchPreWarm) {
            try {
                omittedDictRelease = fetchOmittedDictionaryPages(
                    rowGroups,
                    predicateColumnPaths,
                    dictUseful,
                    dictionaryColumns,
                    rowGroupSurvives,
                    offsetIndexes,
                    preWarmedChunks,
                    storageObject,
                    breaker,
                    ioWatermark,
                    footerBytes,
                    coalescedJoinTimeoutMs
                );
            } catch (Throwable e) {
                try {
                    readRelease.close();
                } catch (Throwable closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
        }

        return new PreloadedRowGroupMetadata(
            columnIndexes,
            offsetIndexes,
            preWarmedChunks,
            reader.getFileMetaData().getSchema(),
            Releasables.wrap(readRelease, omittedDictRelease),
            selectiveBloomResults
        );
    }

    ProbeResult selectiveBloomResult(int rowGroupOrdinal) {
        return selectiveBloomResults == null || rowGroupOrdinal < 0 || rowGroupOrdinal >= selectiveBloomResults.length
            ? ProbeResult.NOT_APPLICABLE
            : selectiveBloomResults[rowGroupOrdinal];
    }

    private static void releaseOrAbandon(StartedCoalescedRead s, @Nullable CoalescedRangeReader.CoalescedRangeResult f, Throwable t) {
        if (f != null) {
            closeFetched(f, t);
        } else if (s != null) {
            try {
                abandonCoalescedRead(s);
            } catch (Throwable cf) {
                t.addSuppressed(cf);
            }
        }
    }

    private record SelectivePlan(int rgIdx, SpeculativeLayout layout, long hash, ByteRange hdr, ByteRange blk, boolean inMeta) {}

    private static List<ByteRange> collectUncoveredSelectiveRanges(
        List<SelectivePlan> selectivePlans,
        List<CoalescedRangeReader.MergedRange> firstMerged,
        List<CoalescedRangeReader.MergedRange> secondMerged
    ) {
        List<ByteRange> selRanges = new ArrayList<>();
        for (int i = 0; i < selectivePlans.size(); i++) {
            SelectivePlan sp = selectivePlans.get(i);
            boolean covered = (isCovered(firstMerged, sp.hdr()) && isCovered(firstMerged, sp.blk()))
                || (isCovered(secondMerged, sp.hdr()) && isCovered(secondMerged, sp.blk()));
            if (covered) {
                selectivePlans.set(i, new SelectivePlan(sp.rgIdx(), sp.layout(), sp.hash(), sp.hdr(), sp.blk(), true));
            } else {
                selRanges.add(sp.hdr());
                selRanges.add(sp.blk());
            }
        }
        return selRanges;
    }

    private static boolean isCovered(List<CoalescedRangeReader.MergedRange> merged, ByteRange r) {
        for (var mr : merged) {
            if (r.offset() >= mr.offset() && r.offset() + r.length() <= mr.offset() + mr.length()) {
                return true;
            }
        }
        return false;
    }

    private static ProbeResult[] probeSelective(
        List<SelectivePlan> plans,
        CoalescedRangeReader.CoalescedRangeResult indexFetched,
        CoalescedRangeReader.CoalescedRangeResult preWarmFetched,
        @Nullable CoalescedRangeReader.CoalescedRangeResult sf,
        int rowGroupCount
    ) {
        ProbeResult[] res = new ProbeResult[rowGroupCount];
        java.util.Arrays.fill(res, ProbeResult.NOT_APPLICABLE);
        var selMap = sf != null ? sf.ranges() : Map.<ByteRange, ByteBuffer>of();
        for (SelectivePlan sp : plans) {
            ByteBuffer hb = sp.inMeta() ? sliceCovered(indexFetched, preWarmFetched, sp.hdr()) : selMap.get(sp.hdr());
            ByteBuffer bb = sp.inMeta() ? sliceCovered(indexFetched, preWarmFetched, sp.blk()) : selMap.get(sp.blk());
            if (hb != null && bb != null) {
                res[sp.rgIdx()] = ParquetBloomProbe.probe(hb, sp.layout(), bb, sp.hash());
            }
        }
        return res;
    }

    @Nullable
    private static ByteBuffer sliceCovered(
        CoalescedRangeReader.CoalescedRangeResult first,
        CoalescedRangeReader.CoalescedRangeResult second,
        ByteRange r
    ) {
        for (var res : List.of(first, second)) {
            for (var mb : res.mergedRanges()) {
                long off = mb.range().offset();
                if (r.offset() >= off && r.offset() + r.length() <= off + mb.range().length()) {
                    ByteBuffer dup = mb.data().duplicate();
                    int rel = dup.position() + (int) (r.offset() - off);
                    dup.position(rel).limit(rel + (int) r.length());
                    return dup.slice();
                }
            }
        }
        return null;
    }

    private enum RangeKind {
        COLUMN_INDEX,
        OFFSET_INDEX,
        DICTIONARY_PAGE,
        BLOOM_FILTER
    }

    private record RangeMeta(CoalescedRangeReader.ByteRange range, int rowGroupIdx, ColumnChunkMetaData col, RangeKind kind) {}

    private static void addRange(
        List<CoalescedRangeReader.ByteRange> ranges,
        List<RangeMeta> rangeMetas,
        long offset,
        long length,
        int rowGroupIdx,
        ColumnChunkMetaData col,
        RangeKind kind
    ) {
        var br = new CoalescedRangeReader.ByteRange(offset, length);
        ranges.add(br);
        rangeMetas.add(new RangeMeta(br, rowGroupIdx, col, kind));
    }

    /**
     * Adds the dictionary page byte range for {@code col} when the Thrift offset is set and
     * precedes {@code getFirstDataPageOffset()}. Omitted offsets ({@code 0}) are handled after
     * OffsetIndex parse via {@link #fetchOmittedDictionaryPages}.
     */
    private static void addDictionaryRange(
        List<CoalescedRangeReader.ByteRange> ranges,
        List<RangeMeta> rangeMetas,
        int rowGroupIdx,
        ColumnChunkMetaData col
    ) {
        CoalescedRangeReader.ByteRange dictRange = ColumnChunkPrefetcher.dictionaryPageRange(col, col.getFirstDataPageOffset());
        if (dictRange != null) {
            addRange(ranges, rangeMetas, dictRange.offset(), dictRange.length(), rowGroupIdx, col, RangeKind.DICTIONARY_PAGE);
        }
    }

    /**
     * {@code true} when {@code mask} is {@code null} (today: preload every row group) or
     * {@code mask[rgIdx]} is {@code true}. A {@code false} bit skips that group's ranges: dictionary
     * or bloom ranges for {@code dictUseful} / {@code bloomUseful}, every range for
     * {@code rowGroupSurvives}.
     */
    private static boolean maskAllows(@Nullable boolean[] mask, int rgIdx) {
        return mask == null || mask[rgIdx];
    }

    /** {@code null} selects every column. An empty set selects none. */
    private static boolean dictionaryColumnSelected(@Nullable List<Set<String>> dictionaryColumns, int rgIdx, String path) {
        if (dictionaryColumns == null) {
            return true;
        }
        Set<String> columns = dictionaryColumns.get(rgIdx);
        return columns != null && columns.contains(path);
    }

    /**
     * Dictionary ranges for predicate columns whose {@code dictionary_page_offset} was omitted.
     * Uses OffsetIndex page 0 as the first data-page bound. Empty when every dictionary was
     * already collected in the first coalesced batch.
     */
    static List<CoalescedRangeReader.ByteRange> omittedDictionaryRanges(
        List<BlockMetaData> rowGroups,
        Set<String> predicateColumnPaths,
        Map<String, OffsetIndex> offsetIndexes,
        Set<Long> alreadyCoveredOffsets
    ) {
        return omittedDictionaryRanges(rowGroups, predicateColumnPaths, null, offsetIndexes, alreadyCoveredOffsets);
    }

    static List<CoalescedRangeReader.ByteRange> omittedDictionaryRanges(
        List<BlockMetaData> rowGroups,
        Set<String> predicateColumnPaths,
        @Nullable boolean[] dictUseful,
        Map<String, OffsetIndex> offsetIndexes,
        Set<Long> alreadyCoveredOffsets
    ) {
        return omittedDictionaryRanges(rowGroups, predicateColumnPaths, dictUseful, null, offsetIndexes, alreadyCoveredOffsets);
    }

    static List<CoalescedRangeReader.ByteRange> omittedDictionaryRanges(
        List<BlockMetaData> rowGroups,
        Set<String> predicateColumnPaths,
        @Nullable boolean[] dictUseful,
        @Nullable List<Set<String>> dictionaryColumns,
        Map<String, OffsetIndex> offsetIndexes,
        Set<Long> alreadyCoveredOffsets
    ) {
        return omittedDictionaryRanges(
            rowGroups,
            predicateColumnPaths,
            dictUseful,
            dictionaryColumns,
            null,
            offsetIndexes,
            alreadyCoveredOffsets
        );
    }

    static List<CoalescedRangeReader.ByteRange> omittedDictionaryRanges(
        List<BlockMetaData> rowGroups,
        Set<String> predicateColumnPaths,
        @Nullable boolean[] dictUseful,
        @Nullable List<Set<String>> dictionaryColumns,
        @Nullable boolean[] rowGroupMask,
        Map<String, OffsetIndex> offsetIndexes,
        Set<Long> alreadyCoveredOffsets
    ) {
        List<CoalescedRangeReader.ByteRange> ranges = new ArrayList<>();
        for (int rgIdx = 0; rgIdx < rowGroups.size(); rgIdx++) {
            if (maskAllows(rowGroupMask, rgIdx) == false || maskAllows(dictUseful, rgIdx) == false) {
                continue;
            }
            for (ColumnChunkMetaData col : rowGroups.get(rgIdx).getColumns()) {
                String path = col.getPath().toDotString();
                if (predicateColumnPaths.contains(path) == false || dictionaryColumnSelected(dictionaryColumns, rgIdx, path) == false) {
                    continue;
                }
                if (col.getDictionaryPageOffset() > 0) {
                    continue;
                }
                OffsetIndex oi = offsetIndexes.get(key(rgIdx, col));
                if (oi == null || oi.getPageCount() <= 0) {
                    continue;
                }
                CoalescedRangeReader.ByteRange dictRange = ColumnChunkPrefetcher.dictionaryPageRange(col, oi.getOffset(0));
                if (dictRange == null || alreadyCoveredOffsets.contains(dictRange.offset())) {
                    continue;
                }
                ranges.add(dictRange);
            }
        }
        return ranges;
    }

    /**
     * Second coalesced fetch for dictionaries that the first batch skipped because
     * {@code dictionary_page_offset} was unset. No-op when {@link #omittedDictionaryRanges}
     * is empty (the common case).
     */
    private static Releasable fetchOmittedDictionaryPages(
        List<BlockMetaData> rowGroups,
        Set<String> predicateColumnPaths,
        @Nullable boolean[] dictUseful,
        @Nullable List<Set<String>> dictionaryColumns,
        @Nullable boolean[] rowGroupMask,
        Map<String, OffsetIndex> offsetIndexes,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        StorageObject storageObject,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long coalescedJoinTimeoutMs
    ) {
        List<CoalescedRangeReader.ByteRange> ranges = omittedDictionaryRanges(
            rowGroups,
            predicateColumnPaths,
            dictUseful,
            dictionaryColumns,
            rowGroupMask,
            offsetIndexes,
            preWarmedChunks.keySet()
        );
        if (ranges.isEmpty()) {
            return () -> {};
        }
        logger.debug("Fetching [{}] omitted-offset dictionary pages after OffsetIndex parse", ranges.size());
        CoalescedRangeReader.CoalescedRangeResult fetchedResult = awaitCoalescedRead(
            storageObject,
            ranges,
            breaker,
            ioWatermark,
            footerBytes,
            coalescedJoinTimeoutMs,
            true
        );
        try {
            for (CoalescedRangeReader.ByteRange range : ranges) {
                ByteBuffer buf = fetchedResult.ranges().get(range);
                if (buf == null) {
                    continue;
                }
                preWarmedChunks.put(range.offset(), new ColumnChunkPrefetcher.PrefetchedChunk(range.offset(), range.length(), buf.slice()));
            }
            return fetchedResult.release();
        } catch (Throwable t) {
            try {
                fetchedResult.release().close();
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }
    }

    /**
     * Adds the bloom filter byte range for {@code col} when one is present and its length is
     * known up front. parquet-mr allows bloom filter length to be omitted from the column chunk
     * metadata; discovering it would require reading the bloom-filter header from the file,
     * which defeats pre-fetching. Those filters are skipped here, and
     * {@code computeSurvivingRowGroups} drops the BLOOMFILTER level so parquet-mr does not
     * issue a synchronous read for them.
     */
    private static void addBloomFilterRange(
        List<CoalescedRangeReader.ByteRange> ranges,
        List<RangeMeta> rangeMetas,
        int rowGroupIdx,
        ColumnChunkMetaData col
    ) {
        long bloomOffset = col.getBloomFilterOffset();
        int bloomLength = col.getBloomFilterLength();
        if (bloomOffset <= 0 || bloomLength <= 0) {
            return;
        }
        addRange(ranges, rangeMetas, bloomOffset, bloomLength, rowGroupIdx, col, RangeKind.BLOOM_FILTER);
    }

    private static byte[] toByteArray(ByteBuffer buf) {
        byte[] bytes = UninitializedArrays.newByteArray(buf.remaining());
        // Use a duplicate so the caller's buffer position is untouched — important for ranges we
        // also keep in the pre-warm cache.
        buf.duplicate().get(bytes);
        return bytes;
    }

    /**
     * Sequential fallback using {@link ParquetFileReader}'s built-in methods. Honors the same
     * column-path and OffsetIndex row-group cap as {@link #preloadCoalesced}. Intentional: a
     * coalesced-preload failure must not silently re-fetch every page index (that used to undo
     * {@code computeIndexColumnPaths} gating, including the full-scan zero-index-GET path).
     *
     * <p>Does not fetch dictionary pages or bloom filters. {@code computeSurvivingRowGroups} then
     * drops those levels because {@code preWarmedChunks} is empty, so the unhappy path cannot
     * reintroduce dict/bloom GETs. Only {@code rowGroupSurvives} is honoured here, so a group
     * STATISTICS already dropped does not get its page indexes read either.
     */
    private static PreloadedRowGroupMetadata preloadSequential(
        ParquetFileReader reader,
        List<BlockMetaData> rowGroups,
        Set<String> columnIndexPaths,
        Set<String> offsetIndexPaths,
        int offsetIndexRowGroupLimit,
        @Nullable boolean[] rowGroupSurvives
    ) {
        Map<String, ColumnIndex> columnIndexes = new HashMap<>();
        Map<String, OffsetIndex> offsetIndexes = new HashMap<>();

        for (int rgIdx = 0; rgIdx < rowGroups.size(); rgIdx++) {
            if (maskAllows(rowGroupSurvives, rgIdx) == false) {
                continue;
            }
            BlockMetaData block = rowGroups.get(rgIdx);
            for (ColumnChunkMetaData col : block.getColumns()) {
                String path = col.getPath().toDotString();
                String k = key(rgIdx, col);
                if (columnIndexPaths == null || columnIndexPaths.contains(path)) {
                    try {
                        ColumnIndex ci = reader.readColumnIndex(col);
                        if (ci != null) {
                            columnIndexes.put(k, ci);
                        }
                    } catch (IOException e) {
                        logger.debug("Failed to read column index for [{}] in row group [{}]: {}", col.getPath(), rgIdx, e.getMessage());
                    }
                }
                if (rgIdx < offsetIndexRowGroupLimit && (offsetIndexPaths == null || offsetIndexPaths.contains(path))) {
                    try {
                        OffsetIndex oi = reader.readOffsetIndex(col);
                        if (oi != null) {
                            offsetIndexes.put(k, oi);
                        }
                    } catch (IOException e) {
                        logger.debug("Failed to read offset index for [{}] in row group [{}]: {}", col.getPath(), rgIdx, e.getMessage());
                    }
                }
            }
        }

        return new PreloadedRowGroupMetadata(columnIndexes, offsetIndexes, reader.getFileMetaData().getSchema());
    }

    /**
     * Returns the file-level Parquet schema captured at preload time. Never null; for empty
     * metadata (no row groups, or {@link #empty()}) this is a fields-free {@link MessageType}.
     */
    MessageType schema() {
        return schema;
    }

    private ColumnPath resolveColumnPath(String columnPath) {
        String[] resolved = ExpansionPlan.findColumn(schema, columnPath);
        return resolved != null ? ColumnPath.get(resolved) : ColumnPath.fromDotString(columnPath);
    }

    ColumnIndex getColumnIndex(int rowGroupOrdinal, String columnPath) {
        ColumnIndex exact = columnIndexes.get(key(rowGroupOrdinal, ColumnPath.get(columnPath)));
        if (exact != null || columnPath.indexOf('.') < 0 || schema.containsField(columnPath)) {
            return exact;
        }
        return columnIndexes.get(key(rowGroupOrdinal, resolveColumnPath(columnPath)));
    }

    ColumnIndex getColumnIndex(int rowGroupOrdinal, ColumnPath columnPath) {
        return columnIndexes.get(key(rowGroupOrdinal, columnPath));
    }

    OffsetIndex getOffsetIndex(int rowGroupOrdinal, String columnPath) {
        OffsetIndex exact = offsetIndexes.get(key(rowGroupOrdinal, ColumnPath.get(columnPath)));
        if (exact != null || columnPath.indexOf('.') < 0 || schema.containsField(columnPath)) {
            return exact;
        }
        return offsetIndexes.get(key(rowGroupOrdinal, resolveColumnPath(columnPath)));
    }

    OffsetIndex getOffsetIndex(int rowGroupOrdinal, ColumnPath columnPath) {
        return offsetIndexes.get(key(rowGroupOrdinal, columnPath));
    }

    boolean hasColumnIndexes() {
        return columnIndexes.isEmpty() == false;
    }

    boolean hasOffsetIndexes() {
        return offsetIndexes.isEmpty() == false;
    }

    /**
     * Returns the pre-warmed dictionary-page and bloom-filter byte chunks, keyed by file offset.
     * The map is empty when no predicate columns were supplied to {@link #preload} or when batch
     * fetching was not possible. Callers should pass the map to
     * {@link ParquetStorageObjectAdapter#installPreWarmedChunks} so subsequent reads issued by
     * parquet-mr's {@code RowGroupFilter} can be served from memory.
     *
     * <p>The returned map is an unmodifiable view of the live map. {@link #releaseRawBuffers()}
     * clears it. Callers (the adapter) must drop the reference via
     * {@link ParquetStorageObjectAdapter#installPreWarmedChunks}{@code (null)} before that
     * release; they must not treat the view as an immortal snapshot.
     */
    NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks() {
        return Collections.unmodifiableNavigableMap(preWarmedChunks);
    }

    static String key(int rowGroupOrdinal, ColumnPath path) {
        String[] segments = path.toArray();
        if (segments.length == 1) {
            return rowGroupOrdinal + ":" + segments[0];
        }
        StringBuilder sb = new StringBuilder();
        sb.append(rowGroupOrdinal).append('\0');
        for (String segment : segments) {
            sb.append(segment.length()).append(':').append(segment);
        }
        return sb.toString();
    }

    static String key(int rowGroupOrdinal, ColumnChunkMetaData column) {
        return key(rowGroupOrdinal, column.getPath());
    }

    private static CoalescedRangeReader.CoalescedRangeResult awaitCoalescedRead(
        StorageObject storageObject,
        List<CoalescedRangeReader.ByteRange> ranges,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        long timeoutMs,
        boolean boundWasteToUseful
    ) {
        return awaitStartedCoalescedRead(
            startCoalescedRead(storageObject, ranges, breaker, ioWatermark, footerBytes, boundWasteToUseful, null),
            timeoutMs
        );
    }

    private record StartedCoalescedRead(CompletableFuture<CoalescedRangeReader.CoalescedRangeResult> future, Releasable cancel) {}

    /**
     * Dispatches a coalesced read. The listener releases a late result when the future
     * already completed or was cancelled — otherwise the GET that finished after abandon
     * would leave its {@code forceAdd} on the node budget.
     */
    private static StartedCoalescedRead startCoalescedRead(
        StorageObject storageObject,
        List<CoalescedRangeReader.ByteRange> ranges,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        boolean boundWasteToUseful
    ) {
        return startCoalescedRead(storageObject, ranges, breaker, ioWatermark, footerBytes, boundWasteToUseful, null);
    }

    private static StartedCoalescedRead startCoalescedRead(
        StorageObject storageObject,
        List<CoalescedRangeReader.ByteRange> ranges,
        CircuitBreaker breaker,
        @Nullable ParquetIoWatermark ioWatermark,
        @Nullable FooterByteCache footerBytes,
        boolean boundWasteToUseful,
        @Nullable ParquetIoWatermark.AdmitHold admitHold
    ) {
        if (ranges.isEmpty()) {
            return new StartedCoalescedRead(CompletableFuture.completedFuture(CoalescedRangeReader.CoalescedRangeResult.empty()), () -> {});
        }
        if (InlineCompletionDrain.draining()) {
            throw new ElasticsearchTimeoutException("awaitCoalesced from a grant continuation; the nested ticket is not done yet");
        }
        CompletableFuture<CoalescedRangeReader.CoalescedRangeResult> future = new CompletableFuture<>();
        Releasable cancel = () -> {};
        try {
            cancel = CoalescedRangeReader.readCoalesced(
                storageObject,
                ranges,
                CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
                breaker,
                ioWatermark,
                admitHold,
                footerBytes,
                boundWasteToUseful,
                Runnable::run,
                new ActionListener<>() {
                    @Override
                    public void onResponse(CoalescedRangeReader.CoalescedRangeResult result) {
                        if (future.complete(result) == false) {
                            result.release().close();
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        future.completeExceptionally(e);
                    }
                }
            );
        } catch (Throwable t) {
            abandonCoalescedRead(new StartedCoalescedRead(future, cancel));
            throw t;
        }
        return new StartedCoalescedRead(future, cancel);
    }

    private static CoalescedRangeReader.CoalescedRangeResult awaitStartedCoalescedRead(StartedCoalescedRead started, long timeoutMs) {
        try {
            return awaitCoalesced(started.future(), timeoutMs);
        } catch (Throwable t) {
            abandonCoalescedRead(started);
            throw t;
        }
    }

    private static CoalescedRangeReader.CoalescedRangeResult awaitCoalescedCancellable(StartedCoalescedRead started, long timeoutMs) {
        try {
            if (InlineCompletionDrain.draining()) {
                throw new ElasticsearchTimeoutException("awaitCoalesced from a grant continuation; the nested ticket is not done yet");
            }
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            while (true) {
                if (StorageRetryCancellation.isCancelled()) {
                    throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                }
                long remainingMs = remainingMs(deadlineNanos);
                long waitMs = remainingMs <= 0L ? 0L : Math.min(50L, remainingMs);
                try {
                    return started.future().get(waitMs, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    if (remainingMs <= 0L) {
                        throw new ElasticsearchTimeoutException(
                            "timed out after [{}]ms waiting for coalesced parquet metadata",
                            e,
                            timeoutMs
                        );
                    }
                    // loop to re-check ambient cancellation and overall deadline
                } catch (CancellationException e) {
                    throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new TaskCancelledException(StorageRetryCancellation.CANCELLED_MESSAGE);
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause() == null ? e : e.getCause();
                    if (cause instanceof RuntimeException runtime) {
                        throw runtime;
                    }
                    throw new ElasticsearchException("coalesced parquet metadata failed", cause);
                }
            }
        } catch (Throwable t) {
            abandonCoalescedRead(started);
            throw t;
        }
    }

    private static void abandonCoalescedRead(StartedCoalescedRead started) {
        FutureUtils.cancel(started.future());
        try {
            Releasables.close(started.cancel());
        } finally {
            CoalescedRangeReader.CoalescedRangeResult late = peekCompletedResult(started.future());
            if (late != null) {
                late.release().close();
            }
        }
    }

    private static CoalescedRangeReader.CoalescedRangeResult peekCompletedResult(
        CompletableFuture<CoalescedRangeReader.CoalescedRangeResult> future
    ) {
        try {
            return future.getNow(null);
        } catch (CompletionException | CancellationException e) {
            return null;
        }
    }

    private static long remainingMs(long deadlineNanos) {
        return Math.max(0L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
    }

    /**
     * First needed offset to last needed end across {@code ranges}. Empty input is 0.
     */
    static long neededSpan(List<CoalescedRangeReader.ByteRange> ranges) {
        long first = Long.MAX_VALUE;
        long lastEnd = Long.MIN_VALUE;
        for (CoalescedRangeReader.ByteRange range : ranges) {
            first = Math.min(first, range.offset());
            lastEnd = Math.max(lastEnd, range.offset() + range.length());
        }
        return lastEnd > first ? lastEnd - first : 0L;
    }

    /**
     * Look-ahead admit for one covering GET. Null when the 64 KiB floor already applies,
     * there is no pre-warm to justify a new reservation, the span exceeds {@code allowance},
     * or the budget refuses. Bytes charged are the heap footprint, not the raw span.
     */
    @Nullable
    static ParquetIoWatermark.AdmitHold tryAdmitSingleBatch(
        @Nullable ParquetIoWatermark ioWatermark,
        long span,
        long allowance,
        boolean hasPreWarmRanges
    ) {
        if (ioWatermark == null || hasPreWarmRanges == false) {
            return null;
        }
        if (span <= ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES || span > allowance) {
            return null;
        }
        return ioWatermark.tryAdmit(HeapFootprint.byteArrayBytes(span));
    }

    private static void closeFetched(@Nullable CoalescedRangeReader.CoalescedRangeResult result, Throwable dropFailure) {
        if (result == null) {
            return;
        }
        try {
            result.release().close();
        } catch (Throwable e) {
            if (e != dropFailure) {
                dropFailure.addSuppressed(e);
            }
        }
    }

    /**
     * Power-of-two single-GET allowance from the free node budget, clamped to
     * [{@link ParquetFormatReader#FOOTER_TAIL_PREFETCH_BYTES}, {@link CoalescedRangeReader#DEFAULT_MAX_COALESCE_GAP}].
     * A queued waiter forces the floor so look-ahead cannot jump the FIFO.
     */
    static long singleBatchAllowance(@Nullable ParquetIoWatermark ioWatermark, int externalIoThreads) {
        long floor = ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES;
        long ceiling = CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP;
        if (ioWatermark == null || ioWatermark.waiterCount() > 0 || externalIoThreads <= 0) {
            return floor;
        }
        long share = Math.max(0L, ioWatermark.limit() - ioWatermark.used()) / externalIoThreads;
        return Math.min(ceiling, Math.max(floor, Long.highestOneBit(share)));
    }

    static <T> T awaitCoalesced(PlainActionFuture<T> future, long timeoutMs) {
        if (InlineCompletionDrain.draining()) {
            throw new ElasticsearchTimeoutException("awaitCoalesced from a grant continuation; the nested ticket is not done yet");
        }
        try {
            return future.actionGet(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (ElasticsearchTimeoutException e) {
            throw new ElasticsearchTimeoutException("timed out after [{}]ms waiting for coalesced parquet metadata", e, timeoutMs);
        }
    }

    static <T> T awaitCoalesced(CompletableFuture<T> future, long timeoutMs) {
        if (InlineCompletionDrain.draining()) {
            throw new ElasticsearchTimeoutException("awaitCoalesced from a grant continuation; the nested ticket is not done yet");
        }
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new ElasticsearchTimeoutException("timed out after [{}]ms waiting for coalesced parquet metadata", e, timeoutMs);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new ElasticsearchException("coalesced parquet metadata failed", cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ElasticsearchException("interrupted waiting for coalesced parquet metadata", e);
        }
    }
}
