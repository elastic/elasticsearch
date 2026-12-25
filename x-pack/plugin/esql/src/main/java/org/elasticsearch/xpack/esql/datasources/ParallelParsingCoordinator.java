/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.cache.StripeStatsStaging;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Coordinates parallel parsing of a single file by splitting it into byte-range
 * segments and dispatching each segment to a parser thread. Pages are emitted to the
 * consumer in completion (as-ready) order, not segment order: any segment whose pages
 * are ready drains immediately, so a fully-parsed later segment never waits behind a
 * slower earlier one.
 * <p>
 * Inspired by ClickHouse's {@code ParallelParsingInputFormat}. The approach:
 * <ol>
 *   <li>A segmentator divides the file into N byte-range segments at record boundaries</li>
 *   <li>Each segment is parsed independently on a separate executor thread</li>
 *   <li>The coordinator yields pages as they become ready via a {@link CloseableIterator}</li>
 * </ol>
 * <p>
 * <b>Row ordering.</b> Cross-segment row order is intentionally <em>not</em> preserved:
 * an external scan has no row-order guarantee absent an explicit {@code SORT}, and the
 * read schema is bound up-front (see {@link #parallelRead}) so segment 0 has no obligation
 * to emit first. Holding pages back to reconstruct segment order is what created the bug
 * this design fixes: a parsed-but-not-yet-emitted segment kept its object-store socket open
 * and idle until the in-order cursor reached it; on S3 that idle socket exceeds the server
 * idle timeout and is reset, surfacing as an HTTP 500. Emitting as-ready lets each segment's
 * socket close as soon as its pages are consumed.
 * <p>
 * This coordinator only works with {@link SegmentableFormatReader} implementations
 * (line-oriented formats like CSV and NDJSON). Columnar formats have their own
 * row-group-level parallelism.
 */
public final class ParallelParsingCoordinator {

    private static final Logger logger = LogManager.getLogger(ParallelParsingCoordinator.class);

    /**
     * Fallback per-file cap on concurrently-open segment streams, used by overloads that don't resolve the
     * {@code external_max_concurrent_open_segments} pragma (tests and internal callers). Sourced from the single
     * source of truth {@link SourceOperatorContext#DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS}.
     */
    static final int DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS = SourceOperatorContext.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS;

    private ParallelParsingCoordinator() {}

    /**
     * Creates a parallel-parsing iterator over a single storage object.
     * <p>
     * The file is divided into {@code parallelism} segments at record boundaries.
     * Each segment is parsed independently and pages are yielded as they become ready
     * (completion order, not segment order). If the file is too small for meaningful
     * parallelism (below the reader's {@link SegmentableFormatReader#minimumSegmentSize()}
     * per segment), falls back to single-threaded reading.
     *
     * @param reader            the segmentable format reader
     * @param storageObject     the file to read
     * @param projectedColumns  columns to project
     * @param batchSize         rows per page
     * @param parallelism       number of parallel parser threads
     * @param executor          executor for parser threads
     * @return an iterator that yields pages as they become ready (cross-segment row order not preserved)
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor
    ) throws IOException {
        return parallelRead(reader, storageObject, projectedColumns, batchSize, parallelism, executor, null, false, true, null, 0L);
    }

    /**
     * Creates a parallel-parsing iterator with an explicit error policy.
     *
     * @param errorPolicy error handling policy for per-segment parsing, or {@code null} for defaults
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy
    ) throws IOException {
        return parallelRead(reader, storageObject, projectedColumns, batchSize, parallelism, executor, errorPolicy, false, true, null, 0L);
    }

    /**
     * Convenience overload that forwards {@code splitIncludesFileLeader=true}. This assumes the
     * storage object includes the file's leading bytes (header row). For non-leading macro-splits,
     * use the nine-argument overload with explicit {@code splitIncludesFileLeader=false}.
     *
     * @param splitStartsAtRecordBoundary when {@code true}, {@code storageObject} is a byte range that already begins
     *                                     on a record boundary (e.g. newline-aligned macro {@link FileSplit});
     *                                     single-threaded fallback reads must set {@link FormatReadContext#recordAligned()}.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            true,
            null,
            0L
        );
    }

    /**
     * @param splitStartsAtRecordBoundary when {@code true}, {@code storageObject} is a byte range that already begins
     *                                     on a record boundary (e.g. newline-aligned macro {@link FileSplit});
     *                                     single-threaded fallback reads must set {@link FormatReadContext#recordAligned()}.
     * @param splitIncludesFileLeader     whether this split contains the file-leading bytes (and therefore file header for
     *                                     header-bearing formats). For whole-file reads this is {@code true}; for
     *                                     non-leading macro-splits this is {@code false}.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            null,
            0L
        );
    }

    /**
     * Forwards to the full-control overload with the {@link #DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS
     * default} open-segment cap and {@code captureSink=null} (text-format readers' close hooks
     * then publish into whatever {@link ExternalStatsCapture} sink — if any — happens to be bound
     * on the calling thread). Callers that resolve the {@code external_max_concurrent_open_segments} pragma
     * or care about cross-thread stats capture use the 12-arg overload.
     *
     * @param readSchema     planner-bound read schema, or {@code null} for per-file inference
     * @param baseFileOffset file-global byte offset of {@code storageObject}'s first byte (i.e. the macro
     *                       split's {@code FileSplit.offset()}). {@code 0} for whole-file reads. Added to each
     *                       segment's split-relative offset so readers emit file-global, split-invariant
     *                       record positions on the {@code _rowPosition} channel.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        long baseFileOffset
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            baseFileOffset,
            DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            // No stripe addressing on this convenience path (stripeSize == -1), so file-final is moot;
            // conservatively false preserves the prior never-file-final-for-macro-splits behavior.
            false
        );
    }

    /**
     * Convenience overload that adds the {@code external_max_concurrent_open_segments} cap without per-chunk
     * source-stats capture (equivalent to passing {@code captureSink == null}).
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        int maxConcurrentOpenSegments
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            maxConcurrentOpenSegments,
            null
        );
    }

    /**
     * Full-control overload that takes both the {@code external_max_concurrent_open_segments} cap and an
     * explicit {@code captureSink} for per-chunk source-stats contributions.
     * <p>
     * {@code maxConcurrentOpenSegments} is the per-file limit on byte-range segments whose read
     * streams are open at once. A sliding window dispatches at most {@code maxConcurrentOpenSegments}
     * segments at a time; each completion opens the next. This caps the open-stream / buffer count
     * independent of file count and length. See {@link AsReadyParallelIterator}.
     * <p>
     * Each segment is parsed on a worker thread; the worker binds {@code captureSink} around the
     * per-segment {@link CloseableIterator#close()} so text-format readers' close hooks publish their
     * {@code _stats.*} contribution into the same sink the consumer-thread wrapper sees. Pass
     * {@code null} when no capture is desired (tests, benchmarks).
     *
     * @param maxConcurrentOpenSegments per-file cap on concurrently-open segment streams (>= 1)
     * @param captureSink               consumer-owned per-file stats sink to bind on each parser
     *                                  worker, or {@code null} to disable capture
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        int maxConcurrentOpenSegments,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            0L,
            maxConcurrentOpenSegments,
            captureSink,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            // No stripe addressing on this convenience path (stripeSize == -1), so file-final is moot.
            false
        );
    }

    /**
     * Full-control overload that also takes the {@code external_max_record_size} cap used by record splitters,
     * the file-global byte base offset, and the canonical-stripe grid for per-stripe stats attribution
     * ({@code <= 0} disables; pure overlay).
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        long baseFileOffset,
        int maxConcurrentOpenSegments,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        int maxRecordBytes,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        boolean splitIsFileFinal
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            baseFileOffset,
            maxConcurrentOpenSegments,
            captureSink,
            maxRecordBytes,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            splitIsFileFinal,
            ExternalSourceMetrics.NOOP
        );
    }

    /**
     * As the {@code captureSink}+{@code maxRecordBytes} overload, plus a node telemetry sink used to record a
     * {@code reader.pool.rejected} event when a parser-segment submission is rejected (executor saturated /
     * shutting down). Pass {@link ExternalSourceMetrics#NOOP} to disable (all narrower overloads do).
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        long baseFileOffset,
        int maxConcurrentOpenSegments,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        int maxRecordBytes,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        boolean splitIsFileFinal,
        ExternalSourceMetrics metrics
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            baseFileOffset,
            maxConcurrentOpenSegments,
            captureSink,
            maxRecordBytes,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            splitIsFileFinal,
            metrics,
            null,
            ExternalReadCounters.NOOP,
            null,
            null
        );
    }

    /**
     * As the {@code metrics} overload, plus a relay for client-visible lenient-policy warnings raised
     * while parsing a segment (see {@link SkipWarnings}). Segment parsing runs on {@code executor}
     * worker threads, so a direct {@link org.elasticsearch.common.logging.HeaderWarning} call there
     * would attach to the wrong thread's response headers and be dropped; production passes
     * {@code AsyncExternalSourceBuffer::recordInformationalWarning} so the operator can re-emit it on
     * the driver thread without flipping the response's {@code is_partial} flag (these are per-record
     * skip/null-fill warnings, not a truncation of the whole read — see
     * {@code AsyncExternalSourceBuffer#recordWarning} for that case). Pass {@code null} to fall back to
     * a direct {@code HeaderWarning} call on the parsing thread (tests, benchmarks).
     * {@code stop} is checked before each segment open; {@code null} never stops early.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        long baseFileOffset,
        int maxConcurrentOpenSegments,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        int maxRecordBytes,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        boolean splitIsFileFinal,
        ExternalSourceMetrics metrics,
        @Nullable Consumer<String> warningSink,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BooleanSupplier stop
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            baseFileOffset,
            maxConcurrentOpenSegments,
            captureSink,
            maxRecordBytes,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            splitIsFileFinal,
            metrics,
            warningSink,
            readCounters,
            formatCounters,
            stop,
            null
        );
    }

    /**
     * As the {@code stop} overload, plus the file's header columns, read once per file by the caller. Pass {@code null}
     * to have them read here, from the leader segment, and handed to every segment of a storage object that starts at the
     * file's first byte; one that does not has no header to read, so it must be handed them.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        long baseFileOffset,
        int maxConcurrentOpenSegments,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        int maxRecordBytes,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        boolean splitIsFileFinal,
        ExternalSourceMetrics metrics,
        @Nullable Consumer<String> warningSink,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BooleanSupplier stop,
        @Nullable List<String> fileHeaderColumns
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            splitStartsAtRecordBoundary,
            splitIncludesFileLeader,
            readSchema,
            baseFileOffset,
            maxConcurrentOpenSegments,
            captureSink,
            maxRecordBytes,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            splitIsFileFinal,
            metrics,
            warningSink,
            readCounters,
            formatCounters,
            stop,
            fileHeaderColumns,
            AsReadyParallelIterator.DEFAULT_CONSUMER_FALLBACK_WAIT_MS,
            AsReadyParallelIterator.DEFAULT_PRODUCER_FALLBACK_WAIT_MS
        );
    }

    private static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        boolean splitStartsAtRecordBoundary,
        boolean splitIncludesFileLeader,
        List<DatasetField> readSchema,
        long baseFileOffset,
        int maxConcurrentOpenSegments,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        int maxRecordBytes,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        boolean splitIsFileFinal,
        ExternalSourceMetrics metrics,
        @Nullable Consumer<String> warningSink,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BooleanSupplier stop,
        @Nullable List<String> fileHeaderColumns,
        long consumerFallbackWaitMs,
        long producerFallbackWaitMs
    ) throws IOException {
        long fileLength = storageObject.length();
        long minSegment = reader.minimumSegmentSize();

        // COUNT(*) and similar: projectedColumns is empty while rows still need structural validation
        // against the file width. The coordinator pin is already physical file width; bind it in
        // memory and skip execution metadata() (an unranged GET from byte 0). Null/empty pin
        // (mixed-version coordinators; FileSplit collapse) still infers from the file. Non-leading
        // macro-splits must not rebind via metadata: the split-local first row is data, not header.
        SegmentableFormatReader parallelReader = reader;
        if (projectedColumns != null && projectedColumns.isEmpty() && splitIncludesFileLeader) {
            if (readSchema != null && readSchema.isEmpty() == false) {
                parallelReader = (SegmentableFormatReader) parallelReader.withSchema(readSchema);
            } else {
                var meta = parallelReader.metadata(storageObject);
                if (meta != null && meta.schema() != null && meta.schema().isEmpty() == false) {
                    parallelReader = (SegmentableFormatReader) parallelReader.withSchema(meta.schema());
                }
            }
        }

        boolean transferred = false;
        try {
            ErrorPolicy effectivePolicy = errorPolicy != null ? errorPolicy : ErrorPolicy.STRICT;
            // Empty list would read as "0-column schema"; pass null through.
            FormatReadContext baseCtx = FormatReadContext.builder()
                .projectedColumns(projectedColumns)
                .batchSize(batchSize)
                .errorPolicy(effectivePolicy)
                .firstSplit(splitIncludesFileLeader)
                // lastSplit is deliberately left to the builder default (true) and not set from splitIsFileFinal.
                // This context is used two ways: as the single-threaded fallback below, which reads the whole
                // storage object and so genuinely owns its trailing bytes, and as the base for per-segment
                // contexts, which each set lastSplit themselves from their segment index. Setting it here from
                // splitIsFileFinal breaks the first use, because the convenience overloads that assume a
                // whole-file read (splitIncludesFileLeader=true) do not make the matching claim about the
                // file's end. Reconciling those defaults is worth doing on its own, not as a side effect.
                .recordAligned(splitStartsAtRecordBoundary)
                .readSchema(readSchema)
                .fileHeaderColumns(fileHeaderColumns)
                .splitStartByte(baseFileOffset)
                .maxRecordBytes(maxRecordBytes)
                // Single-segment fallback reads this whole storage object in one shot, so its trailing stripe is
                // file-final exactly when this macro-split is the file's final split (splitIsFileFinal). A mid-file
                // macro-split is never file-final — a later split supplies the terminal stripe.
                .stats(baseFileOffset, statsStripeSize, splitIsFileFinal)
                .statsColumnScope(statsColumnScope)
                .statsMaxExtremumBytes(statsMaxExtremumBytes)
                .informationalWarningSink(warningSink)
                .readCounters(formatCounters)
                .build();
            if (parallelism <= 1 || fileLength < minSegment * 2) {
                CloseableIterator<Page> pages = FormatReaders.releasing(
                    parallelReader.read(storageObject, baseCtx),
                    reader,
                    parallelReader
                );
                transferred = true;
                return pages;
            }

            List<long[]> segments = computeSegments(parallelReader, storageObject, fileLength, parallelism, minSegment, maxRecordBytes);

            if (segments.size() <= 1) {
                CloseableIterator<Page> pages = FormatReaders.releasing(
                    parallelReader.read(storageObject, baseCtx),
                    reader,
                    parallelReader
                );
                transferred = true;
                return pages;
            }
            // Segments 1..N cannot see the header line, and segment 0 reads it as it steps over it. With no pinned
            // schema they bind against the schema inferred from that same header and need nothing.
            List<String> segmentHeaderColumns = fileHeaderColumns;
            // An empty pin infers from the file (the read context normalises it to none), so it needs nothing either.
            if (splitIncludesFileLeader && readSchema != null && readSchema.isEmpty() == false && parallelReader.readsHeaderLine()) {
                // The header sits at the front of the leader segment, so a ranged read of that segment finds it without an
                // unranged GET from byte 0. Finding none there (a skip_rows or comment run longer than the segment), or a
                // header the segment's end cut short, means the header does not end inside segment 0. Only segment 0 steps
                // over the leading rows and the header, so a later segment would emit them as data: read single-shot. Columns
                // handed in name the file but say nothing about where its header ends, so the probe runs for them too.
                long[] leader = segments.get(0);
                HeaderPrefixProbe leaderRange = new HeaderPrefixProbe(storageObject, leader[0], leader[1]);
                List<String> leaderColumns = parallelReader.fileHeaderColumns(leaderRange);
                if (leaderColumns != null && (leaderColumns.isEmpty() || leaderRange.reachedEnd())) {
                    CloseableIterator<Page> pages = FormatReaders.releasing(
                        parallelReader.read(storageObject, baseCtx),
                        reader,
                        parallelReader
                    );
                    transferred = true;
                    return pages;
                }
                if (segmentHeaderColumns == null) {
                    segmentHeaderColumns = leaderColumns;
                }
            }

            AsReadyParallelIterator iterator = new AsReadyParallelIterator(
                parallelReader,
                storageObject,
                projectedColumns,
                batchSize,
                segments,
                executor,
                parallelism,
                maxConcurrentOpenSegments,
                effectivePolicy,
                splitIncludesFileLeader,
                readSchema,
                baseFileOffset,
                captureSink,
                maxRecordBytes,
                statsStripeSize,
                statsColumnScope,
                statsMaxExtremumBytes,
                splitIsFileFinal,
                metrics,
                warningSink,
                readCounters,
                formatCounters,
                stop,
                segmentHeaderColumns,
                consumerFallbackWaitMs,
                producerFallbackWaitMs
            );
            // Fully constructed and published before any worker is dispatched — see AsReadyParallelIterator#start.
            iterator.start();
            CloseableIterator<Page> pages = FormatReaders.releasing(iterator, reader, parallelReader);
            transferred = true;
            return pages;
        } finally {
            if (transferred == false) {
                FormatReaders.closeDistinctFrom(parallelReader, reader);
            }
        }
    }

    /**
     * Test helper: default policy/schema/stats with an explicit open-segment window and optional stop.
     */
    static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        int maxConcurrentOpenSegments,
        @Nullable BooleanSupplier stop
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            null,
            false,
            true,
            null,
            0L,
            maxConcurrentOpenSegments,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            false,
            ExternalSourceMetrics.NOOP,
            null,
            ExternalReadCounters.NOOP,
            null,
            stop
        );
    }

    /**
     * Test helper: default policy/schema/stats with explicit per-instance fallback wait timeouts for
     * {@link AsReadyParallelIterator}'s condition waits so signal-wake tests can set a large fallback.
     */
    static CloseableIterator<Page> parallelReadWithFallbackTimeoutsForTesting(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        long consumerFallbackWaitMs,
        long producerFallbackWaitMs
    ) throws IOException {
        return parallelRead(
            reader,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            null,
            false,
            true,
            null,
            0L,
            parallelism,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            false,
            ExternalSourceMetrics.NOOP,
            null,
            ExternalReadCounters.NOOP,
            null,
            null,
            null,
            consumerFallbackWaitMs,
            producerFallbackWaitMs
        );
    }

    /**
     * Computes byte-range segments for the file by probing record boundaries.
     * Each segment is a {@code [offset, length]} pair. The first segment starts
     * at offset 0; subsequent segments start at the record boundary found after
     * the nominal split point.
     */
    public static List<long[]> computeSegments(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        long fileLength,
        int parallelism,
        long minSegment
    ) throws IOException {
        return computeSegments(
            reader,
            storageObject,
            fileLength,
            parallelism,
            minSegment,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );
    }

    /**
     * Computes byte-range segments using a splitter capped by {@code maxRecordBytes}.
     */
    public static List<long[]> computeSegments(
        SegmentableFormatReader reader,
        StorageObject storageObject,
        long fileLength,
        int parallelism,
        long minSegment,
        int maxRecordBytes
    ) throws IOException {
        long nominalSize = fileLength / parallelism;
        if (nominalSize < minSegment) {
            nominalSize = minSegment;
        }

        RecordSplitter splitter = reader.recordSplitter(maxRecordBytes);
        boolean strided = splitter.supportsStridedProbing();
        boolean proven = splitter.supportsProvenProbing();
        // Strided segmentation probes record boundaries at arbitrary mid-file offsets, which is only correct
        // when a raw newline is unambiguously a record terminator. A non-strided splitter (quoted/escaped
        // CSV/TSV) can still be segmented when it supports proven probing: a macro-split range starts at a proven
        // record boundary, so exactCursor seeds at the range start (offset 0). A splitter that is neither must
        // have been routed to the whole-file sequential path upstream; if one reaches here the routing is broken,
        // so fail loud rather than produce wrong segments.
        if (strided == false && proven == false) {
            throw new IllegalStateException(
                "record splitter ["
                    + splitter.getClass().getName()
                    + "] supports neither strided nor proven probing and cannot be segmented"
            );
        }
        // Both walks are sequential, so either resolves every boundary in one call. Segmentation runs on the
        // thread that already carries the read's StorageRetryCancellation scope. The walks read that scope
        // through StorageRetryCancellation::isCancelled; they do not install a nested one, which would
        // replace the read's live signal. A probe parked in retry/throttle backoff still sees the same
        // signal through the ambient scope. The cancel reason names this read, not split discovery: the probe
        // is shared with planning and does not know which phase called it.
        List<Long> boundaries;
        if (strided) {
            // The offsets of a nominal-size grid, resumed from each boundary rather than walked blind. Both
            // walks read the split at most once, but a blind grid buys that by capping every window at the
            // stride, which is also a ceiling on the records it can resolve: a file whose records outgrow a
            // segment would be cut into far fewer pieces than its offsets asked for, and one whose record width
            // divides the stride would not be cut at all. Resuming gets the same bound from the offsets being
            // monotonic, so its probes can open the record cap instead. The concurrency a blind grid's
            // independent offsets allow is no loss here: these probes run on the calling thread either way.
            boundaries = RecordBoundaryProbe.advancingBoundaries(
                splitter,
                storageObject,
                fileLength,
                nominalSize,
                minSegment,
                maxRecordBytes,
                StorageRetryCancellation::isCancelled,
                RecordBoundaryProbe.READ_CANCELLED_MESSAGE
            );
        } else {
            boundaries = RecordBoundaryProbe.provenBoundaries(
                splitter,
                storageObject,
                fileLength,
                nominalSize,
                minSegment,
                StorageRetryCancellation::isCancelled,
                RecordBoundaryProbe.READ_CANCELLED_MESSAGE
            ).boundaries();
        }

        List<long[]> segments = new ArrayList<>(boundaries.size());
        for (int i = 0; i < boundaries.size(); i++) {
            long start = boundaries.get(i);
            long end = (i + 1 < boundaries.size()) ? boundaries.get(i + 1) : fileLength;
            segments.add(new long[] { start, end - start });
        }
        return segments;
    }

    /**
     * Iterator that dispatches segment parsing to an executor and yields pages to the consumer
     * as they become ready — in completion order, not segment order. Cross-segment row order is
     * intentionally not preserved (external scans carry no order guarantee absent an explicit
     * {@code SORT}); see the class-level Javadoc on {@link ParallelParsingCoordinator}.
     * <p>
     * Parser threads push pages into a single shared bounded queue. The consumer thread (the driver
     * calling {@code next()}) drains that one queue. A segment's object-store stream therefore closes
     * as soon as its pages are consumed, rather than waiting for an in-order cursor to reach it — which
     * is what let an idle socket sit open long enough to be reset by the server.
     * <p>
     * A sliding window still bounds the number of segment streams open at once
     * ({@code maxConcurrentSegments}): {@link #start()} dispatches the first window and each
     * completing segment, in {@link #parseSegment}'s finally, submits the one {@code maxConcurrentSegments}
     * positions ahead.
     */
    private static final class AsReadyParallelIterator implements CloseableIterator<Page> {

        private static final long CLOSE_TIMEOUT_SECONDS = 60;
        static final long DEFAULT_CONSUMER_FALLBACK_WAIT_MS = 200L;
        static final long DEFAULT_PRODUCER_FALLBACK_WAIT_MS = 500L;
        /**
         * Per-open-segment page budget. Before this rewrite each open segment had its own 16-deep page queue;
         * the single shared queue keeps the same per-segment depth so the total buffered pages stay roughly
         * {@code maxConcurrentSegments * PAGES_PER_OPEN_SEGMENT}, preserving the same backpressure.
         */
        private static final int PAGES_PER_OPEN_SEGMENT = 16;
        private final SegmentableFormatReader reader;
        private final StorageObject storageObject;
        private final List<String> projectedColumns;
        private final int batchSize;
        private final ErrorPolicy errorPolicy;
        private final boolean splitIncludesFileLeader;
        @Nullable
        private final List<DatasetField> readSchema;
        /** The file's header columns, handed to every segment so none reads them from its own bytes. */
        @Nullable
        private final List<String> fileHeaderColumns;
        private final long baseFileOffset;
        /**
         * Consumer-owned per-file stats sink. Captured at construction so each segment worker can
         * bind it around {@code reader.read(...).close()} — the text-format readers' close hooks
         * publish per-chunk {@code _stats.*} contributions through {@link ExternalStatsCapture},
         * and {@code ACTIVE} is a plain {@link ThreadLocal} that does not propagate to executor
         * threads. {@code null} disables per-segment capture (e.g. tests, benchmarks).
         */
        @Nullable
        private final ConcurrentMap<String, List<Map<String, Object>>> captureSink;
        private final int maxRecordBytes;
        /** Canonical-stripe grid for per-stripe stats attribution ({@code <= 0} disables). Pure stats overlay. */
        private final long statsStripeSize;
        /** How much per-stripe statistics each segment harvests (row count only / + projected / + all / nothing). */
        private final StripeColumnScope statsColumnScope;
        private final int statsMaxExtremumBytes;
        /**
         * Where the segments of this read hand their pieces of a stripe, so a stripe several segments observed
         * is staged once rather than once per segment. {@code null} when there is no sink to stage into or no
         * stripe grid to address pieces on, and each segment then publishes its own pieces. Shared across
         * segment worker threads.
         */
        @Nullable
        private final StripeStatsStaging stripeStaging;
        /**
         * Whether this storage object is the file's final split. Only then may the trailing segment mark its
         * last stripe file-final ({@code eof}); a mid-file macro-split's trailing segment ends at the range
         * boundary, and a later split supplies the terminal stripe — so it must never be marked file-final.
         */
        private final boolean splitIsFileFinal;
        /** Node telemetry sink for the {@code reader.pool.rejected} event; {@link ExternalSourceMetrics#NOOP} when unwired. */
        private final ExternalSourceMetrics metrics;
        /**
         * Relay for client-visible {@link SkipWarnings} messages raised while parsing a segment; see
         * {@link #parallelRead}'s {@code warningSink} parameter. {@code null} falls back to a direct
         * {@link org.elasticsearch.common.logging.HeaderWarning} call on the segment worker thread.
         */
        @Nullable
        private final Consumer<String> warningSink;
        private final ExternalReadCounters readCounters;
        @Nullable
        private final FormatReadCounters formatCounters;
        /**
         * When true, later segments skip opening a range stream. Filtered LIMIT wires
         * {@code noFurtherCandidates}; {@code null} means never stop early (STATS / full scan).
         */
        @Nullable
        private final BooleanSupplier stop;

        private final List<long[]> segments;
        private final Executor executor;
        private final int maxConcurrentSegments;
        /**
         * Single bounded queue shared by every segment worker, guarded by {@link #stateLock}. Producers wait
         * when full (backpressure); the consumer waits in {@link #takeNextPage()} when empty and is woken
         * immediately on enqueue, terminal EOF, worker failure, or {@link #close()}.
         */
        private final ReentrantLock stateLock = new ReentrantLock();
        private final Condition stateChanged = stateLock.newCondition();
        private final ArrayDeque<Page> pageQueue = new ArrayDeque<>();
        private final int queueCapacity;
        private final long consumerFallbackWaitMs;
        private final long producerFallbackWaitMs;
        private final AtomicReference<Throwable> firstError = new AtomicReference<>();
        /**
         * Live file-level GETs. Key is the inner {@code newStream()} instance (not the unregister
         * filter the reader holds) so provider abort (S3 {@code Abortable}) still matches. Value is
         * always the iterator's file-level {@code storageObject}, never the range view — storing
         * {@code this} would re-enter the range wrapper's close.
         */
        private final ConcurrentMap<InputStream, StorageObject> liveStreams = new ConcurrentHashMap<>();
        /** Counts segments still running. Reaches 0 when every worker has finished (success or failure). */
        private final AtomicInteger remainingSegments;
        private final CountDownLatch allDone;

        // Volatile so close() — which may run on a different thread than the consumer that drove hasNext() —
        // reads the parked page rather than a stale value, so its blocks are released rather than leaked.
        private volatile Page buffered = null;
        private volatile boolean closed = false;
        /**
         * True when a downstream LIMIT stop skipped later segments. {@link #close()} must not
         * treat that as a clean full-file scan or the coverage tiling caches an under-count.
         */
        private volatile boolean stoppedEarly = false;

        /**
         * Async-ready signal, mirroring {@code StreamingParallelIterator}. {@code null} when no consumer is
         * parked. When {@link #waitForReady()} can't satisfy synchronously it installs a fresh listener here;
         * the parser workers fire it on every event that can transition the iterator to a ready state (a page
         * enqueued on the shared queue, a segment finishing, an error recorded, or close). Single-shot: after
         * firing it is cleared and lazily replaced by the next {@code waitForReady}. Without it the default
         * immediately-ready signal drops {@code drainHotPath} straight into {@link #hasNext()}, whose
         * {@link #takeNextPage()} then blocks a scarce consumer-pool thread for the whole segment read.
         */
        private final AtomicReference<SubscribableListener<Void>> pendingReady = new AtomicReference<>();

        AsReadyParallelIterator(
            SegmentableFormatReader reader,
            StorageObject storageObject,
            List<String> projectedColumns,
            int batchSize,
            List<long[]> segments,
            Executor executor,
            int parallelism,
            int maxConcurrentOpenSegments,
            ErrorPolicy errorPolicy,
            boolean splitIncludesFileLeader,
            List<DatasetField> readSchema,
            long baseFileOffset,
            @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
            int maxRecordBytes,
            long statsStripeSize,
            StripeColumnScope statsColumnScope,
            int statsMaxExtremumBytes,
            boolean splitIsFileFinal,
            ExternalSourceMetrics metrics,
            @Nullable Consumer<String> warningSink,
            ExternalReadCounters readCounters,
            @Nullable FormatReadCounters formatCounters,
            @Nullable BooleanSupplier stop,
            @Nullable List<String> fileHeaderColumns,
            long consumerFallbackWaitMs,
            long producerFallbackWaitMs
        ) {
            this.reader = reader;
            this.fileHeaderColumns = fileHeaderColumns;
            this.storageObject = storageObject;
            this.splitIsFileFinal = splitIsFileFinal;
            this.projectedColumns = projectedColumns;
            this.batchSize = batchSize;
            this.errorPolicy = errorPolicy;
            this.splitIncludesFileLeader = splitIncludesFileLeader;
            this.readSchema = readSchema;
            this.baseFileOffset = baseFileOffset;
            this.captureSink = captureSink;
            this.maxRecordBytes = maxRecordBytes;
            this.statsStripeSize = statsStripeSize;
            this.stripeStaging = captureSink != null && statsStripeSize > 0 ? new StripeStatsStaging(captureSink) : null;
            this.statsColumnScope = statsColumnScope != null ? statsColumnScope : StripeColumnScope.PROJECTED;
            this.statsMaxExtremumBytes = statsMaxExtremumBytes;
            this.metrics = metrics == null ? ExternalSourceMetrics.NOOP : metrics;
            this.warningSink = warningSink;
            this.readCounters = readCounters;
            this.formatCounters = formatCounters;
            this.stop = stop;
            this.segments = segments;
            this.executor = executor;
            // Single clamp site for the effective window: the configured cap, never more than the parser
            // thread pool can run nor more segments than exist, floored at 1.
            this.maxConcurrentSegments = Math.max(1, Math.min(maxConcurrentOpenSegments, Math.min(parallelism, segments.size())));
            this.remainingSegments = new AtomicInteger(segments.size());
            this.allDone = new CountDownLatch(segments.size());
            // Bound total buffered pages to the open-segment window times the per-segment page budget, so
            // backpressure scales with how many streams may be open rather than with the segment count.
            this.queueCapacity = Math.max(1, maxConcurrentSegments * PAGES_PER_OPEN_SEGMENT);
            this.consumerFallbackWaitMs = consumerFallbackWaitMs;
            this.producerFallbackWaitMs = producerFallbackWaitMs;
            // Work is dispatched by start(), not here, so no parser thread can observe a partially
            // constructed instance — the constructor fully publishes before any worker runs.
        }

        /**
         * Begins the sliding-window dispatch: submit the first {@code maxConcurrentSegments} segments; each
         * segment, on completion, submits the one that many positions ahead (see parseSegment's finally).
         * This bounds open streams while pages drain in as-ready order, so no segment is gated on an earlier
         * one finishing. Called once by {@link #parallelRead} after construction — keeping it out of the
         * constructor avoids leaking {@code this} to worker threads.
         */
        void start() {
            // maxConcurrentSegments is already clamped to <= segments.size() in the constructor.
            for (int i = 0; i < maxConcurrentSegments; i++) {
                submitSegment(i);
            }
        }

        /**
         * Submits the segment at {@code startIndex}. On {@link RejectedExecutionException} (executor shutting
         * down) it cannot run, so we record the error, mark it finished, and cascade to the next in the
         * window-chain ({@code startIndex + maxConcurrentSegments}) so the completion counter is never left
         * dangling on teardown.
         */
        private void submitSegment(int startIndex) {
            int segIdx = startIndex;
            while (segIdx < segments.size()) {
                if (closed || (stop != null && stop.getAsBoolean())) {
                    if (closed == false) {
                        stoppedEarly = true;
                    }
                    // Skip-open the rest of this window-stride so remainingSegments still hits 0.
                    do {
                        finishSegment();
                        segIdx += maxConcurrentSegments;
                    } while (segIdx < segments.size());
                    return;
                }
                final int idx = segIdx;
                final long[] seg = segments.get(idx);
                try {
                    executor.execute(() -> parseSegment(idx, seg[0], seg[1]));
                    return;
                } catch (RejectedExecutionException e) {
                    // Best-effort telemetry: the parser pool refused this segment (saturated / shutting down). The
                    // record method self-guards, so no inner try/catch is needed here.
                    metrics.recordPoolRejected();
                    recordError(e);
                    finishSegment();
                    segIdx += maxConcurrentSegments;
                }
            }
        }

        private void parseSegment(int segmentIndex, long offset, long length) {
            try {
                // Teardown, earlier failure, or downstream LIMIT already satisfied: skip opening a stream;
                // finally still finishes + cascades.
                if (closed || firstError.get() != null || (stop != null && stop.getAsBoolean())) {
                    if (closed == false && firstError.get() == null) {
                        stoppedEarly = true;
                    }
                    return;
                }
                readSegment(segmentIndex, offset, length);
            } catch (Exception e) {
                recordError(e);
            } finally {
                finishSegment();
                // Slide the window: this stream is now closed, so the segment maxConcurrentSegments ahead may open.
                int next = segmentIndex + maxConcurrentSegments;
                if (next < segments.size()) {
                    submitSegment(next);
                }
            }
        }

        /**
         * Reads one segment and emits its pages as they become ready. A transient transport fault during the
         * read (connection reset, premature end of body) is recovered <em>beneath</em> this read by the
         * self-healing storage stream, which re-opens the byte range and resumes; so this simply reads
         * complete pages. A genuine data/parse error propagates and fails the query.
         */
        private void readSegment(int segmentIndex, long offset, long length) throws Exception {
            boolean lastSplit = segmentIndex == segments.size() - 1;
            StorageObject segObj = new RegisteringRangeStorageObject(storageObject, offset, length);
            // Absolute file offset of this segment's first byte: segment offsets are relative to this
            // (possibly macro-split) storage object, so add its base file offset. The reader uses it to
            // attribute each record to its canonical stripe — a pure stats overlay; this seekable path
            // gets stripe-addressed stats for free, with no change to how segments are computed or read.
            // This ONE value feeds both splitStartByte and the stats attribution base — they are the same
            // quantity, so derive it once. (Deriving the stats base separately from RangeStorageObject.offset()
            // is equal today but would silently make CSV and NDJSON attribute the same records to different
            // grids if a future caller's baseFileOffset ever diverged from the range offset.)
            long segmentFileOffset = baseFileOffset + offset;
            // statsFileFinal: the trailing segment reaches the file's true end only when (a) it is this storage
            // object's last segment AND (b) this storage object is the file's final split (splitIsFileFinal).
            // A mid-file macro-split's trailing segment ends at the range boundary, so a later macro-split
            // supplies the terminal stripe — never mark it file-final (it would mark a mid-file stripe complete
            // and silently undercount). The file's final macro-split DOES reach EOF, so its trailing segment is
            // file-final and the byte-range cover can close the last stripe.
            boolean statsFileFinal = lastSplit && splitIsFileFinal;

            // Per-flag semantics:
            // - firstSplit: only segment 0 owns the file's leading bytes (and any header).
            // computeSegments probes the next record boundary so segments 1..N start on a
            // complete record, but for header-bearing formats (CSV) "first split" still means
            // "the segment that contains the header"; otherwise non-first segments would re-run
            // header inference on data rows.
            // - lastSplit: only the trailing segment runs to fileLength; non-final segments
            // end on a record-terminator byte and must NOT be marked lastSplit, so the
            // codec/reader can correctly handle the segment-boundary tail (see
            // ParallelParsingCoordinator's segmentation contract).
            // - recordAligned: every segment is guaranteed to start at a record boundary
            // (computeSegments probes the next record boundary), so line-oriented readers
            // can skip the "drop leading partial line" workaround used for byte-range
            // macro-splits where the leading bytes belong to a previous split. Setting this
            // also lets readers (e.g. NDJSON) skip the byte-by-byte trailing-partial-line
            // scan that the format would otherwise apply per chunk.
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(projectedColumns)
                .batchSize(batchSize)
                .errorPolicy(errorPolicy)
                .firstSplit(splitIncludesFileLeader && segmentIndex == 0)
                .lastSplit(lastSplit)
                .recordAligned(true)
                .readSchema(readSchema)
                .fileHeaderColumns(fileHeaderColumns)
                .splitStartByte(segmentFileOffset)
                .maxRecordBytes(maxRecordBytes)
                .stats(segmentFileOffset, statsStripeSize, statsFileFinal)
                .statsColumnScope(statsColumnScope)
                .statsMaxExtremumBytes(statsMaxExtremumBytes)
                .statsStripeSink(stripeStaging)
                .informationalWarningSink(warningSink)
                .readCounters(formatCounters)
                .build();

            // Bind the consumer-owned sink on this worker so the reader's close hook (which publishes its
            // per-stripe _stats.* contributions via ExternalStatsCapture.record) reaches the same map the
            // consumer-thread StatsCapturingIterator binds — ExternalStatsCapture.ACTIVE is a plain
            // ThreadLocal that does not propagate to executor threads. The pages iterator is opened *inside*
            // the bound's try-with-resources so a failing reader.read still restores the previous binding —
            // worker threads are reused across queries by the shared executor, and a leaked binding would
            // poison subsequent tasks. The inner stream closes first, so the close hook's record() call runs
            // with the sink still bound; then the handle restores the previous binding. The reader stamps
            // stripe addressing itself, so the sink no longer carries a coverage.
            ExternalStatsCapture.Handle bound = captureSink != null ? ExternalStatsCapture.bind(captureSink) : () -> {};
            readCounters.meteredCpu(() -> pagesReadLoop(bound, segObj, ctx));
        }

        private void pagesReadLoop(ExternalStatsCapture.Handle bound, StorageObject segObj, FormatReadContext ctx) throws IOException,
            InterruptedException {
            try (bound) {
                try (CloseableIterator<Page> pages = reader.read(segObj, ctx)) {
                    while (pages.hasNext()) {
                        if (firstError.get() != null || closed) {
                            break;
                        }
                        enqueueOrRelease(pages.next());
                    }
                }
            }
        }

        /**
         * Hands {@code page} to the consumer: offers it to the shared queue, blocking with a timeout for
         * backpressure until it is accepted, or releases it (and returns) if the iterator was closed or an
         * error flipped before it could be enqueued. Either way the page is accounted for — enqueued and
         * owned by the consumer, or released here — so the caller never has to release it.
         */
        private void enqueueOrRelease(Page page) throws InterruptedException {
            boolean enqueued = false;
            stateLock.lock();
            try {
                while (pageQueue.size() >= queueCapacity && closed == false && firstError.get() == null) {
                    // Fallback timeout only: notifications on poll/close/error are the normal wake path.
                    stateChanged.await(producerFallbackWaitMs, TimeUnit.MILLISECONDS);
                }
                if (closed == false && firstError.get() == null) {
                    pageQueue.addLast(page);
                    enqueued = true;
                    stateChanged.signalAll();
                }
            } finally {
                stateLock.unlock();
            }
            if (enqueued) {
                // Wake any consumer parked on waitForReady(): a page is now available at the queue head.
                signalReady();
            } else {
                page.releaseBlocks();
            }
        }

        /**
         * Marks one segment finished and immediately wakes a blocked {@link #takeNextPage()} consumer on
         * terminal EOF or error so it never waits out a poll timeout.
         */
        private void finishSegment() {
            boolean wakeReady;
            stateLock.lock();
            try {
                int remaining = remainingSegments.decrementAndGet();
                // Only wake a parked consumer when this completion actually flips isReadyNow() to true: an error
                // was recorded, or this was the last segment and the queue is now drained (terminal EOF). A
                // mid-parse segment finishing with pages still to come leaves isReadyNow() false, so signalling
                // waitForReady() here would spuriously complete the listener and drop drainHotPath into a blocking
                // hasNext() — exactly the starvation this override removes. Enqueued pages are woken by
                // enqueueOrRelease's own signalReady(), so no wake-up is lost. Mirrors StreamingParallelIterator's
                // task-exit gate.
                wakeReady = firstError.get() != null || (remaining == 0 && pageQueue.isEmpty());
                if (wakeReady) {
                    stateChanged.signalAll();
                }
            } finally {
                stateLock.unlock();
            }
            allDone.countDown();
            if (wakeReady) {
                signalReady();
            }
        }

        /**
         * Returns {@code true} when {@link #hasNext()} can run without blocking on a segment read: a page is
         * already buffered or sitting at the head of the shared queue, an error was recorded, the iterator is
         * closed, or every segment has finished and the queue is drained (terminal EOF). Otherwise segments
         * are still parsing with nothing yet enqueued, so {@link #hasNext()} would block in
         * {@link #takeNextPage()} — the consumer should park on {@link #waitForReady()} instead.
         */
        private boolean isReadyNow() {
            stateLock.lock();
            try {
                return buffered != null
                    || closed
                    || firstError.get() != null
                    || pageQueue.isEmpty() == false
                    || remainingSegments.get() == 0;
            } finally {
                stateLock.unlock();
            }
        }

        @Override
        public SubscribableListener<Void> waitForReady() {
            if (isReadyNow()) {
                return SubscribableListener.newSucceeded(null);
            }
            // Install a listener for the next state-change event (page enqueued, segment finished, EOF, error,
            // close). Re-check after the CAS to close the gap where state flipped to ready between the first
            // isReadyNow() call and the install — mirrors StreamingParallelIterator.waitForReady().
            SubscribableListener<Void> existing = pendingReady.get();
            if (existing != null) {
                return existing;
            }
            SubscribableListener<Void> fresh = new SubscribableListener<>();
            if (pendingReady.compareAndSet(null, fresh) == false) {
                return pendingReady.get();
            }
            if (isReadyNow()) {
                signalReady();
                return SubscribableListener.newSucceeded(null);
            }
            return fresh;
        }

        /**
         * Fires the pending readiness listener (if any). Parser workers call this from every state-change site
         * so a consumer parked on {@link #waitForReady()} resumes promptly.
         */
        private void signalReady() {
            SubscribableListener<Void> listener = pendingReady.getAndSet(null);
            if (listener != null) {
                listener.onResponse(null);
            }
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            if (buffered != null) {
                return true;
            }
            try {
                buffered = takeNextPage();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for parallel parse results", e);
            }
            return buffered != null;
        }

        @Override
        public Page next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            Page result = buffered;
            buffered = null;
            return result;
        }

        @Override
        public Page tryAdvance() {
            if (closed) {
                return null;
            }
            if (buffered != null) {
                Page result = buffered;
                buffered = null;
                return result;
            }
            checkError();
            stateLock.lock();
            try {
                Page page = pageQueue.pollFirst();
                if (page != null) {
                    stateChanged.signalAll();
                }
                return page;
            } finally {
                stateLock.unlock();
            }
        }

        @Override
        public boolean isExhausted() {
            if (closed) {
                return true;
            }
            checkError();
            stateLock.lock();
            try {
                return remainingSegments.get() == 0 && pageQueue.isEmpty() && buffered == null;
            } finally {
                stateLock.unlock();
            }
        }

        /**
         * Drains the shared queue in as-ready order. Returns the next data page, or {@code null} once every
         * segment has finished and the queue is empty or {@link #close()} has been called. Waits on
         * {@link #stateChanged} so enqueue, terminal EOF, worker failure, and close all wake the consumer
         * immediately without polling delays or busy spinning, with a 200ms fallback timeout as a safety net only.
         */
        private Page takeNextPage() throws InterruptedException {
            stateLock.lock();
            try {
                while (true) {
                    checkError();
                    if (closed) {
                        return null;
                    }
                    Page page = pageQueue.pollFirst();
                    if (page != null) {
                        stateChanged.signalAll();
                        return page;
                    }
                    if (remainingSegments.get() == 0) {
                        checkError();
                        return null;
                    }
                    // Fallback timeout only: notifications on enqueue/EOF/error/close are the normal wake path.
                    stateChanged.await(consumerFallbackWaitMs, TimeUnit.MILLISECONDS);
                }
            } finally {
                stateLock.unlock();
            }
        }

        private void checkError() {
            Throwable t = firstError.get();
            if (t != null) {
                throw ExternalFailures.surface(t, "Parallel parsing failed");
            }
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            // Decide clean completion before flipping closed: no error, every segment finished
            // (remainingSegments == 0), and the consumer drained the shared queue with no page parked.
            // An early close (LIMIT, cancellation) leaves a segment cut off mid-parse — a partial row
            // count under that segment's full byte range — which the coverage tiling could otherwise
            // accept as complete and cache as an under-count. So a non-clean scan poisons the file.
            boolean cleanCompletion;
            stateLock.lock();
            try {
                cleanCompletion = firstError.get() == null
                    && stoppedEarly == false
                    && remainingSegments.get() == 0
                    && pageQueue.isEmpty()
                    && buffered == null;
                closed = true;
                stateChanged.signalAll();
            } finally {
                stateLock.unlock();
            }
            // Wake any consumer parked on waitForReady(); isReadyNow() now returns true on closed.
            signalReady();
            // Abort leftover GETs before waiting for workers. Skip on a clean drain — those streams
            // already unregistered from close(). Otherwise LIMIT/cancel sits on allDone.await(60s).
            if (cleanCompletion == false) {
                try {
                    storageObject.close();
                } catch (IOException e) {
                    logger.warn(
                        "Failed to close storage object for [{}]",
                        ExternalFailures.redactHttpUrl(storageObject.path().toString()),
                        e
                    );
                }
                abortLiveStreams();
            }
            // Release the page parked by a hasNext() with no following next(); drainQueue() only sees the shared
            // queue, so without this its Blocks leak against the breaker on every early close.
            if (buffered != null) {
                buffered.releaseBlocks();
                buffered = null;
            }
            drainQueue();
            try {
                if (allDone.await(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS) == false) {
                    logger.warn("Timed out waiting for parallel parsing threads to finish after [{}]s", CLOSE_TIMEOUT_SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            drainQueue();
            // Stage whatever stripes this read left partly covered, for the coordinator's interval cover —
            // the only place that can tell whether another read completes them. The wait above USUALLY means
            // every segment has finished, but it can time out and leave one running, so a piece may arrive after
            // this and never be staged. That costs coverage, not correctness, and only on a path that has
            // already failed cleanCompletion and poisons the file anyway.
            if (stripeStaging != null) {
                stripeStaging.flush();
            }
            // Coverage tiling at the reconciler establishes completeness for a clean scan; an early/error
            // close can leave a segment with a partial count under a full range, so discard the file's
            // contributions when the scan did not drain cleanly.
            if (cleanCompletion == false && captureSink != null) {
                Map<String, Object> poison = new HashMap<>();
                poison.put(ExternalStats.CHUNK_HAD_ERRORS_KEY, Boolean.TRUE);
                ExternalStatsCapture.record(storageObject.path().toString(), poison);
            }
        }

        private void drainQueue() {
            while (true) {
                Page p;
                stateLock.lock();
                try {
                    p = pageQueue.pollFirst();
                    if (p != null) {
                        stateChanged.signalAll();
                    }
                } finally {
                    stateLock.unlock();
                }
                if (p == null) {
                    return;
                }
                p.releaseBlocks();
            }
        }

        private void recordError(Throwable e) {
            if (firstError.compareAndSet(null, e)) {
                abortLiveStreams();
                stateLock.lock();
                try {
                    stateChanged.signalAll();
                } finally {
                    stateLock.unlock();
                }
                signalReady();
            }
        }

        private InputStream registerLiveStream(InputStream in) {
            liveStreams.put(in, storageObject);
            LiveStream live = new LiveStream(in);
            if (closed || firstError.get() != null) {
                abortLiveStream(in);
            }
            return live;
        }

        private void abortLiveStreams() {
            for (InputStream in : liveStreams.keySet().toArray(new InputStream[0])) {
                abortLiveStream(in);
            }
        }

        private void abortLiveStream(InputStream in) {
            try {
                abortRegistered(in);
            } catch (Exception e) {
                logger.warn("Failed to abort stream for [{}]", ExternalFailures.redactHttpUrl(storageObject.path().toString()), e);
            }
        }

        private void abortRegistered(InputStream inner) throws IOException {
            if (liveStreams.remove(inner) != null) {
                inner.close();
            }
        }

        /**
         * Range view that registers the exact inner {@code newStream()} instance so sibling abort
         * can reach the provider abort path. The reader receives {@link LiveStream}; abort unwraps.
         */
        private final class RegisteringRangeStorageObject extends RangeStorageObject {
            RegisteringRangeStorageObject(StorageObject delegate, long offset, long length) {
                super(delegate, offset, length);
            }

            @Override
            public InputStream newStream() throws IOException {
                return registerLiveStream(super.newStream());
            }

            @Override
            public InputStream newStream(long position, long rangeLength) throws IOException {
                return registerLiveStream(super.newStream(position, rangeLength));
            }

            @Override
            public InputStream withoutResume(InputStream stream) {
                return super.withoutResume(stream instanceof LiveStream live ? live.inner() : stream);
            }
        }

        /**
         * Unregisters the inner GET on close. Abort must use {@link #inner()}, not this filter.
         * Only closes the inner stream when this close is the one that removes it from {@code liveStreams};
         * if {@link #abortRegistered} already removed and aborted it concurrently, calling {@code super.close()}
         * again would double-close the underlying stream.
         */
        private final class LiveStream extends FilterInputStream {
            private final InputStream inner;

            LiveStream(InputStream inner) {
                super(inner);
                this.inner = inner;
            }

            InputStream inner() {
                return inner;
            }

            @Override
            public void close() throws IOException {
                if (liveStreams.remove(inner) != null) {
                    super.close();
                }
                // else: already removed + aborted by abortRegistered; inner was already closed there.
            }
        }
    }
}
