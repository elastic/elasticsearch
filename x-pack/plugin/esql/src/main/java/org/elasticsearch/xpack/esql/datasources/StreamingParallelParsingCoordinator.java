/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.cache.StripeStatsStaging;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * Coordinates parallel parsing of a sequential (non-seekable) decompressed stream
 * by chunking it at record boundaries and dispatching each chunk to a parser thread.
 * <p>
 * This is the streaming counterpart to {@link ParallelParsingCoordinator}, designed for
 * stream-only compression codecs (gzip, zstd without seekable frames) where the
 * decompressed data is only available as a sequential {@link InputStream}.
 * <p>
 * Architecture:
 * <ol>
 *   <li>A segmentator thread reads the decompressed stream into byte buffers from a pool</li>
 *   <li>Each buffer is split at the last record boundary to form a complete chunk</li>
 *   <li>Chunks are dispatched to parser threads via a bounded queue</li>
 *   <li>Parser threads parse each chunk independently using the format reader</li>
 *   <li>Results are yielded in chunk order via per-slot page queues</li>
 * </ol>
 * <p>
 * Shutdown blocking sites: when the iterator's {@code close()} is invoked the segmentator may
 * be parked on (a) the upstream {@link InputStream#read(byte[], int, int)}, (b)
 * {@code bufferPool.poll} inside {@code waitForRecycledBuffer}, or (c) {@code dispatchPermits.acquire()}.
 * Dispatch no longer {@code put}s into a full chunk queue: a failed {@code offer} inlines the FIFO
 * head on the segmentator thread so a pinned parser pool cannot deadlock the producer. Close CASes
 * {@code closed} to {@code true}, releases one permit on {@code dispatchPermits} (covers (c)), and
 * drains both the chunk queue and page queues (covers (b) by recycling buffers so {@code poll}
 * returns after the post-acquire {@code closed} re-check). Case (a) is the responsibility of the
 * upstream stream wrapper — most stream-only codecs return on close; if the upstream blocks
 * indefinitely on read, close will time out after the iterator's close-timeout and log a warning.
 */
public final class StreamingParallelParsingCoordinator {

    private static final Logger logger = LogManager.getLogger(StreamingParallelParsingCoordinator.class);

    private StreamingParallelParsingCoordinator() {}

    /**
     * Bundles the two independent, easily-confused warning relays a streaming parallel read may need
     * to thread onto worker threads, as a single typed parameter — two bare adjacent
     * {@code Consumer<String>} parameters/fields invite silent transposition at a call site.
     *
     * @param partialResultsWarningSink receives a single client-visible message if a non-strict
     *                                  {@link ErrorPolicy} truncates the read at a {@code external_max_record_size}
     *                                  cap-hit — a genuine partial-results signal. Production passes
     *                                  {@link AsyncExternalSourceBuffer#recordWarning} so the operator can
     *                                  re-emit it on the driver thread (the segmentator runs on a forked
     *                                  worker whose response headers never reach the client — see #835).
     * @param informationalWarningSink  the unrelated, generic per-format relay (see
     *                                  {@link FormatReadContext#informationalWarningSink()}) for warnings a
     *                                  chunk's own reader raises while decoding (e.g. a malformed row skipped
     *                                  or a field null-filled) — these do not carry the same "fewer records
     *                                  than the source held" guarantee, so they must not be conflated with
     *                                  {@code partialResultsWarningSink}. Production passes
     *                                  {@link AsyncExternalSourceBuffer#recordInformationalWarning}.
     */
    public record WarningSinks(@Nullable Consumer<String> partialResultsWarningSink, @Nullable Consumer<String> informationalWarningSink) {
        public static final WarningSinks NONE = new WarningSinks(null, null);
    }

    /**
     * Opens the sequential decompressed stream. Production passes {@code storageObject::newStream} (or
     * {@code decompressing::newStream}) so the GET and its storage permit are acquired only after
     * {@link StreamingSegmentatorAdmission} has handed the segmentator a pool thread that can finish
     * the read and release the permit. Tests that already hold an {@link InputStream} wrap
     * {@code () -> stream}.
     */
    @FunctionalInterface
    public interface StreamOpener {
        InputStream open() throws IOException;
    }

    /**
     * Creates a parallel-parsing iterator over a sequential decompressed stream.
     *
     * @param reader              the segmentable format reader (provides record boundary semantics)
     * @param decompressedStream  the sequential decompressed input stream
     * @param projectedColumns    columns to project
     * @param batchSize           rows per page
     * @param parallelism         number of parallel parser threads
     * @param executor            executor for segmentator and parser threads
     * @param errorPolicy         error handling policy
     * @return an iterator that yields pages in chunk order
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        InputStream decompressedStream,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy
    ) throws IOException {
        return parallelRead(
            reader,
            () -> decompressedStream,
            null,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            null,
            0L,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            null,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            WarningSinks.NONE,
            StreamingSegmentatorAdmission.unbounded(),
            new NoopCircuitBreaker("streaming-parse-test"),
            ExternalReadCounters.NOOP,
            null,
            null
        );
    }

    /**
     * Variant that propagates the planner-resolved {@code readSchema}. Mirrors the same parameter on
     * {@link ParallelParsingCoordinator#parallelRead}; the streaming path must thread it so multi-file
     * globs over stream-only compressed inputs honor the planner's typing instead of re-inferring per
     * file. Pass {@code null} when no read schema is bound.
     * <p>
     * Stream-only compressed means any non-splittable codec (gzip, zstd), plus a splittable or indexed
     * codec whose reader binds declared names from the file start — see
     * {@code AsyncExternalSourceOperatorFactory#resolveDispatchMode}. A splittable codec without that
     * constraint (bzip2 over a self-describing format) is block-aligned into compressed-offset macro-splits
     * read one at a time instead, and never reaches here.
     *
     * @param baseFileOffset file-global byte offset added to each chunk's decompressed start byte before it
     *                       is handed to the reader as {@link FormatReadContext#splitStartByte()}. Stream-only
     *                       compressed inputs are not macro-split, so this is {@code 0}; the decompressed
     *                       cumulative offset is the logical file-global offset on its own.
     * <p>
     * Full-control overload that takes both the {@code external_max_record_size} grow-loop bound and an
     * explicit consumer-owned {@code captureSink} for per-chunk source-stats contributions. Each
     * chunk is parsed on a worker thread; this coordinator binds {@code captureSink} on that worker
     * around the per-chunk {@link CloseableIterator#close()} so text-format readers' close hooks
     * publish into the same map the consumer-thread wrapper sees. Pass {@code null} for the sink
     * when no capture is desired (tests, benchmarks). When {@code storageObject} is non-null its path
     * is stamped on every chunk and each chunk carries its decompressed-stream coverage range, so the
     * coordinator reconciler can union the chunks under the real file key (see
     * {@link ParallelParsingCoordinator}).
     * <p>
     * {@link WarningSinks#partialResultsWarningSink()} receives a single client-visible message if a
     * non-strict {@link ErrorPolicy} truncates the read at a {@code external_max_record_size} cap-hit — a
     * genuine partial-results signal. Production passes {@link AsyncExternalSourceBuffer#recordWarning} so
     * the operator can re-emit it on the driver thread (the segmentator runs on a forked worker whose
     * response headers never reach the client — see #835). Pass {@link WarningSinks#NONE} to fall back to a
     * direct {@link HeaderWarning} on the current thread (tests, benchmarks).
     * {@link WarningSinks#informationalWarningSink()} carries generic per-format diagnostic messages;
     * truncation-focused callers that do not need it may pass {@link WarningSinks#NONE}.
     * <p>
     * Supplies an {@link StreamingSegmentatorAdmission#unbounded()} controller: the segmentator is
     * dispatched immediately, matching the pre-admission behavior. Retained for tests and benchmarks
     * running on an isolated, generously-sized pool where segmentator saturation cannot arise;
     * production always threads the per-node admission gate via the overload below.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        InputStream decompressedStream,
        @Nullable StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        @Nullable List<Attribute> readSchema,
        long baseFileOffset,
        int maxRecordBytes,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        WarningSinks warningSinks
    ) throws IOException {
        return parallelRead(
            reader,
            () -> decompressedStream,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            readSchema,
            baseFileOffset,
            maxRecordBytes,
            captureSink,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            warningSinks,
            StreamingSegmentatorAdmission.unbounded(),
            new NoopCircuitBreaker("streaming-parse-test"),
            ExternalReadCounters.NOOP,
            null,
            null
        );
    }

    /**
     * Full-control overload that also accepts an explicit {@link StreamingSegmentatorAdmission}
     * controller, bounding how many segmentators occupy the shared executor at once (see
     * {@link StreamingSegmentatorAdmission}). Production always threads the per-node admission gate;
     * the overload above supplies {@link StreamingSegmentatorAdmission#unbounded()} for tests and
     * benchmarks running on an isolated, generously-sized pool where segmentator saturation cannot arise.
     * <p>
     * Tests that already hold a live {@link InputStream} use this overload; it wraps the stream as a
     * {@link StreamOpener} so the iterator still admits before any further read. Production callers
     * that would acquire a storage permit on {@code newStream()} must use the {@link StreamOpener}
     * overload below so the GET happens on the admitted segmentator thread.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        InputStream decompressedStream,
        @Nullable StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        @Nullable List<Attribute> readSchema,
        long baseFileOffset,
        int maxRecordBytes,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        WarningSinks warningSinks,
        StreamingSegmentatorAdmission admission,
        CircuitBreaker breaker,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BooleanSupplier stop
    ) throws IOException {
        return parallelRead(
            reader,
            () -> decompressedStream,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            readSchema,
            baseFileOffset,
            maxRecordBytes,
            captureSink,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            warningSinks,
            admission,
            breaker,
            readCounters,
            formatCounters,
            stop
        );
    }

    /**
     * Production streaming path: at {@code parallelism > 1}, {@code opener} is invoked as the admitted
     * segmentator's first action, so a storage permit is held only by a task that already runs on the
     * shared I/O pool and can finish the stream on that same thread. Unadmitted work holds zero permits
     * and zero pool threads.
     * <p>
     * {@code parallelism <= 1} is the single-pass fallback used by tests and benchmarks: it calls
     * {@code opener.open()} on the caller, then {@code reader.read}. That does not invert permits
     * against the I/O pool (same thread acquires, reads, closes, releases). Production
     * {@link AsyncExternalSourceOperatorFactory#openWithParallelism} returns {@code null} when
     * {@code parsingParallelism <= 1} and never reaches this overload for that case.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StreamOpener opener,
        @Nullable StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        @Nullable List<Attribute> readSchema,
        long baseFileOffset,
        int maxRecordBytes,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        WarningSinks warningSinks,
        StreamingSegmentatorAdmission admission,
        CircuitBreaker breaker,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BooleanSupplier stop
    ) throws IOException {
        return parallelRead(
            reader,
            opener,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            readSchema,
            baseFileOffset,
            maxRecordBytes,
            captureSink,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            warningSinks,
            admission,
            breaker,
            readCounters,
            formatCounters,
            stop,
            null
        );
    }

    /**
     * Production streaming path with a node-wide {@link NodeByteBudget} for extra chunk buffers.
     * The first pooled buffer is the ungated floor; later buffers {@link NodeByteBudget#tryAdmit}
     * and a refuse is treated as pool-full. Codec native footprints stay on the circuit breaker.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StreamOpener opener,
        @Nullable StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        @Nullable List<Attribute> readSchema,
        long baseFileOffset,
        int maxRecordBytes,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        WarningSinks warningSinks,
        StreamingSegmentatorAdmission admission,
        CircuitBreaker breaker,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BooleanSupplier stop,
        @Nullable NodeByteBudget byteBudget
    ) throws IOException {
        Objects.requireNonNull(opener, "opener");
        if (logger.isDebugEnabled()) {
            logger.debug(
                "streaming parallelRead: readSchema={}, parallelism={}, projection={}",
                readSchema == null ? "null" : "present(" + readSchema.size() + ")",
                parallelism,
                projectedColumns == null ? "null" : projectedColumns.size()
            );
        }
        ErrorPolicy effectivePolicy = errorPolicy != null ? errorPolicy : ErrorPolicy.STRICT;

        if (parallelism <= 1) {
            // Test/benchmark single-pass fallback: open on this thread, then read the whole stream.
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(projectedColumns)
                .batchSize(batchSize)
                .errorPolicy(effectivePolicy)
                .readSchema(readSchema)
                .splitStartByte(baseFileOffset)
                .maxRecordBytes(maxRecordBytes)
                .stats(baseFileOffset, statsStripeSize, true)
                .statsColumnScope(statsColumnScope)
                .statsMaxExtremumBytes(statsMaxExtremumBytes)
                .informationalWarningSink(warningSinks.informationalWarningSink())
                .readCounters(formatCounters)
                .build();
            return reader.read(new InputStreamStorageObject(opener.open()), ctx);
        }

        return new StreamingParallelIterator(
            reader,
            opener,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            effectivePolicy,
            readSchema,
            baseFileOffset,
            maxRecordBytes,
            captureSink,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            warningSinks,
            admission,
            breaker,
            readCounters,
            formatCounters,
            stop,
            byteBudget
        );
    }

    /**
     * Compatibility overload without a stop supplier. Tests and callers that do not observe a
     * downstream LIMIT use this; production filtered LIMIT passes {@code noFurtherCandidates}.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        StreamOpener opener,
        @Nullable StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        @Nullable List<Attribute> readSchema,
        long baseFileOffset,
        int maxRecordBytes,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        WarningSinks warningSinks,
        StreamingSegmentatorAdmission admission,
        CircuitBreaker breaker,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters
    ) throws IOException {
        return parallelRead(
            reader,
            opener,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            readSchema,
            baseFileOffset,
            maxRecordBytes,
            captureSink,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            warningSinks,
            admission,
            breaker,
            readCounters,
            formatCounters,
            null
        );
    }

    /**
     * Compatibility overload without a stop supplier. Tests and callers that do not observe a
     * downstream LIMIT use this; production filtered LIMIT passes {@code noFurtherCandidates}.
     */
    public static CloseableIterator<Page> parallelRead(
        SegmentableFormatReader reader,
        InputStream decompressedStream,
        @Nullable StorageObject storageObject,
        List<String> projectedColumns,
        int batchSize,
        int parallelism,
        Executor executor,
        ErrorPolicy errorPolicy,
        @Nullable List<Attribute> readSchema,
        long baseFileOffset,
        int maxRecordBytes,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        WarningSinks warningSinks,
        StreamingSegmentatorAdmission admission,
        CircuitBreaker breaker,
        ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters
    ) throws IOException {
        return parallelRead(
            reader,
            decompressedStream,
            storageObject,
            projectedColumns,
            batchSize,
            parallelism,
            executor,
            errorPolicy,
            readSchema,
            baseFileOffset,
            maxRecordBytes,
            captureSink,
            statsStripeSize,
            statsColumnScope,
            statsMaxExtremumBytes,
            warningSinks,
            admission,
            breaker,
            readCounters,
            formatCounters,
            null
        );
    }

    /**
     * Alloc ceiling for streaming fill buffers. Gzip/zstd wrappers keep {@link StorageObject#knownLength()}
     * as {@link StorageObject#READ_TO_END} (decompressed EOF is unknown); the compressed listing/GET size
     * is the fill hint only. Uncompressed objects use {@link StorageObject#knownLength()}. Missing object
     * or unknown size keeps the format {@code minimumSegmentSize()}.
     */
    static long streamingFillHint(@Nullable StorageObject storageObject) {
        if (storageObject instanceof DecompressingStorageObject decompressing) {
            return decompressing.delegateKnownLength();
        }
        return storageObject == null ? StorageObject.READ_TO_END : storageObject.knownLength();
    }

    // Package-private so close-path tests can assert on segmentator wait state via
    // isSegmentatorParkedOnDispatchPermits(); production callers see only CloseableIterator<Page>.
    static final class StreamingParallelIterator implements CloseableIterator<Page> {

        private static final Page POISON = new Page(0);
        /** Capacity of each {@link #pageQueues} slot. Parsers block in {@code put} once this many pages sit undrained. */
        static final int PAGE_QUEUE_CAPACITY = 16;
        private static final String GROW_BUFFER_BREAKER_LABEL = "streaming-parse-grow-buffer";
        /** Value of {@code buffersAllocated} once {@link #close()} has refunded it; a count can never be negative. */
        private static final int POOL_CLOSED_MARKER = -1;
        private static final String RETAINED_SCHEMA_BREAKER_LABEL = "streaming-parse-retained-schema";
        /** Value of {@link #retainedSchemaBytes} once {@link #close()} has refunded it; a charge can never be negative. */
        private static final long RETAINED_SCHEMA_CLOSED_MARKER = -1;
        private static final long CLOSE_TIMEOUT_SECONDS = 60;

        /**
         * The reader used by parser threads. Initially the caller-supplied reader; the segmentator
         * thread replaces it with a schema-bound variant after inferring the schema from the first
         * chunk (see {@link #runSegmentator}). The replacement happens-before the first chunk is
         * dispatched (via the {@link ArrayBlockingQueue} synchronization on {@link #chunkQueue}),
         * so parser threads always observe the schema-bound reader by the time they pick up work.
         */
        private volatile SegmentableFormatReader reader;
        private final List<String> projectedColumns;
        private final int batchSize;
        private final ErrorPolicy errorPolicy;
        /** See {@link FormatReadContext#readSchema()}. {@code null} = per-file inference. */
        @Nullable
        private final List<Attribute> readSchema;
        /**
         * The file's column names in file order, read from chunk 0 by {@link #captureFileHeaderColumns}.
         * Written on the segmentator thread before any chunk is dispatched and read by parser threads;
         * {@code volatile} for that publication. {@code null} whenever no chunk needs it.
         */
        @Nullable
        private volatile List<String> fileHeaderColumns;
        /** Added to each chunk's decompressed start byte; see {@link #parallelRead}'s {@code baseFileOffset}. */
        private final long baseFileOffset;
        /**
         * Consumer-owned per-file stats sink. Captured at construction so each chunk's parser worker
         * can bind it around {@code reader.read(...).close()} — see {@link ExternalStatsCapture} for
         * why this can't piggyback on the thread-local in production.
         */
        @Nullable
        private final ConcurrentMap<String, List<Map<String, Object>>> captureSink;
        /**
         * The two independent warning relays this iterator's workers may need — see {@link WarningSinks}.
         * {@link WarningSinks#partialResultsWarningSink()} receives the truncation warning when a
         * non-strict policy converts a {@code external_max_record_size} cap-hit into a graceful stop (production
         * wires {@link AsyncExternalSourceBuffer#recordWarning}; {@code null} falls back to a direct
         * {@link HeaderWarning} on the segmentator thread — tests / benchmarks. See
         * {@link #emitTruncationWarning}). {@link WarningSinks#informationalWarningSink()} is the
         * unrelated, generic per-format relay (see {@link FormatReadContext#informationalWarningSink()})
         * for warnings a chunk's own reader raises while decoding (e.g. a malformed row skipped or a
         * field null-filled) — these do not necessarily mean the read returned fewer records than the
         * source held, so they must not be conflated with the truncation sink.
         */
        private final WarningSinks warningSinks;
        /** Compressed file being decompressed; {@code null} in tests that only supply a stream. */
        @Nullable
        private final StorageObject storageObject;
        /** One mtime for the whole file: empty is a non-answer, null is not yet probed. */
        private final AtomicReference<Optional<Instant>> pinnedSourceMtime = new AtomicReference<>();

        private final ArrayBlockingQueue<PoolBuffer> bufferPool;
        /**
         * Pool buffers charged to {@link #breaker}, or {@link #POOL_CLOSED_MARKER} once {@link #close()} has
         * refunded them. Marking it closed rather than resetting it to 0 is what lets an allocation that
         * races a close that stopped waiting early (timeout or interrupt) see the refund and undo its own
         * charge instead of leaking it.
         */
        private final AtomicInteger buffersAllocated;
        /**
         * Arrays the grow loop allocated for a record larger than {@link #chunkSize}, each charged to
         * {@link #breaker} at its {@linkplain HeapFootprint#byteArrayBytes(long) heap footprint}. Identity-keyed:
         * membership makes {@link GrowBuffer#release()} single-shot against {@link #close()}, which releases
         * whatever is still here.
         */
        private final Set<GrowBuffer> growBuffers = ConcurrentHashMap.newKeySet();
        /**
         * Heap charged to {@link #breaker} for what chunk 0 leaves held for the rest of the read: the schema
         * {@link #bindInferredSchema} binds and the {@link #fileHeaderColumns}, when the planner bound a schema. Their
         * builders release their own charge on return, so without this the breaker would bound them only while they
         * are built. {@link #RETAINED_SCHEMA_CLOSED_MARKER} once
         * {@link #close()} has refunded it.
         */
        private final AtomicLong retainedSchemaBytes = new AtomicLong();
        private final CircuitBreaker breaker;
        /**
         * Node-wide I/O byte tickets. {@code null} in tests. The first pooled buffer is an ungated
         * {@link NodeByteBudget#add} floor (one per live iterator): it ignores the cap and does not
         * wake Parquet {@code admitAsync} waiters. Peak floor is one fill per live streaming iterator,
         * already bounded by {@code maxConcurrentSegmentators}. Extra pooled buffers
         * {@link NodeByteBudget#tryAdmit}; a refuse is treated as pool-full (inline or poll). Once
         * admitted, an extra hold lasts until {@link #close()} even while the array sits idle in the
         * pool (over-reserve vs live arrays; occupancy is per allocated slot, not per in-use buffer).
         * Grow arrays {@link NodeByteBudget#add} unconditionally. Refunded at {@link #close()} /
         * {@link GrowBuffer#release()}.
         */
        @Nullable
        private final NodeByteBudget byteBudget;
        /**
         * Extra pooled buffers admitted after the floor. Closed at {@link #close()}, not when the
         * array is recycled into {@link #bufferPool}: a recycled extra stays charged until EOF/close.
         */
        private final ConcurrentLinkedQueue<NodeByteBudget.Hold> extraBufferHolds = new ConcurrentLinkedQueue<>();
        private final ArrayBlockingQueue<Chunk> chunkQueue;
        /** Capacity of {@link #bufferPool} (one pooled buffer per possible in-flight chunk-sized slice). */
        private final int bufferPoolSize;
        /** Length of {@link #pageQueues}; must match {@link #bufferPoolSize} so chunk index modulo never collides. */
        private final int pageQueueRingSize;
        /**
         * Fill-buffer length charged to {@link #breaker} for each pooled array. Format
         * {@link SegmentableFormatReader#minimumSegmentSize()} clamped by
         * {@link ExternalSourceSettings#ioFillBytes} to a known object size when that is smaller
         * (compressed size for {@link DecompressingStorageObject}, else {@link StorageObject#knownLength()}).
         */
        private final int chunkSize;
        /** {@link HeapFootprint#byteArrayBytes(long)} of {@link #chunkSize}: what each pooled array is charged. */
        private final long chunkCharge;
        /**
         * Canonical-stripe grid for per-stripe stats accounting, in decompressed-stream bytes
         * ({@code <= 0} disables). Stripes are orthogonal to chunking: the segmentator still cuts chunks
         * purely on buffer fill at a record boundary ({@code chunkSize}), never on a {@code k * statsStripeSize}
         * line, so a dispatched chunk may span several stripes. Pages are NOT capped at stripe lines: each
         * reader attributes every record to its stripe by the record's own file offset, and the shared
         * {@code StripeStatsHarvester} splits each page's rows into same-stripe runs and emits the
         * byte-range cover per stripe the chunk touched (see {@link ExternalStats#STRIPE_SIZE_KEY}).
         * Pure stats overlay: dispatch order, chunk boundaries, parallelism, scheduling, and backpressure
         * are all unchanged by this value.
         */
        private final long statsStripeSize;
        /** How much per-stripe statistics each chunk harvests (row count only / + projected / + all / nothing). */
        private final StripeColumnScope statsColumnScope;
        private final int statsMaxExtremumBytes;
        /**
         * Where the chunks of this read hand their pieces of a stripe, so a stripe several chunks observed is
         * staged once rather than once per chunk. {@code null} when there is no sink to stage into or no stripe
         * grid to address pieces on, and each chunk then publishes its own pieces. Shared across parser threads.
         */
        @Nullable
        private final StripeStatsStaging stripeStaging;
        /**
         * Grow-loop bound. In production it comes from the {@code external_max_record_size} pragma (default
         * {@link SegmentableFormatReader#DEFAULT_MAX_RECORD_BYTES}); overridable for tests.
         */
        private final int maxRecordBytes;
        private final ArrayBlockingQueue<Page>[] pageQueues;
        private volatile SegmentableFormatReader recordSplitterReader;
        private volatile RecordSplitter recordSplitter;

        private final AtomicReference<Throwable> firstError = new AtomicReference<>();
        /**
         * Total outstanding tasks for this iterator: the segmentator (1, started at construction) plus
         * one per parser that has started {@link #consumeChunk} with a real chunk (including inline
         * parse). Increment happens at the start of parse work, not at submit, so a rejected
         * {@code execute} never leaves a stuck count. A leftover empty-poll after an inline steal is
         * not counted: it cannot produce pages, and counting it flipped {@code isExhausted()} false
         * after drain already had every row (#164484). EOF reads this counter first: a 0 means the
         * segmentator has exited, so a later {@code chunksDispatched} read is final. The reverse order
         * can pair a stale dispatch count with a later zero and report EOF while chunks are still
         * unconsumed. A queued unparsed chunk is not EOF: the consumer still sits behind
         * {@code chunksDispatched}.
         */
        private final AtomicInteger tasksOutstanding;
        /** Executor used to spawn one parser task per dispatched chunk. */
        private final Executor executor;
        private final AtomicInteger chunksDispatched = new AtomicInteger();
        /**
         * Test-only. Invoked after a chunk is offered and before {@link #chunksDispatched} is
         * incremented. Null in production.
         */
        volatile IntConsumer afterOfferBeforeDispatchCount;
        /**
         * Test-only. Invoked on the parser thread when {@link #consumeChunk} sees a leftover empty-poll.
         * Null in production.
         */
        volatile Runnable afterEmptyPoll;
        /**
         * Bounds how far ahead of the consumer the segmentator may dispatch. {@link #pageQueues} is
         * indexed by {@code chunk.index % pageQueueRingSize}; without this semaphore a fast parser
         * could recycle a buffer (and the segmentator could dispatch a new chunk) before the consumer
         * drained the previous chunk's slot, interleaving pages from two generations into the same queue.
         * Acquired by the segmentator in {@link #dispatchChunk}; released by the consumer when a chunk's
         * POISON has been observed.
         */
        private final Semaphore dispatchPermits;

        private int currentChunk = 0;
        private Page buffered = null;
        /**
         * Set to {@code true} by the first caller of {@link #close()}; doubles as the CAS guard that
         * ensures the close body runs exactly once even under concurrent callers. Using a single
         * {@link AtomicBoolean} eliminates the window that existed when two separate fields were used:
         * a concurrent caller winning the CAS and immediately reading {@code closed == false} before
         * the dedicated {@code closed = true} write landed.
         */
        private final AtomicBoolean closed = new AtomicBoolean(false);
        /**
         * Set by the segmentator once it has read the stream to its end and dispatched every chunk. A segmentator
         * that stops earlier without an error, on a close (LIMIT, cancellation) or because a non-strict
         * {@link ErrorPolicy} turned an {@code external_max_record_size} cap-hit into a graceful stop, has dispatched
         * only a prefix of the file. Its captured stats are an under-count even when the consumer has drained every
         * chunk, so {@link #close()} must poison them rather than cache them as the file's full contribution.
         */
        private volatile boolean reachedEof = false;
        /**
         * True when a downstream LIMIT stop aborted further chunk dispatch. Close must poison
         * captured stats rather than cache a prefix as the file's full contribution.
         */
        private volatile boolean stoppedEarly = false;
        /**
         * Async-ready signal. {@code null} when no consumer is waiting. When the consumer's
         * {@link #waitForReady()} can't satisfy synchronously it installs a fresh listener here;
         * the producers (segmentator, parser, error-path) fire it on every event that can transition
         * the iterator to a ready state (chunk dispatched, page emitted, POISON enqueued, EOF, error).
         * Single-shot: after firing, cleared and replaced lazily by the next {@code waitForReady}.
         */
        private final AtomicReference<SubscribableListener<Void>> pendingReady = new AtomicReference<>();

        /**
         * Opens the sequential stream as the admitted segmentator's first action. Never invoked for
         * work cancelled while still pending in {@link StreamingSegmentatorAdmission}.
         */
        private final StreamOpener opener;
        /**
         * The sequential decompressed stream being segmented, assigned after {@link #opener} succeeds.
         * {@code null} until then. Closed exactly once by whichever path gets there first
         * ({@link #runSegmentator}'s {@code finally}, {@link #onSegmentatorLaunchRejected} on a pool
         * rejection, or {@link #close()} as a backstop for the segmentator-still-queued case).
         * The {@link #streamClosed} CAS ensures only one caller's close runs once a stream exists.
         */
        private volatile InputStream decompressedStream;
        /**
         * Failure from {@link StreamOpener#open()}, stored separately from parse-time {@link #firstError}
         * so {@link #checkError()} can rethrow it unwrapped — 403/404 type and message must match the
         * pre-lazy-open path where {@code newStream()} threw on the opener thread.
         */
        private final AtomicReference<Throwable> openFailure = new AtomicReference<>();
        private final AtomicBoolean streamClosed = new AtomicBoolean(false);
        /** Cancels still-pending admission so {@link #close()} of a never-started iterator is prompt. */
        private final StreamingSegmentatorAdmission.Handle admissionHandle;
        private final ExternalReadCounters readCounters;
        @Nullable
        private final FormatReadCounters formatCounters;
        /**
         * When true, the segmentator stops dispatching further chunks. Filtered LIMIT wires
         * {@code noFurtherCandidates}; {@code null} means never stop early.
         */
        @Nullable
        private final BooleanSupplier stop;
        /** The reader as supplied by the caller; {@link #reader} may be swapped by {@link #bindInferredSchema}. */
        private final SegmentableFormatReader originalReader;

        /**
         * Convenience overload for tests/benchmarks that supplies an {@link StreamingSegmentatorAdmission#unbounded()}
         * controller, so the segmentator is dispatched immediately (matching the pre-admission behavior) on an
         * isolated, generously-sized pool where saturation cannot arise.
         */
        StreamingParallelIterator(
            SegmentableFormatReader reader,
            InputStream decompressedStream,
            @Nullable StorageObject storageObject,
            List<String> projectedColumns,
            int batchSize,
            int parallelism,
            Executor executor,
            ErrorPolicy errorPolicy,
            @Nullable List<Attribute> readSchema,
            long baseFileOffset,
            int maxRecordBytes,
            @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
            long statsStripeSize,
            StripeColumnScope statsColumnScope,
            int statsMaxExtremumBytes,
            WarningSinks warningSinks
        ) {
            this(
                reader,
                () -> decompressedStream,
                storageObject,
                projectedColumns,
                batchSize,
                parallelism,
                executor,
                errorPolicy,
                readSchema,
                baseFileOffset,
                maxRecordBytes,
                captureSink,
                statsStripeSize,
                statsColumnScope,
                statsMaxExtremumBytes,
                warningSinks,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("streaming-parse-test"),
                ExternalReadCounters.NOOP,
                null,
                null,
                null
            );
        }

        StreamingParallelIterator(
            SegmentableFormatReader reader,
            StreamOpener opener,
            @Nullable StorageObject storageObject,
            List<String> projectedColumns,
            int batchSize,
            int parallelism,
            Executor executor,
            ErrorPolicy errorPolicy,
            @Nullable List<Attribute> readSchema,
            long baseFileOffset,
            int maxRecordBytes,
            @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
            long statsStripeSize,
            StripeColumnScope statsColumnScope,
            int statsMaxExtremumBytes,
            WarningSinks warningSinks,
            StreamingSegmentatorAdmission admission,
            CircuitBreaker breaker,
            ExternalReadCounters readCounters,
            @Nullable FormatReadCounters formatCounters,
            @Nullable BooleanSupplier stop
        ) {
            this(
                reader,
                opener,
                storageObject,
                projectedColumns,
                batchSize,
                parallelism,
                executor,
                errorPolicy,
                readSchema,
                baseFileOffset,
                maxRecordBytes,
                captureSink,
                statsStripeSize,
                statsColumnScope,
                statsMaxExtremumBytes,
                warningSinks,
                admission,
                breaker,
                readCounters,
                formatCounters,
                stop,
                null
            );
        }

        StreamingParallelIterator(
            SegmentableFormatReader reader,
            StreamOpener opener,
            @Nullable StorageObject storageObject,
            List<String> projectedColumns,
            int batchSize,
            int parallelism,
            Executor executor,
            ErrorPolicy errorPolicy,
            @Nullable List<Attribute> readSchema,
            long baseFileOffset,
            int maxRecordBytes,
            @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
            long statsStripeSize,
            StripeColumnScope statsColumnScope,
            int statsMaxExtremumBytes,
            WarningSinks warningSinks,
            StreamingSegmentatorAdmission admission,
            CircuitBreaker breaker,
            ExternalReadCounters readCounters,
            @Nullable FormatReadCounters formatCounters,
            @Nullable BooleanSupplier stop,
            @Nullable NodeByteBudget byteBudget
        ) {
            this.breaker = breaker;
            this.byteBudget = byteBudget;
            this.originalReader = reader;
            this.reader = reader;
            this.storageObject = storageObject;
            this.projectedColumns = projectedColumns;
            this.batchSize = batchSize;
            this.errorPolicy = errorPolicy;
            this.readSchema = readSchema;
            this.baseFileOffset = baseFileOffset;
            this.maxRecordBytes = maxRecordBytes;
            this.captureSink = captureSink;
            this.statsStripeSize = statsStripeSize;
            this.stripeStaging = captureSink != null && statsStripeSize > 0 ? new StripeStatsStaging(captureSink) : null;
            this.statsColumnScope = statsColumnScope != null ? statsColumnScope : StripeColumnScope.PROJECTED;
            this.statsMaxExtremumBytes = statsMaxExtremumBytes;
            this.warningSinks = warningSinks;
            this.bufferPoolSize = parallelism + 1;
            this.pageQueueRingSize = parallelism + 1;

            this.chunkSize = ExternalSourceSettings.ioFillBytes(reader.minimumSegmentSize(), streamingFillHint(storageObject));
            this.chunkCharge = HeapFootprint.byteArrayBytes(chunkSize);

            this.bufferPool = new ArrayBlockingQueue<>(bufferPoolSize);
            this.buffersAllocated = new AtomicInteger(0);

            this.chunkQueue = new ArrayBlockingQueue<>(parallelism);
            this.dispatchPermits = new Semaphore(pageQueueRingSize);
            this.executor = executor;

            @SuppressWarnings("unchecked")
            ArrayBlockingQueue<Page>[] queues = (ArrayBlockingQueue<Page>[]) new ArrayBlockingQueue<?>[pageQueueRingSize];
            this.pageQueues = queues;
            for (int i = 0; i < pageQueueRingSize; i++) {
                pageQueues[i] = new ArrayBlockingQueue<>(PAGE_QUEUE_CAPACITY);
            }

            // One-task-per-chunk model: the segmentator counts as one outstanding task, plus one per
            // parser that has started (incremented at the start of {@link #consumeChunk}, decremented
            // in its finally). The previous design pre-spawned {@code parallelism} long-lived parser
            // threads that parked on {@code chunkQueue.take()} indefinitely — that pinning held an
            // executor slot per parker, deadlocking the pool on multi-file gzip globs where
            // producer-loop drivers and sub-tasks of other iterators competed for the same slots.
            this.tasksOutstanding = new AtomicInteger(1);

            this.opener = opener;
            this.readCounters = readCounters;
            this.formatCounters = formatCounters;
            this.stop = stop;

            // Gate the segmentator through the node-level admission controller so it is handed to the pool only when
            // a thread will remain free for its parser tasks; a rejection is surfaced through the firstError /
            // signalReady path. Tests that run on an isolated, generously-sized pool pass an unbounded controller,
            // which dispatches immediately (see StreamingSegmentatorAdmission#unbounded). Admission happens before
            // opener.open() so unadmitted work holds no storage permit and no pool thread.
            Runnable segmentatorTask = () -> {
                try {
                    // Already-dispatched close vs a not-yet-started task can still GET after close()
                    // if the runnable sits in the pool FIFO. finally aborts. One extra GET, not the
                    // permit×pool cycle — leave unless soak shows cancel-during-admit storms.
                    if (closed.get()) {
                        return;
                    }
                    InputStream stream;
                    try {
                        stream = Objects.requireNonNull(this.opener.open(), "opener");
                    } catch (Throwable t) {
                        openFailure.compareAndSet(null, t);
                        // Do not signalReady here: finally decrements tasksOutstanding and signals
                        // when it hits 0. Signaling now would wake the consumer into close() before
                        // that decrement, burning a 50ms poll for a task microseconds from exit.
                        return;
                    }
                    this.decompressedStream = stream;
                    if (closed.get()) {
                        return;
                    }
                    readCounters.meteredCpu(() -> runSegmentator(stream, this.chunkSize), false);
                } finally {
                    // Backstop if opener succeeded but runSegmentator was never entered (closed after
                    // open, or meteredCpu threw before the lambda). runSegmentator's own finally also
                    // calls closeStream; the CAS makes a double call a no-op.
                    closeStream();
                    // No POISON-to-parkers fan-out anymore: parser tasks are one-shot (one per chunk)
                    // and exit on their own after processing. Segmentator's done; decrement and signal
                    // so the consumer wakes if it's the last task standing (EOF condition is
                    // tasksOutstanding == 0 then currentChunk >= chunksDispatched).
                    if (tasksOutstanding.decrementAndGet() == 0) {
                        signalReady();
                    }
                }
            };
            this.admissionHandle = admission.submit(segmentatorTask, executor, this::onSegmentatorLaunchRejected);
        }

        /**
         * Records a segmentator that never started (the executor rejected it) and wakes the consumer. The
         * segmentator is counted in {@link #tasksOutstanding} at construction, so failing to launch must decrement
         * it or the consumer's EOF predicate never fires. Invoked by the admission controller on a rejection.
         */
        private void onSegmentatorLaunchRejected(RejectedExecutionException e) {
            recordFirstError(e);
            // The segmentator never ran, so opener was never invoked. closeStream is a no-op (never opened);
            // close() provides a backstop for any racing path.
            closeStream();
            if (tasksOutstanding.decrementAndGet() == 0) {
                signalReady();
            }
        }

        /**
         * Cancels an in-flight {@code newStream} GET. Safe on the closer thread: it does not
         * tear down a decoder the segmentator may still be reading.
         */
        private void cancelStorageOpen() {
            if (storageObject != null) {
                try {
                    storageObject.close();
                } catch (IOException e) {
                    logger.warn(
                        "Failed to close storage object for [{}]",
                        ExternalFailures.redactHttpUrl(storageObject.path().toString()),
                        e
                    );
                }
            }
        }

        /**
         * Releases {@link #decompressedStream} exactly once regardless of which path reaches it first
         * ({@link #runSegmentator}'s finally, {@link #onSegmentatorLaunchRejected}, or {@link #close()}
         * after tasks have exited). Always {@link StorageObject#close()} so a hung {@code newStream}
         * GET is cancelled even when {@code decompressedStream} is still null. Then closes the
         * assigned stream; the leaf decides drain vs drop. A no-op when the opener never ran
         * ({@code decompressedStream} is still null) — does not CAS {@link #streamClosed} in that case
         * so a racing segmentator can still close the stream it is about to assign.
         * <p>
         * Must run on the thread that owns the decoder (the segmentator) once a {@code DecompressedStream}
         * exists. Parse {@link #close()} cancels hung opens via {@link StorageObject#close()} and aborts
         * only the raw GET via {@link #abortTransport()}, leaving this CAS unset so this method still
         * closes gzip/zstd on the owner thread.
         */
        private void closeStream() {
            cancelStorageOpen();
            InputStream stream = decompressedStream;
            if (stream == null) {
                return;
            }
            if (streamClosed.compareAndSet(false, true)) {
                try {
                    stream.close();
                } catch (Exception e) {
                    logger.warn(
                        "Failed to release stream for [{}]",
                        storageObject != null ? ExternalFailures.redactHttpUrl(storageObject.path().toString()) : "<stream>",
                        e
                    );
                }
            }
        }

        /**
         * Wakes a segmentator blocked in {@code stream.read()} without closing a gzip/zstd decoder
         * from this thread and without claiming {@link #streamClosed}. For {@link DecompressingStorageObject}
         * that is {@code rawOwner.abortStream(raw)}; otherwise {@link StorageObject#abortStream}.
         */
        private void abortTransport() {
            InputStream stream = decompressedStream;
            if (stream == null) {
                return;
            }
            try {
                if (DecompressingStorageObject.isDecompressedStream(stream)) {
                    // Wrapper owns the raw GET even when this coordinator has no StorageObject.
                    DecompressingStorageObject.abortRawTransport(stream);
                } else if (storageObject != null) {
                    storageObject.abortStream(stream);
                } else {
                    stream.close();
                }
            } catch (Exception e) {
                logger.warn(
                    "Failed to abort transport for [{}]",
                    storageObject != null ? ExternalFailures.redactHttpUrl(storageObject.path().toString()) : "<stream>",
                    e
                );
            }
        }

        private RecordSplitter recordSplitter() {
            SegmentableFormatReader currentReader = reader;
            RecordSplitter currentSplitter = recordSplitter;
            if (currentSplitter == null || recordSplitterReader != currentReader) {
                currentSplitter = currentReader.recordSplitter(maxRecordBytes);
                recordSplitterReader = currentReader;
                recordSplitter = currentSplitter;
            }
            return currentSplitter;
        }

        private RecordTooLargeException recordTooLargeException() {
            return new RecordTooLargeException("record " + exceedsRecordLimit());
        }

        /**
         * The limit a record ran into, as a size, with the likely cause for the formats that quote: a record
         * that never ends there is usually a quote or bracket left open.
         */
        private String exceedsRecordLimit() {
            String hint = switch (reader.formatName()) {
                case "csv", "tsv" -> ", possibly an unclosed quote or bracket";
                default -> "";
            };
            return "exceeds [" + ByteSizeValue.ofBytes(maxRecordBytes) + "]" + hint;
        }

        /**
         * Raised by the segmentator when a single record exceeds {@code external_max_record_size} before a
         * boundary is found. Carried as a distinct type so {@link #runSegmentator} can branch on the
         * read policy without catching unrelated I/O errors: a strict policy rethrows it (hard fail),
         * a non-strict policy truncates the read at this point and surfaces a partial-results warning.
         * Extends {@link IOException} so that under a strict policy {@link ExternalFailures#surface}
         * still classifies it as client-class bad input (HTTP 400), exactly as before this change.
         */
        private static final class RecordTooLargeException extends IOException {
            RecordTooLargeException(String message) {
                super(message);
            }
        }

        /**
         * Surfaces a single client-visible {@code Warning} announcing that the read was truncated
         * because an undelimitable record exceeded {@code external_max_record_size}, returning only the records
         * parsed before it.
         * <p>
         * {@code recordStartByte} is the decompressed byte offset where the oversized record began —
         * i.e. the point at which good data ended — not where scanning gave up; it advances only after
         * a successful dispatch, so it is a stable "results truncated here" marker.
         * <p>
         * The message is routed through {@link WarningSinks#partialResultsWarningSink()} when present so the operator
         * can re-emit it on the driver thread and the header actually reaches the client (the segmentator
         * runs on a forked worker whose response headers are never merged back — see #835). Callers
         * without a sink (tests, benchmarks) fall back to a direct {@link HeaderWarning} on the current
         * thread. A single self-contained line is emitted (rather than the
         * {@link org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings} summary+detail pair) because
         * this is a one-shot truncation event, not a per-row skip stream.
         */
        private void emitTruncationWarning(long recordStartByte, String causeMessage) {
            String record = storageObject == null ? "Record " : "Record in [" + storageObject.path().objectName() + "] ";
            String warning = record + exceedsRecordLimit() + "; results are partial";
            Consumer<String> partialResultsWarningSink = warningSinks.partialResultsWarningSink();
            if (partialResultsWarningSink != null) {
                partialResultsWarningSink.accept(warning);
            } else {
                // No varargs: HeaderWarning treats the message as a plain string so a '{' or '}' in the
                // format-specific hint is never reinterpreted as a placeholder pattern.
                HeaderWarning.addWarning(warning);
            }
            // INFO, not WARN: a truncation under an explicit non-strict error_mode is an expected,
            // opted-into degradation (the client gets the prominent Warning above), not an actionable
            // server-side problem an operator must investigate.
            logger.info("Streaming external read truncated at byte [{}] (non-strict policy): {}", recordStartByte, causeMessage);
        }

        private void runSegmentator(InputStream stream, int chunkSize) {
            byte[] carry = null;
            int carryLen = 0;
            int chunkIndex = 0;
            // Running offset of the next chunk in the decompressed stream. Each dispatched chunk
            // covers [coverageStart, coverageStart + dispatchedLength); the sequential segmentator
            // makes these tile [0, decompressedLength) deterministically for a given (file, config),
            // so the reconciler can union them by range and dedup a sibling scan's identical chunks.
            long coverageStart = 0;

            try {
                while (closed.get() == false && firstError.get() == null) {
                    if (stop != null && stop.getAsBoolean()) {
                        stoppedEarly = true;
                        break;
                    }
                    PoolBuffer pooled;
                    try {
                        pooled = takeOrAllocateBuffer();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        // Same as dispatchChunk's permit wait: interrupt is a failure, not EOF.
                        // A silent break left producersDoneAndDrained true, so the drain completed
                        // with a prefix and no error.
                        recordFirstError(e);
                        break;
                    }
                    if (pooled == null) {
                        break;
                    }
                    byte[] buf = pooled.bytes();

                    int offset = 0;
                    if (carry != null) {
                        System.arraycopy(carry, 0, buf, 0, carryLen);
                        offset = carryLen;
                        carry = null;
                        carryLen = 0;
                    }

                    int bytesRead = readFromStream(stream, buf, offset, buf.length - offset);
                    if (bytesRead <= 0 && offset == 0) {
                        pooled.release();
                        if (closed.get() == false) {
                            reachedEof = true;
                        }
                        break;
                    }

                    int totalBytes = offset + Math.max(bytesRead, 0);
                    boolean isEof = bytesRead < 0 || totalBytes < buf.length;

                    int lastNewline = recordSplitter().findLastRecordBoundary(buf, 0, totalBytes);
                    if (lastNewline == RecordSplitter.RECORD_TOO_LARGE) {
                        // Return the pool buffer before unwinding: under a non-strict policy the segmentator
                        // stops here but the iterator keeps draining already-dispatched chunks, so the pool
                        // must not permanently lose a slot.
                        pooled.release();
                        throw recordTooLargeException();
                    }

                    if (lastNewline < 0) {
                        if (isEof) {
                            if (chunkIndex == 0) {
                                prepareFromFirstChunk(buf, totalBytes);
                            }
                            DispatchOutcome outcome = dispatchChunk(chunkIndex, coverageStart, pooled, totalBytes, true);
                            if (outcome == DispatchOutcome.SUBMITTED) {
                                chunkIndex++;
                                coverageStart += totalBytes;
                            } else {
                                if (outcome == DispatchOutcome.ABORTED) {
                                    pooled.release();
                                }
                                break;
                            }
                        } else {
                            // A record larger than the chunk size needs a temporary buffer.
                            // {@link #growUntilRecordBoundary} only copies from {@code buf}; the original pool
                            // buffer is independent of {@code grown}, so recycle it in a finally. The grow loop
                            // can throw RecordTooLargeException (cap-hit) — the dominant path for an oversized
                            // record — and under a non-strict policy the segmentator stops there while the
                            // iterator keeps draining already-dispatched chunks, so the pool must not lose a slot.
                            GrowResult result;
                            try {
                                result = growUntilRecordBoundary(stream, buf, totalBytes, chunkSize);
                            } finally {
                                pooled.release();
                            }
                            if (result == null) {
                                // close() began mid-grow: stop like the other closed checks, not as a failure.
                                break;
                            }
                            GrowBuffer grown = result.buffer();
                            byte[] grownBytes = grown.bytes();
                            DispatchOutcome outcome = DispatchOutcome.ABORTED;
                            try {
                                if (closed.get()) {
                                    break;
                                }
                                int grownNewline = result.boundary();
                                int validLen = grownNewline < 0 ? grownBytes.length : grownNewline + 1;
                                if (grownNewline >= 0) {
                                    carryLen = grownBytes.length - validLen;
                                    carry = new byte[carryLen];
                                    System.arraycopy(grownBytes, validLen, carry, 0, carryLen);
                                }
                                if (chunkIndex == 0) {
                                    prepareFromFirstChunk(grownBytes, validLen);
                                }
                                outcome = dispatchChunk(chunkIndex, coverageStart, grown, validLen, grownNewline < 0);
                                if (outcome != DispatchOutcome.SUBMITTED) {
                                    break;
                                }
                                chunkIndex++;
                                coverageStart += validLen;
                            } finally {
                                if (outcome == DispatchOutcome.ABORTED) {
                                    grown.release();
                                }
                            }
                        }
                        if (isEof) break;
                        continue;
                    }

                    // A full buffer is not EOF. Peek one byte so a file whose size equals chunkSize
                    // (clamp-to-object fill) still marks last=true. Without this, the next loop's
                    // empty read sets reachedEof after a last=false dispatch and stripe harvest
                    // stays PARTIAL_CHUNK, so warm COUNT(*) re-scans.
                    //
                    // Peek is on the decompressed segmentator stream, not a new range GET. Codecs
                    // already buffer (gzip raw inflater 64 KiB). Uncompressed fill already pulled
                    // chunkSize; the extra read() is EOF or a byte already on the HTTP buffer.
                    // Do not wrap in BufferedInputStream / PushbackInputStream: abortStream requires
                    // the exact opener instance (S3 Abortable, gzip DecompressedStream).
                    if (isEof == false) {
                        int peek = stream.read();
                        if (peek < 0) {
                            isEof = true;
                        } else {
                            int leftoverStart = lastNewline + 1;
                            int leftover = totalBytes - leftoverStart;
                            carryLen = leftover + 1;
                            carry = new byte[carryLen];
                            if (leftover > 0) {
                                System.arraycopy(buf, leftoverStart, carry, 0, leftover);
                            }
                            carry[leftover] = (byte) peek;
                        }
                    }

                    int validLen = isEof ? totalBytes : lastNewline + 1;

                    if (chunkIndex == 0) {
                        prepareFromFirstChunk(buf, validLen);
                    }
                    DispatchOutcome outcome = dispatchChunk(chunkIndex, coverageStart, pooled, validLen, isEof);
                    if (outcome == DispatchOutcome.SUBMITTED) {
                        chunkIndex++;
                        coverageStart += validLen;
                        if (isEof) break;
                    } else {
                        if (outcome == DispatchOutcome.ABORTED) {
                            pooled.release();
                        }
                        break;
                    }
                }
            } catch (RecordTooLargeException e) {
                // A single record exceeded external_max_record_size before any boundary was found. Under a strict
                // policy this stays a hard failure (the historical behavior); under a non-strict policy we
                // honor the lenient read intent by truncating the read here: stop dispatching, keep the
                // records parsed so far, and surface a client-visible partial-results warning. An
                // undelimitable record has no resumption point, so we truncate at the failure rather than
                // skip-and-continue. coverageStart is the decompressed byte offset where the oversized
                // record began (it advances only after a successful dispatch).
                if (errorPolicy.isStrict()) {
                    recordFirstError(e);
                } else {
                    // reachedEof stays false, so close() poisons the partial stats.
                    emitTruncationWarning(coverageStart, e.getMessage());
                    // Fall through to finally: leftover queued chunks are inlined there so a pinned
                    // parser pool cannot stall the consumer on missing POISON.
                }
            } catch (Exception e) {
                // close() aborts the stream to unblock a parked read(); the resulting failure is
                // teardown, not a query failure. LIMIT / cancellation already has its rows.
                if (closed.get() == false) {
                    recordFirstError(e);
                }
            } finally {
                // Parser tasks may sit behind a pinned pool thread and never run. Inline whatever is
                // still queued so EOF (including non-strict truncation) does not depend on those tasks.
                inlineLeftoverQueuedChunks();
                closeStream();
            }
        }

        /**
         * Does the once-per-file work that needs the file's leading bytes, before any chunk is dispatched.
         * <p>
         * The file's schema is inferred and bound onto the reader so chunks 1..N parse against one answer
         * rather than re-inferring per chunk (or, for CSV, reading a data row as a header). This runs whether
         * or not the planner resolved a schema: where it did, the reader merges the two and the bound schema
         * wins on type, so the inference cannot retype a column — it only contributes columns the projection
         * does not name, which some readers need in order to decode the ones it does.
         * <p>
         * A header-bearing file bound against a pinned schema additionally has to tell later chunks what its
         * columns are called, since only chunk 0 can see the header.
         */
        private void prepareFromFirstChunk(byte[] buffer, int length) throws IOException {
            // Capture before binding: the header names must come from the reader as the planner configured it,
            // not from one already swapped for a schema inferred from this chunk.
            if (readSchema != null && readSchema.isEmpty() == false && reader.readsHeaderLine()) {
                captureFileHeaderColumns(buffer, length);
            }
            bindInferredSchema(buffer, length);
        }

        /**
         * Infers the schema from the first chunk and swaps {@link #reader} for the schema-bound variant
         * returned by {@link FormatReader#withSchema(List)}, so parser threads skip per-chunk inference.
         * Same approach as ClickHouse / DuckDB / Spark.
         * <p>
         * Which width this resolve is held to turns on whether the planner settled a schema for this split,
         * and {@link #readSchema} is the only place that answer is: a settled schema puts the reader on the
         * ceiling {@code schema_max_fields} may be raised to, since the resolve is then only locating that
         * schema's columns, and no settled schema leaves it on {@code schema_max_fields} itself.
         * <p>
         * The reader as the factory configured it carries the query's <em>projection</em> of the settled schema
         * ({@code FileSourceFactory} binds {@code context.attributes()}), which neither says a schema is settled
         * nor says one is not: it is empty when the optimizer pruned
         * every column ({@code COUNT(*)}) even though the planner settled one, and non-empty on a read with no
         * pin at all, where the file's own schema is what this inference resolves. A reader left to read its own
         * {@code resolvedSchema} would cap the file by what the query asked for - refusing a file under
         * {@code COUNT(*)} that it reads under a {@code KEEP}, and admitting one up to the ceiling where the cap
         * should hold it.
         * <p>
         * So the width is taken off {@link #readSchema} in both directions: the settled schema when there is
         * one, and nothing when there is not, which leaves the reader on {@code schema_max_fields} - correct,
         * because then this inference is resolving the schema the read uses. The pin is all that is read, never
         * where it came from and never what the query projected out of it.
         */
        private void bindInferredSchema(byte[] buffer, int length) throws IOException {
            ByteArrayStorageObject firstChunkObj = chunkStorageObject(0, buffer, 0, length);
            boolean settled = readSchema != null && readSchema.isEmpty() == false;
            FormatReader resolving = reader.withSchema(settled ? readSchema : null);
            SourceMetadata metadata = resolving.metadata(firstChunkObj);
            List<Attribute> schema = metadata == null ? null : metadata.schema();
            if (schema == null) {
                return;
            }
            FormatReader bound = reader.withSchema(schema);
            if (bound == reader) {
                return;
            }
            if (bound instanceof SegmentableFormatReader segBound) {
                // A settled schema lifted the width above schema_max_fields, so what was bound can be as wide as
                // the file. Charge it. Same condition as the width choice above, read off the same field, so the charge
                // cannot be skipped on a read the cap did not bound: without a settled schema the resolve runs on
                // schema_max_fields and the cap bounds what is bound here already.
                if (settled) {
                    long bytes = 0;
                    for (Attribute attribute : schema) {
                        bytes += HeapEstimates.columnBytes(attribute.name().length());
                    }
                    chargeRetainedSchema(bytes);
                }
                this.reader = segBound;
            } else {
                throw new IllegalStateException(
                    "FormatReader#withSchema returned a non-SegmentableFormatReader: " + bound.getClass().getName()
                );
            }
        }

        /**
         * Charges {@code bytes} to {@link #breaker} for the rest of the read, refunded by {@link #close()}. A charge that
         * lands after a close that has already refunded (the segmentator racing a close that stopped waiting early)
         * undoes itself instead of leaking.
         */
        private void chargeRetainedSchema(long bytes) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, RETAINED_SCHEMA_BREAKER_LABEL);
            long current;
            do {
                current = retainedSchemaBytes.get();
                if (current == RETAINED_SCHEMA_CLOSED_MARKER) {
                    breaker.addWithoutBreaking(-bytes);
                    return;
                }
            } while (retainedSchemaBytes.compareAndSet(current, current + bytes) == false);
        }

        /**
         * Reads the file's header column names from chunk 0 so chunks 1..N can bind the pinned schema by name.
         * <p>
         * Only when the planner bound a schema; otherwise the reader reads its own header. Chunk 0 always reads its own
         * header and ignores what is captured here.
         * <p>
         * Runs on the segmentator thread before any chunk is dispatched, so every parser sees a fully
         * populated value. Failure is not fatal: chunks 1..N then find no names and fail loudly rather than
         * binding by position, which would shift every column silently.
         */
        private void captureFileHeaderColumns(byte[] buffer, int length) {
            if (fileHeaderColumns != null) {
                return;
            }
            try {
                List<String> columns = reader.fileHeaderColumns(chunkStorageObject(0, buffer, 0, length));
                // An empty list means chunk 0 holds no whole header line (a skip_rows or comment run longer than the chunk, or
                // a header the chunk's end cut short), which says nothing about the file: it stays unset so later chunks
                // fail loudly, as the javadoc above promises.
                if (columns != null && columns.isEmpty() == false) {
                    long bytes = 0;
                    for (String name : columns) {
                        bytes += HeapEstimates.stringBytes(name);
                    }
                    chargeRetainedSchema(bytes);
                    fileHeaderColumns = columns;
                }
            } catch (CircuitBreakingException e) {
                // A breaker trip is the real answer (429); swallowing it would turn it into every later chunk
                // failing with "no header columns".
                throw e;
            } catch (IOException | RuntimeException e) {
                // Every later chunk will now fail with "no header columns", which says nothing about why they
                // are missing. Log the real cause at WARN so the two can be connected — this is the only place
                // it is visible.
                logger.warn(
                    "could not read header columns from the first chunk of [{}]",
                    storageObject == null ? "<stream>" : ExternalFailures.redactHttpUrl(storageObject.path().toString()),
                    e
                );
            }
        }

        /**
         * Acquires a dispatch permit and enqueues {@code buffer} for parsers, inlining the FIFO head
         * when a permit or queue slot is not immediately available so the segmentator never parks
         * behind a parser task that cannot run.
         * <p>
         * Never {@code put}s a chunk and then parses that same chunk inline: the inlined chunk is
         * always the current FIFO head, which was offered with a matching {@code execute}. That leftover
         * task may empty-poll, or it may pick up a later chunk that has been offered but not yet counted
         * in {@link #chunksDispatched}. {@link #pageReadyNow()} must ignore pages from uncounted chunks.
         * Rejected {@code execute} does not increment {@link #tasksOutstanding}.
         *
         * @return {@link DispatchOutcome#SUBMITTED} if a parser task was submitted (caller must not
         *         release {@code buffer}); {@link DispatchOutcome#ABORTED} if dispatch stopped before
         *         the chunk was queued (caller must {@link ChunkBuffer#release()} {@code buffer});
         *         {@link DispatchOutcome#QUEUED_FAILED} if the chunk was queued but {@code execute}
         *         was rejected (leftover drain {@link #consumeChunk}s it — parse no-ops on firstError
         *         and still POISONs; caller must not release).
         */
        private DispatchOutcome dispatchChunk(int index, long coverageStart, ChunkBuffer buffer, int length, boolean last) {
            Chunk chunk = new Chunk(index, coverageStart, buffer, length, last);
            while (true) {
                if (abortDispatch()) {
                    return DispatchOutcome.ABORTED;
                }
                if (dispatchPermits.tryAcquire() == false) {
                    if (runOneQueuedInline()) {
                        continue;
                    }
                    try {
                        dispatchPermits.acquire();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        recordFirstError(e);
                        return DispatchOutcome.ABORTED;
                    }
                    if (abortDispatch()) {
                        dispatchPermits.release();
                        return DispatchOutcome.ABORTED;
                    }
                } else if (abortDispatch()) {
                    dispatchPermits.release();
                    return DispatchOutcome.ABORTED;
                }
                if (chunkQueue.offer(chunk) == false) {
                    dispatchPermits.release();
                    runOneQueuedInline();
                    continue;
                }
                IntConsumer afterOffer = afterOfferBeforeDispatchCount;
                if (afterOffer != null) {
                    afterOffer.accept(index);
                }
                chunksDispatched.incrementAndGet();
                // Wake any consumer that was previously parked at currentChunk == chunksDispatched.
                signalReady();
                // Spawn one parser task for this chunk. The task is one-shot (process + exit) so its
                // executor slot is released as soon as the chunk is parsed. Increment happens at the
                // start of {@link #consumeChunk}, not here: a rejection must not leave a stuck count.
                try {
                    executor.execute(this::runParserOnce);
                } catch (RejectedExecutionException e) {
                    recordFirstError(e);
                    return DispatchOutcome.QUEUED_FAILED;
                }
                if (last && closed.get() == false) {
                    reachedEof = true;
                }
                return DispatchOutcome.SUBMITTED;
            }
        }

        private enum DispatchOutcome {
            SUBMITTED,
            ABORTED,
            QUEUED_FAILED
        }

        /** {@code true} when dispatch must stop and the caller must release an unqueued buffer. */
        private boolean abortDispatch() {
            if (closed.get() || firstError.get() != null) {
                return true;
            }
            if (stop != null && stop.getAsBoolean()) {
                stoppedEarly = true;
                return true;
            }
            return false;
        }

        /**
         * First writer of {@link #firstError} also wakes a segmentator parked in
         * {@link #dispatchPermits}{@code .acquire()} and the consumer {@link #waitForReady}.
         * Extra permits on this per-iterator semaphore are harmless.
         */
        private void recordFirstError(Throwable t) {
            if (firstError.compareAndSet(null, t)) {
                dispatchPermits.release();
                signalReady();
            }
        }

        /**
         * Parses queued chunks on the calling (segmentator) thread so leftover work does not wait
         * for parser tasks that may never run. Continues after {@link #firstError}: {@link #consumeChunk}
         * skips parse but still POISONs so permits are released without waiting for {@link #close()}.
         * Stops when the queue is empty or {@link #closed}.
         */
        private void inlineLeftoverQueuedChunks() {
            while (closed.get() == false && runOneQueuedInline()) {
                // drain
            }
        }

        /**
         * Parses the FIFO head on the calling (segmentator) thread. Returns {@code false} when the
         * queue is empty so the caller can block on a permit or buffer instead of spinning.
         */
        private boolean runOneQueuedInline() {
            Chunk chunk = chunkQueue.poll();
            if (chunk == null) {
                return false;
            }
            consumeChunk(chunk);
            return true;
        }

        /**
         * One-shot parser: takes one queued chunk, parses it, emits its pages and POISON, and exits.
         * An empty poll is the usual inline-steal case: {@link #runOneQueuedInline} already parsed the
         * FIFO head this task was submitted for. A leftover task can also poll a later chunk that has
         * been offered but not yet counted; {@link #pageReadyNow()} treats that slot as not ready until
         * {@link #chunksDispatched} catches up.
         */
        void runParserOnce() {
            consumeChunk(chunkQueue.poll());
        }

        /**
         * Parses {@code chunk} if non-null. Increments {@link #tasksOutstanding} only for a real chunk
         * so a submitted leftover that empty-polls after {@link #runOneQueuedInline} stole the FIFO
         * head cannot flip {@link StreamingParallelIterator#isExhausted()} after drain (#164484).
         * A null chunk is that orphan empty-poll: no page, no POISON, no counter.
         */
        private void consumeChunk(@Nullable Chunk chunk) {
            if (chunk == null) {
                Runnable afterPoll = afterEmptyPoll;
                if (afterPoll != null) {
                    afterPoll.run();
                }
                return;
            }
            tasksOutstanding.incrementAndGet();
            ArrayBlockingQueue<Page> queue = pageQueues[chunk.index % pageQueueRingSize];
            try {
                if (closed.get() || firstError.get() != null) {
                    return;
                }
                parseChunk(chunk, queue);
            } catch (Exception e) {
                recordFirstError(e);
            } finally {
                chunk.buffer.release();
                putPoisonAndSignal(queue);
                if (tasksOutstanding.decrementAndGet() == 0) {
                    signalReady();
                }
            }
        }

        private void parseChunk(Chunk chunk, ArrayBlockingQueue<Page> queue) throws Exception {
            ByteArrayStorageObject chunkObj = chunkStorageObject(chunk.index, chunk.buffer.bytes(), 0, chunk.length);
            // - firstSplit: only chunk 0 carries the file's leading bytes (header for CSV).
            // - lastSplit: every chunk is aligned to a record boundary by the segmentator, so
            // line-oriented readers (NDJSON) can skip TrimLastPartialLineInputStream.
            // - recordAligned: chunks always start on a record boundary, so readers skip the
            // "drop leading partial line" workaround used for byte-range macro-splits.
            // statsBaseOffset is this chunk's decompressed-stream offset; the reader attributes each
            // record to its canonical stripe (floor((base + recordOffsetInChunk) / stripeSize)) and
            // emits one per-stripe contribution. Stripe addressing is a pure stats overlay here — the
            // chunk's bytes and boundaries are exactly what the segmentator produced, untouched.
            // File-global byte offset of this chunk's first byte. Both the reader's record-offset
            // base (splitStartByte) and the canonical-stripe attribution base (stats) are file-global
            // and must be the SAME value on a record-aligned chunk — otherwise a parallel macro-split
            // (baseFileOffset > 0) attributes records to stream-local stripes, misaligning siblings on
            // the file-global grid. Mirrors the serial branch's .splitStartByte/.stats(baseFileOffset).
            long chunkFileGlobalStart = baseFileOffset + chunk.coverageStart();
            FormatReadContext ctx = FormatReadContext.builder()
                .projectedColumns(projectedColumns)
                .batchSize(batchSize)
                .errorPolicy(errorPolicy)
                .firstSplit(chunk.index == 0)
                .lastSplit(true)
                .recordAligned(true)
                .readSchema(readSchema)
                // Chunk 0 carries the file's header and reads it directly; later chunks cannot see it,
                // so hand them the names read from chunk 0 rather than leaving them to bind by position.
                .fileHeaderColumns(chunk.index == 0 ? null : fileHeaderColumns)
                .splitStartByte(chunkFileGlobalStart)
                .maxRecordBytes(maxRecordBytes)
                .stats(chunkFileGlobalStart, statsStripeSize, chunk.last())
                .statsColumnScope(statsColumnScope)
                .statsMaxExtremumBytes(statsMaxExtremumBytes)
                .statsStripeSink(stripeStaging)
                .informationalWarningSink(warningSinks.informationalWarningSink())
                .readCounters(formatCounters)
                .build();
            // Bind the consumer-owned sink on this worker so the reader's close hook reaches the
            // same map the consumer-thread StatsCapturingIterator binds. The pages iterator is
            // opened inside the bound's try-with-resources so a failing reader.read still restores
            // the previous ThreadLocal binding — workers in this executor are reused across queries,
            // and a leaked binding would route subsequent tasks' record() calls into the prior
            // query's sink. The reader now stamps stripe addressing itself, so the sink no longer
            // carries a coverage.
            ExternalStatsCapture.Handle bound = captureSink != null ? ExternalStatsCapture.bind(captureSink) : () -> {};
            readCounters.meteredCpu((() -> pagesReadLoop(bound, chunkObj, ctx, queue)));
        }

        private void pagesReadLoop(
            ExternalStatsCapture.Handle bound,
            ByteArrayStorageObject chunkObj,
            FormatReadContext ctx,
            ArrayBlockingQueue<Page> queue
        ) throws IOException, InterruptedException {
            try (bound) {
                try (CloseableIterator<Page> pages = reader.read(chunkObj, ctx)) {
                    while (pages.hasNext()) {
                        if (firstError.get() != null || closed.get()) {
                            break;
                        }
                        putPageAndSignal(queue, pages.next());
                    }
                }
            }
        }

        /**
         * Returns a pooled buffer, or a newly charged one while the pool is below capacity, or {@code null}
         * once {@link #close()} has begun. The first buffer is an ungated {@link NodeByteBudget#add} floor.
         * Later buffers {@link NodeByteBudget#tryAdmit}; a refuse is treated as pool-full (inline or take).
         */
        private PoolBuffer takeOrAllocateBuffer() throws InterruptedException {
            PoolBuffer buf = keepUnlessAborting(bufferPool.poll());
            if (buf != null) {
                return buf;
            }
            if (abortDispatch()) {
                return null;
            }
            // Charge first, then claim the slot with a CAS, so the tally only ever counts charges that
            // landed: a breaker trip leaves nothing to roll back, and close() refunds exactly the tally.
            // A failed CAS means close() swapped in POOL_CLOSED_MARKER (or another allocator claimed the slot),
            // so the charge is undone and the state re-read. An allocation failure after a successful
            // claim leaves the charge counted for close() to refund.
            while (true) {
                int allocated = buffersAllocated.get();
                if (allocated == POOL_CLOSED_MARKER || abortDispatch()) {
                    return null;
                }
                if (allocated >= bufferPoolSize) {
                    return waitForRecycledBuffer();
                }
                NodeByteBudget.Hold extraHold = null;
                boolean floor = false;
                if (byteBudget != null) {
                    if (allocated > 0) {
                        extraHold = byteBudget.tryAdmit(chunkSize);
                        if (extraHold == null) {
                            return waitForRecycledBuffer();
                        }
                    } else {
                        byteBudget.add(chunkSize);
                        floor = true;
                    }
                }
                try {
                    breaker.addEstimateBytesAndMaybeBreak(chunkCharge, "streaming-parse-chunk-buffer");
                } catch (RuntimeException e) {
                    undoByteBudgetCharge(floor, extraHold);
                    throw e;
                }
                if (buffersAllocated.compareAndSet(allocated, allocated + 1)) {
                    if (extraHold != null) {
                        extraBufferHolds.add(extraHold);
                        // Close already swept an empty queue: refund this hold ourselves.
                        // Hold.close() is idempotent if close polls it between add and this check.
                        if (buffersAllocated.get() == POOL_CLOSED_MARKER || closed.get()) {
                            extraHold.close();
                        }
                    }
                    if (abortDispatch()) {
                        new PoolBuffer().release();
                        return null;
                    }
                    return new PoolBuffer();
                }
                breaker.addWithoutBreaking(-chunkCharge);
                undoByteBudgetCharge(floor, extraHold);
            }
        }

        /**
         * Inline queued chunks so a parser can recycle a buffer, then poll. Used when the pool is at
         * capacity or {@link NodeByteBudget#tryAdmit} refused an extra buffer.
         */
        private PoolBuffer waitForRecycledBuffer() throws InterruptedException {
            while (abortDispatch() == false && chunkQueue.isEmpty() == false) {
                if (runOneQueuedInline() == false) {
                    break;
                }
                PoolBuffer buf = keepUnlessAborting(bufferPool.poll());
                if (buf != null) {
                    return buf;
                }
            }
            if (buffersAllocated.get() == POOL_CLOSED_MARKER || abortDispatch()) {
                return null;
            }
            // Poll rather than take() so firstError/close abort without waiting for a parser
            // to return a buffer. Same 50ms cadence as close()'s tasksOutstanding wait.
            while (abortDispatch() == false) {
                if (buffersAllocated.get() == POOL_CLOSED_MARKER) {
                    return null;
                }
                PoolBuffer buf = keepUnlessAborting(bufferPool.poll(50, TimeUnit.MILLISECONDS));
                if (buf != null) {
                    return buf;
                }
            }
            return null;
        }

        /** Rolls back a floor {@link NodeByteBudget#add} or an extra {@link NodeByteBudget.Hold} that did not land a pool slot. */
        private void undoByteBudgetCharge(boolean floor, @Nullable NodeByteBudget.Hold extraHold) {
            if (byteBudget == null) {
                return;
            }
            if (floor) {
                byteBudget.release(chunkSize);
            } else if (extraHold != null) {
                extraHold.close();
            }
        }

        /**
         * Recycle {@code buf} and abort when dispatch has already failed or closed, so an inline
         * {@link #consumeChunk} that records {@link #firstError} cannot hand the recycled buffer
         * back to the segmentator for another upstream read.
         */
        private PoolBuffer keepUnlessAborting(PoolBuffer buf) {
            if (buf == null) {
                return null;
            }
            if (abortDispatch()) {
                buf.release();
                return null;
            }
            return buf;
        }

        /**
         * A chunk's backing array. Whoever finishes with it calls {@link #release()}; the buffer itself knows
         * whether that means returning it to the pool or refunding its breaker charge, so callers never need to.
         */
        private sealed interface ChunkBuffer permits PoolBuffer, GrowBuffer {
            byte[] bytes();

            void release();
        }

        /**
         * A {@link #chunkSize} array from {@link #bufferPool}; its {@link #chunkCharge} is counted in
         * {@link #buffersAllocated}.
         */
        private final class PoolBuffer implements ChunkBuffer {
            private final byte[] bytes = new byte[chunkSize];

            @Override
            public byte[] bytes() {
                return bytes;
            }

            /**
             * Returns this buffer for reuse, also after close: a release after close (a parser's {@code finally}
             * or close's drain) is what wakes a segmentator parked in {@code bufferPool.poll}.
             */
            @Override
            public void release() {
                bufferPool.offer(this);
            }
        }

        /** An array the grow loop allocated for a record larger than {@link #chunkSize}, charged to {@link #breaker}. */
        private final class GrowBuffer implements ChunkBuffer {
            private final byte[] bytes;
            private final long charge;

            private GrowBuffer(byte[] bytes, long charge) {
                this.bytes = bytes;
                this.charge = charge;
            }

            @Override
            public byte[] bytes() {
                return bytes;
            }

            /** Refunds the breaker and byte-budget charge; a no-op if {@link #close()} or an earlier release already did. */
            @Override
            public void release() {
                if (growBuffers.remove(this)) {
                    breaker.addWithoutBreaking(-charge);
                    if (byteBudget != null) {
                        byteBudget.release(bytes.length);
                    }
                }
            }
        }

        /**
         * Allocates a grow buffer of {@code length} bytes holding a copy of the first {@code copyLen}
         * bytes of {@code from}. The array's {@linkplain HeapFootprint#byteArrayBytes(long) heap footprint}
         * is charged to {@link #breaker} before it is allocated and stays
         * charged until {@link GrowBuffer#release()} or {@link #close()} releases it. The breaker sees the grow
         * loop's peak: the old and the new array are both live while one is copied into the other.
         * Returns {@code null} once {@link #close()} has begun, refunding an allocation that raced it.
         */
        private GrowBuffer newGrowBuffer(byte[] from, int copyLen, int length) {
            if (closed.get()) {
                return null;
            }
            if (byteBudget != null) {
                byteBudget.add(length);
            }
            long charge = HeapFootprint.byteArrayBytes(length);
            try {
                breaker.addEstimateBytesAndMaybeBreak(charge, GROW_BUFFER_BREAKER_LABEL);
            } catch (RuntimeException e) {
                if (byteBudget != null) {
                    byteBudget.release(length);
                }
                throw e;
            }
            byte[] bytes;
            try {
                bytes = new byte[length];
                System.arraycopy(from, 0, bytes, 0, copyLen);
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-charge);
                if (byteBudget != null) {
                    byteBudget.release(length);
                }
                throw t;
            }
            GrowBuffer buf = new GrowBuffer(bytes, charge);
            growBuffers.add(buf);
            // Register before checking closed so either close's sweep or this allocator releases the charge.
            if (closed.get()) {
                buf.release();
                return null;
            }
            return buf;
        }

        /**
         * Replaces grow buffer {@code buf} with a new one of {@code length} bytes carrying its first
         * {@code copyLen} bytes, releasing {@code buf}. On failure, or a {@code null} return once
         * {@link #close()} has begun, {@code buf} is left charged for the caller to release.
         */
        private GrowBuffer resizeGrowBuffer(GrowBuffer buf, int copyLen, int length) {
            if (length == buf.bytes().length) {
                return buf;
            }
            GrowBuffer resized = newGrowBuffer(buf.bytes(), copyLen, length);
            if (resized != null) {
                buf.release();
            }
            return resized;
        }

        private static int readFromStream(InputStream stream, byte[] buf, int offset, int length) throws IOException {
            int totalRead = 0;
            while (totalRead < length) {
                int n = stream.read(buf, offset + totalRead, length - totalRead);
                if (n < 0) {
                    return totalRead == 0 ? -1 : totalRead;
                }
                totalRead += n;
            }
            return totalRead;
        }

        /**
         * Reads from {@code stream} into a grow buffer seeded with the first {@code existingLen} bytes of
         * {@code existing} until a raw {@code \n}, {@code \r}, EOF, or {@link #maxRecordBytes}, growing by
         * {@code growBy} each time it fills. Growth is clamped to the cap so the caller can check the
         * format-aware boundary before deciding whether a full buffer holds an oversized record.
         * The returned array is a grow buffer, trimmed to the bytes read, or {@code null} once {@link #close()} has begun.
         */
        private GrowBuffer growUntilNewline(InputStream stream, byte[] existing, int existingLen, int growBy) throws IOException {
            GrowBuffer grown = newGrowBuffer(existing, existingLen, (int) Math.min((long) existingLen + growBy, maxRecordBytes));
            if (grown == null) {
                return null;
            }
            boolean success = false;
            try {
                int offset = existingLen;
                while (true) {
                    byte[] bytes = grown.bytes();
                    int n = stream.read(bytes, offset, bytes.length - offset);
                    if (n < 0) {
                        GrowBuffer result = resizeGrowBuffer(grown, offset, offset);
                        if (result == null) {
                            return null;
                        }
                        success = true;
                        return result;
                    }
                    for (int i = offset; i < offset + n; i++) {
                        if (bytes[i] == '\n' || bytes[i] == '\r') {
                            GrowBuffer result = resizeGrowBuffer(grown, offset + n, offset + n);
                            if (result == null) {
                                return null;
                            }
                            success = true;
                            return result;
                        }
                    }
                    offset += n;
                    if (offset >= bytes.length) {
                        if (bytes.length >= maxRecordBytes) {
                            success = true;
                            return grown;
                        }
                        GrowBuffer resized = resizeGrowBuffer(grown, offset, (int) Math.min((long) bytes.length + growBy, maxRecordBytes));
                        if (resized == null) {
                            return null;
                        }
                        grown = resized;
                    }
                }
            } finally {
                if (success == false) {
                    grown.release();
                }
            }
        }

        private record GrowResult(GrowBuffer buffer, int boundary) {}

        /**
         * Like {@link #growUntilNewline} but keeps growing until the accumulated buffer contains at
         * least one record boundary (as determined by {@link RecordSplitter#findLastRecordBoundary}).
         * Multi-line quoted fields may contain {@code \n} or {@code \r} bytes that are not record boundaries; this
         * method avoids splitting in the middle of such a field.
         * <p>
         * The inner loop uses {@link #growUntilNewline} to stop at raw line endings, then the
         * format-aware splitter decides whether they terminate a record. Embedded line endings in
         * quoted fields cause the boundary check to return {@code -1} and growth to continue.
         * At the cap, one additional byte distinguishes an oversized record from a record ending
         * at EOF exactly at the cap.
         * <p><strong>Note on memory:</strong> no grow buffer exceeds {@code maxRecordBytes}: the pre-check
         * rejects an oversized initial record and {@link #growUntilNewline} clamps each allocation. Every grow buffer
         * is charged to {@link #breaker}; the returned one stays charged until {@link GrowBuffer#release()} drops
         * it after the chunk it backs is parsed.
         *
         * @return a {@link GrowResult} carrying both the grown buffer and the pre-computed boundary
         *         index, so callers can avoid a redundant boundary rescan, or {@code null} once {@link #close()} has begun
         */
        private GrowResult growUntilRecordBoundary(InputStream stream, byte[] existing, int existingLen, int growBy) throws IOException {
            // existing is the caller's pool buffer; buf is the latest grow buffer, which this method owns until it
            // returns it, or null while nothing has been grown yet.
            GrowBuffer buf = null;
            int len = existingLen;
            boolean success = false;
            try {
                while (true) {
                    if (closed.get()) {
                        return null;
                    }
                    // A pool buffer can exceed the record cap; reject it before copying into a grow buffer.
                    if (len > maxRecordBytes) {
                        throw recordTooLargeException();
                    }
                    if (len == maxRecordBytes) {
                        if (stream.read() >= 0) {
                            throw recordTooLargeException();
                        }
                        GrowBuffer last = buf == null ? newGrowBuffer(existing, len, len) : buf;
                        if (last == null) {
                            return null;
                        }
                        success = true;
                        return new GrowResult(last, -1);
                    }
                    GrowBuffer grown = growUntilNewline(stream, buf == null ? existing : buf.bytes(), len, growBy);
                    if (grown == null) {
                        return null;
                    }
                    if (buf != null) {
                        buf.release();
                    }
                    buf = grown;
                    byte[] bytes = grown.bytes();
                    if (bytes.length == len) {
                        success = true;
                        return new GrowResult(grown, -1);
                    }
                    // Rescans the whole grown buffer each iteration; total work is O(n^2), bounded by maxRecordBytes.
                    int boundary = recordSplitter().findLastRecordBoundary(bytes, 0, bytes.length);
                    if (boundary == RecordSplitter.RECORD_TOO_LARGE) {
                        throw recordTooLargeException();
                    }
                    if (boundary >= 0) {
                        success = true;
                        return new GrowResult(grown, boundary);
                    }
                    len = bytes.length;
                }
            } finally {
                if (success == false && buf != null) {
                    buf.release();
                }
            }
        }

        /**
         * Puts {@code page} on {@code queue} and wakes any consumer parked on {@link #waitForReady()}.
         * <p>
         * <strong>The {@link #signalReady()} call here is load-bearing — do not remove it.</strong>
         * The consumer registers a listener with {@link #waitForReady()} when {@code pageQueues[slot]}
         * is empty AND the chunk for {@code slot} hasn't finished producing. The signal here is what
         * transitions the listener from pending to fired — without it the consumer would park
         * indefinitely while pages accumulate in the queue. The post-publish signal is also necessary
         * for the case where the parser fills {@code pageQueues[slot]} to {@link #PAGE_QUEUE_CAPACITY}:
         * {@code queue.put} would block, and if the consumer hasn't been woken to start draining there
         * is no one to free a slot. Signaling on every page put (one cheap {@code AtomicReference.getAndSet})
         * is the simplest correct choice; consolidating to "signal only on 0→1 transitions" is a valid
         * optimization but requires careful coordination with consumer-side state, so we don't bother —
         * the overhead is negligible compared to parse cost.
         */
        private void putPageAndSignal(ArrayBlockingQueue<Page> queue, Page page) throws InterruptedException {
            queue.put(page);
            signalReady();
        }

        /**
         * Enqueues the POISON sentinel on {@code queue} and wakes any consumer parked on
         * {@link #waitForReady()}. The {@link #signalReady()} call here is load-bearing:
         * POISON is the consumer's signal that a chunk's pages are fully drained; if the consumer
         * is parked on {@code waitForReady} when the parser exits normally (typical case for tiny
         * chunks emitting zero pages), the POISON signal is what unblocks the consumer to advance
         * {@code currentChunk} and release a dispatchPermit. Without this signal a healthy parse can
         * stall after the last chunk in a slot.
         * <p>
         * {@link InterruptedException} during {@code queue.put} is retried while the iterator is
         * open. Once {@link #closed}, the put is skipped: close drains remaining slot pages, so a
         * stuck put would never complete. An iterator abandoned without {@code close()} can pin
         * the parser in {@code queue.put} until the slot drains — a caller leak, not this loop.
         */
        private void putPoisonAndSignal(ArrayBlockingQueue<Page> queue) {
            boolean interrupted = false;
            try {
                while (true) {
                    try {
                        queue.put(POISON);
                        return;
                    } catch (InterruptedException ie) {
                        interrupted = true;
                        if (closed.get()) {
                            return;
                        }
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
                signalReady();
            }
        }

        /**
         * Blocks until a page is available or EOF, preserving the standard {@link java.util.Iterator} contract
         * for synchronous consumers (test code, generic CloseableIterator users). Async consumers
         * (the producer-loop in {@code AsyncExternalSourceOperatorFactory}) bypass this block by
         * calling {@link #waitForReady()} first, then either drain via this method (now non-spinning
         * because the page is already there) or yield their executor thread when the listener isn't
         * yet done. Internally implemented via the same {@link #waitForReady()} signal so the wait
         * is event-driven (no busy-poll on the thread), and {@link #takeNextPage()} is non-blocking
         * (single peek, advance through one POISON if encountered, return).
         */
        @Override
        public boolean hasNext() {
            // Closed short-circuits before checkError, so close-then-hasNext swallows openFailure.
            // Production drain uses tryAdvance first (which throws). Do not assert 403/404 via this path.
            if (closed.get()) {
                return false;
            }
            if (buffered != null) {
                return true;
            }
            while (true) {
                buffered = takeNextPage();
                if (buffered != null) {
                    return true;
                }
                // takeNextPage returned null. Could be: (a) EOF, (b) "no page yet, more coming", or
                // (c) just advanced past POISON into an empty slot whose chunk is still parsing.
                // We must NOT conclude EOF based solely on waitForReady being done — that listener
                // could have fired because a POISON landed (transitioning peek != null → true), and
                // takeNextPage just consumed that POISON. Only conclude EOF when waitForReady is
                // done AND the EOF condition itself holds (no more chunks, all tasks finished).
                SubscribableListener<Void> ready = waitForReady();
                if (ready.isDone()) {
                    buffered = takeNextPage();
                    if (buffered != null) {
                        return true;
                    }
                    if (producersDoneAndDrained()) {
                        return false;
                    }
                    // Not EOF — page may have advanced past POISON; loop to re-register a listener
                    // for the next state transition.
                    continue;
                }
                CountDownLatch latch = new CountDownLatch(1);
                ready.addListener(ActionListener.running(latch::countDown));
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while waiting for streaming parallel parse results", e);
                }
                if (closed.get()) {
                    return false;
                }
                // Loop: re-poll takeNextPage. The signal that fired ready may have been for a page
                // that's now in the current slot, or for a transition we still need to drain past.
            }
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
            if (buffered != null) {
                Page result = buffered;
                buffered = null;
                return result;
            }
            // Skip POISON before the closed check so a concurrent close still releases dispatch
            // permits. takeNextPage() repeats skip+checkError; that is idle on the live path.
            skipDrainedPoison();
            checkError();
            if (closed.get()) {
                checkError();
                return null;
            }
            // Same bounded POISON-then-next-slot loop as {@link #takeNextPage}: a lone POISON is not
            // async EOF. Returning null here with a page already in the next slot used to make
            // {@code tryAdvanceOrPark} treat the gap as terminal; {@link #isExhausted()} keeps the
            // drain retrying until producers are done.
            return takeNextPage();
        }

        /**
         * Consumer-thread only: may skip POISON and mutate {@code currentChunk}/{@code dispatchPermits}.
         */
        @Override
        public boolean isExhausted() {
            checkError();
            return closed.get() || producersDoneAndDrained();
        }

        /**
         * Returns {@code true} when {@link #hasNext()} can run without blocking on upstream
         * production: a real page is available at the head of the current slot, EOF has been reached,
         * an error has been recorded, or the iterator is closed.
         * <p>
         * A lone {@code POISON} end-of-chunk marker is <em>not</em> readiness. Reporting ready on a
         * bare POISON was the multi-file text-read deadlock: the async producer-loop drain saw
         * {@code waitForReady().isDone()}, called {@link #hasNext()}, which advanced past the POISON
         * into an empty, still-parsing slot and BLOCKED on the parser latch — pinning its executor
         * thread while the parser it waited for was queued behind it on the same pool. We instead
         * {@link #skipDrainedPoison() consume the POISON here} (advancing and freeing a dispatch permit
         * exactly as {@code takeNextPage} would) so readiness reflects a genuine page or terminal EOF;
         * the drain then parks on {@link #waitForReady()} across the inter-chunk gap rather than
         * blocking, and resumes via {@link #signalReady()} when the next chunk's first page lands.
         */
        private boolean isReadyNow() {
            if (closed.get() || buffered != null || firstError.get() != null || openFailure.get() != null) {
                return true;
            }
            if (pageReadyNow()) {
                return true;
            }
            if (tasksOutstanding.get() != 0) {
                return false;
            }
            // Producers have exited: chunksDispatched is final. Re-peek so a page that landed in the
            // empty-slot window is readiness, not a lost signal after the last signalReady.
            return pageReadyNow() || currentChunk >= chunksDispatched.get();
        }

        /**
         * EOF: every producer has exited and every dispatched chunk is consumed. Read
         * {@code tasksOutstanding} first — a 0 means the segmentator has exited, so
         * {@code chunksDispatched} afterwards is final. Re-skip POISON and re-peek so a page that
         * landed after the first empty peek is not reported as EOF.
         */
        private boolean producersDoneAndDrained() {
            if (tasksOutstanding.get() != 0) {
                return false;
            }
            return pageReadyNow() == false && currentChunk >= chunksDispatched.get();
        }

        private boolean pageReadyNow() {
            skipDrainedPoison();
            // A leftover parser task can publish into the slot of a chunk that is offered but not yet
            // counted (dispatchChunk offers before incrementing chunksDispatched). takeNextPage will not
            // read that slot until the count catches up, so readiness must not report it either.
            return currentChunk < chunksDispatched.get() && pageQueues[currentChunk % pageQueueRingSize].peek() != null;
        }

        /** Test-only: consumer-thread chunk cursor after POISON skips. */
        int consumerChunkIndex() {
            return currentChunk;
        }

        /**
         * Test-only: unguarded peek of the consumer slot. The old {@link #pageReadyNow()} predicate;
         * used to prove a leftover parser published into an offered-but-uncounted chunk.
         */
        boolean uncountedSlotHasPage() {
            return pageQueues[currentChunk % pageQueueRingSize].peek() != null;
        }

        /**
         * Non-blocking: consumes any {@code POISON} end-of-chunk markers currently at the head of the
         * consumer's slot, advancing {@link #currentChunk} and releasing one {@link #dispatchPermits}
         * permit per marker — identical accounting to {@link #takeNextPage()}'s POISON branch. Stops at
         * the first real page, an empty slot, or once no chunk is dispatched for the slot. Only ever
         * called on the single consumer thread (via {@link #waitForReady()} / {@link #hasNext()} /
         * {@link #isExhausted()}), so the
         * unsynchronized peek/poll/advance is safe: producers only append to the tail and never advance
         * {@code currentChunk}. Releasing the permit here (rather than deferring to {@code takeNextPage})
         * keeps the segmentator unblocked even when the async drain parks across the inter-chunk gap.
         */
        private void skipDrainedPoison() {
            while (currentChunk < chunksDispatched.get()) {
                int slot = currentChunk % pageQueueRingSize;
                Page head = pageQueues[slot].peek();
                if (head == null || head != POISON) {
                    return;
                }
                pageQueues[slot].poll();
                currentChunk++;
                dispatchPermits.release();
            }
        }

        @Override
        public SubscribableListener<Void> waitForReady() {
            while (true) {
                if (isReadyNow()) {
                    return SubscribableListener.newSucceeded(null);
                }
                // Install a listener for the next state-change event (page enqueued, POISON enqueued,
                // chunk dispatched, EOF, or error). Re-check after CAS to close the gap where state
                // flipped to ready between the first {@link #isReadyNow} call and the install.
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
                // A leftover parser can signal on a page in an offered-but-uncounted slot.
                // That fires {@code fresh} while {@link #isReadyNow()} is still false. Do not
                // hand a done listener to the drain; install a new one. Increment's signalReady
                // is the wakeup that makes the replacement complete for real.
                if (fresh.isDone()) {
                    continue;
                }
                return fresh;
            }
        }

        /**
         * Fires the pending readiness listener (if any). Producers call this from any state-change
         * site so that a consumer parked on {@link #waitForReady()} resumes promptly.
         */
        private void signalReady() {
            SubscribableListener<Void> listener = pendingReady.getAndSet(null);
            if (listener != null) {
                listener.onResponse(null);
            }
        }

        /**
         * Single-shot non-blocking page retrieval. Never spins, never holds the calling thread
         * waiting for upstream production — returns {@code null} as soon as no page is available
         * in the current slot. A {@code null} is not EOF: a page can land in the current slot
         * after this poll, and {@link #waitForReady()} is also done when that page (or a page in
         * another slot) is already sitting there. Callers retry while {@link #waitForReady()} is
         * done and {@link #isExhausted()} is false, and park on a non-done {@link #waitForReady()}
         * across the gap between draining one chunk's POISON and the next chunk's first page.
         * That park lets the producer-loop driver yield its executor slot — the
         * deadlock-on-multi-file-gzip scenario {@code waitForReady} was built to fix.
         */
        private Page takeNextPage() {
            // Bounded loop — at most one POISON-advance plus one peek per call. Each POISON observed
            // advances currentChunk and releases a dispatchPermit so the segmentator can resume;
            // immediately after, we either find a page in the new slot (return it) or return null.
            // Never blocks.
            while (true) {
                skipDrainedPoison();
                checkError();
                if (currentChunk >= chunksDispatched.get()) {
                    // No new chunk yet — either EOF or a dispatch is still in flight. A page can
                    // land after this return; a done {@link #waitForReady()} is not EOF.
                    return null;
                }
                int slot = currentChunk % pageQueueRingSize;
                Page page = pageQueues[slot].poll();
                if (page == null) {
                    // Chunk has been dispatched but its parser hasn't published a page yet.
                    // Bail without spinning; waitForReady will fire when the parser puts a page.
                    return null;
                }
                if (page == POISON) {
                    currentChunk++;
                    dispatchPermits.release();
                    // Retry once on the new slot. If the next chunk's parser has already published
                    // a page, we return it now (avoids an unnecessary executor round-trip); if not,
                    // the next iteration's poll returns null and we exit to let the caller yield.
                    continue;
                }
                return page;
            }
        }

        private void checkError() {
            Throwable open = openFailure.get();
            if (open != null) {
                // Open 403/404 must surface with the same type and message as the pre-lazy-open path,
                // where newStream() threw on the opener thread — not wrapped as "Streaming parallel
                // parsing failed".
                throw rethrowOpenFailure(open);
            }
            Throwable t = firstError.get();
            if (t != null) {
                throw ExternalFailures.surface(t, "Streaming parallel parsing failed");
            }
        }

        /**
         * Rethrows an opener failure unchanged: RuntimeException and Error as-is, checked exceptions
         * sneaked so {@link java.util.Iterator} callers still see {@link IOException} rather than a
         * status-rewriting wrapper.
         */
        private static RuntimeException rethrowOpenFailure(Throwable t) {
            if (t instanceof Error error) {
                throw error;
            }
            if (t instanceof RuntimeException re) {
                throw re;
            }
            throw sneakyThrow(t);
        }

        @SuppressWarnings("unchecked")
        private static <T extends Throwable> RuntimeException sneakyThrow(Throwable t) throws T {
            throw (T) t;
        }

        /**
         * The source's last-modified, probed on first use and reused by every later chunk, so a store that
         * serves no last-modified costs one metadata request per file rather than one per chunk -- GCS,
         * Azure and http/https all re-enter {@code fetchMetadata()} whenever their {@code cachedLastModified}
         * is still null, which for such an object is every call, and S3 is the one store that memoizes the
         * non-answer. Either non-answer is final for this read, as it is for the row readers, which probe
         * once at open and stop caching the file on a null or a throw.
         */
        @Nullable
        private Instant pinnedSourceMtime() {
            Optional<Instant> cached = pinnedSourceMtime.get();
            if (cached == null) {
                Optional<Instant> probed;
                try {
                    probed = Optional.ofNullable(storageObject.lastModified());
                } catch (IOException e) {
                    probed = Optional.empty(); // No pin, so the publish guard leaves the file a safe miss.
                    // The throwable stays out: a store's own message can quote the signed URL back.
                    logger.debug(
                        "no last-modified for [{}]; statistics for this read are uncacheable: {}",
                        ExternalFailures.redactHttpUrl(storageObject.path().toString()),
                        e.getClass().getSimpleName()
                    );
                }
                pinnedSourceMtime.compareAndSet(null, probed);
                cached = pinnedSourceMtime.get();
            }
            return cached.orElse(null);
        }

        /**
         * Test-only accessor: returns {@code true} when at least one thread is parked on
         * {@link #dispatchPermits}. Used by close-path tests to deterministically wait for the
         * segmentator to reach the permit-acquire blocking site instead of relying on wall-clock sleeps.
         */
        boolean isSegmentatorParkedOnDispatchPermits() {
            return dispatchPermits.hasQueuedThreads();
        }

        private ByteArrayStorageObject chunkStorageObject(int chunkIndex, byte[] buffer, int offset, int length) {
            StoragePath path = storageObject != null ? storageObject.path() : StoragePath.of("mem://chunk-" + chunkIndex);
            // Leave the chunk mtime NULL (not Instant.EPOCH) when the source has no reliable last-modified: the
            // readers gate stats caching on pinnedMtimeMillis >= 0, and EPOCH (0) would PASS that gate and cache
            // the chunk under a fabricated mtime — risking a stale warm hit if the file later changes. A null
            // mtime leaves pinnedMtimeMillis at -1, so the chunk's stats are uncacheable (safe-miss). A real
            // last-modified (including a genuine EPOCH) still flows through and stays cacheable.
            // Only a read that harvests needs the stamp, so one that does not never probes.
            Instant mtime = null;
            if (storageObject != null && captureSink != null && statsColumnScope != StripeColumnScope.NONE) {
                mtime = pinnedSourceMtime();
            }
            return new ByteArrayStorageObject(path, buffer, offset, length, mtime);
        }

        /**
         * Two-phase shutdown sequenced to drain pages a parser task may publish after the first drain
         * but before all outstanding tasks finish.
         * <p>
         * Phase 1: CAS {@code closed} to {@code true} (causes any in-flight parser task to bail on
         * its {@code firstError || closed} check and the segmentator to skip its next iteration), wake
         * any segmentator parked on {@link #dispatchPermits}, abort the raw GET so a segmentator
         * blocked in {@code stream.read()} (slow S3, retry, zstd decode) can exit, and drain whatever
         * is already queued. Abort is transport-only: a {@code DecompressedStream} decoder is closed
         * later on the segmentator thread, not here.
         * <p>
         * Phase 2: poll {@link #tasksOutstanding} for up to {@link #CLOSE_TIMEOUT_SECONDS} so all
         * one-shot parser tasks (and the segmentator) have a chance to exit cleanly, then drain again
         * to catch pages a parser may have queued between the first drain and its own exit.
         * <p>
         * <strong>Timeout contract:</strong> if {@code tasksOutstanding} does not reach 0 within the
         * deadline we log a warning and run the second drain anyway, but parser tasks may still be
         * alive at return time. Any pages they publish after that — and any blocks those pages
         * reference — are leaked. We do not interrupt the parser executor: it is shared and an
         * interrupt could disrupt unrelated tasks. Aborting the stream first makes the 60s wait apply
         * to parser tasks that cannot be interrupted, not to a blocked upstream read. The timeout is
         * intentionally generous to make the leak window an exceptional condition; production
         * workloads should not hit it.
         */
        @Override
        public void close() throws IOException {
            // The CAS both guards single execution and atomically sets closed to true, so a concurrent
            // caller that reads closed.get() immediately after the CAS always sees true — no window.
            if (closed.compareAndSet(false, true) == false) {
                return;
            }
            // closed is now true. A segmentator already past the if(closed.get()) check in dispatchChunk
            // can still enqueue one more chunk and spawn its parser. cleanCompletion is therefore evaluated
            // *after* the drain loop below — where chunksDispatched is final and no parser is in flight —
            // not here, where reading chunksDispatched could miss that late dispatch and falsely conclude
            // the scan drained cleanly (skipping the poison and caching an under-count).
            // Wake any consumer parked on {@link #waitForReady()}; isReadyNow now returns true on closed.
            signalReady();
            // Wake the segmentator if parked on dispatchPermits.acquire(); after a successful acquire it
            // re-checks {@code closed} and exits {@link #dispatchChunk} without enqueueing.
            dispatchPermits.release();
            // Cancel a hung {@code newStream} and abort an assigned body GET before waiting.
            // A segmentator blocked in stream.read() never observes {@code closed} until the read
            // returns. Do not close the decompressed stream on this thread: the segmentator may
            // still be inside the decoder.
            cancelStorageOpen();
            abortTransport();
            drainAllQueues();
            boolean neverStarted = admissionHandle.cancel();
            if (neverStarted) {
                // Still in the admission queue: opener never ran, no permit is held, skip the 60s poll.
                tasksOutstanding.decrementAndGet();
            } else {
                // Poll tasksOutstanding instead of waiting on a fixed CountDownLatch — the number of
                // outstanding tasks is dynamic (one per dispatched chunk) so we can't precompute it.
                long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(CLOSE_TIMEOUT_SECONDS);
                try {
                    while (tasksOutstanding.get() > 0 && System.nanoTime() < deadlineNanos) {
                        Thread.sleep(50);
                        drainAllQueues();
                    }
                    if (tasksOutstanding.get() > 0) {
                        logger.warn(
                            "Timed out waiting for streaming parallel parsing tasks to finish after [{}]s; "
                                + "any pages published by still-running parsers after this point will leak their blocks",
                            CLOSE_TIMEOUT_SECONDS
                        );
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                drainAllQueues();
            }
            // Stage whatever stripes this read left partly covered, for the coordinator's interval cover —
            // the only place that can tell whether another read completes them. The wait above USUALLY means
            // every parser has finished, but it can time out and leave one running, so a piece may arrive after
            // this and never be staged. That costs coverage, not correctness, and only on a path that has
            // already failed cleanCompletion and poisons the file anyway.
            if (stripeStaging != null) {
                stripeStaging.flush();
            }
            // Backstop: early cancelStorageOpen cancelled a hung GET. Close the decompressed stream
            // only once the segmentator has exited so this thread does not free native decoder
            // state still in use. A timed-out segmentator closes the stream in its own finally.
            if (neverStarted || tasksOutstanding.get() == 0) {
                closeStream();
            }
            // Now safe to evaluate: chunksDispatched is final (the drain loop waited for every spawned
            // parser, including any dispatched in the close race window) and the consumer's currentChunk
            // is fixed. Clean = no error, the segmentator reached EOF, and the consumer drained every
            // dispatched chunk. An early close (LIMIT, cancellation) leaves chunks unconsumed — and a
            // parser cut off mid-chunk records a partial row count under that chunk's full byte range,
            // which the coverage tiling would otherwise accept as complete and cache as an under-count.
            // A segmentator stopped before EOF covers only a prefix of the file even when the consumer is
            // caught up: a close (not an error), a LIMIT stop, or a non-strict truncation
            // (external_max_record_size cap-hit). Either way a non-clean scan poisons the file's
            // contributions: the reconciler discards them. Never-started work is unclean so a cancelled
            // iterator cannot cache empty stats.
            boolean cleanCompletion = neverStarted == false
                && firstError.get() == null
                && openFailure.get() == null
                && reachedEof
                && stoppedEarly == false
                && currentChunk >= chunksDispatched.get();
            if (cleanCompletion == false && captureSink != null && storageObject != null) {
                poisonCapturedStats(storageObject.path().toString());
            }
            int allocated = buffersAllocated.getAndSet(POOL_CLOSED_MARKER);
            if (allocated > 0) {
                breaker.addWithoutBreaking(-allocated * chunkCharge);
            }
            if (byteBudget != null) {
                if (allocated > 0) {
                    byteBudget.release(chunkSize);
                }
                NodeByteBudget.Hold extra;
                while ((extra = extraBufferHolds.poll()) != null) {
                    extra.close();
                }
            }
            long retained = retainedSchemaBytes.getAndSet(RETAINED_SCHEMA_CLOSED_MARKER);
            if (retained > 0) {
                breaker.addWithoutBreaking(-retained);
            }
            // Grow buffers still held by the segmentator or a parser when the wait above ended early (timeout or
            // interrupt); queued chunks were already released by drainAllQueues(). GrowBuffer#release() is
            // single-shot against a concurrent release.
            for (GrowBuffer buf : growBuffers) {
                buf.release();
            }
            FormatReaders.closeDistinctFrom(reader, originalReader);
        }

        private void poisonCapturedStats(String path) {
            Map<String, Object> poison = new HashMap<>();
            poison.put(ExternalStats.CHUNK_HAD_ERRORS_KEY, Boolean.TRUE);
            ExternalStatsCapture.record(path, poison);
        }

        private void drainAllQueues() {
            // Drain chunk queue
            Chunk chunk;
            while ((chunk = chunkQueue.poll()) != null) {
                chunk.buffer.release();
            }
            // Drain page queues
            for (ArrayBlockingQueue<Page> queue : pageQueues) {
                Page p;
                while ((p = queue.poll()) != null) {
                    if (p != POISON && p.getPositionCount() > 0) {
                        p.releaseBlocks();
                    }
                }
            }
        }
    }

    private record Chunk(int index, long coverageStart, StreamingParallelIterator.ChunkBuffer buffer, int length, boolean last) {}

    /**
     * Minimal StorageObject wrapping an InputStream for the parallelism=1 fallback path.
     * <p>
     * <strong>Single-use:</strong> the wrapped stream is sequential and cannot be re-opened, so
     * {@link #newStream()} hands out the same underlying stream exactly once. Callers that need
     * to consume the stream twice (e.g. metadata inference followed by a separate read pass)
     * must buffer the data themselves; the production path here calls {@code newStream()} only
     * once via {@code reader.read(...)}.
     */
    private static final class InputStreamStorageObject implements StorageObject {
        private final InputStream stream;
        /**
         * Equal only to itself: every instance reports the same synthetic path, so an identity shared with
         * the source object would make all decompressed streams under one credential collide on one key.
         */
        private final StorageIdentity identity = StorageIdentity.unique();
        private final AtomicBoolean handedOut = new AtomicBoolean(false);

        InputStreamStorageObject(InputStream stream) {
            this.stream = stream;
        }

        /** A caller-supplied stream produces no storage I/O, so there are no counters to attach. */
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public InputStream newStream() {
            if (handedOut.compareAndSet(false, true) == false) {
                throw new IllegalStateException(
                    "InputStreamStorageObject is single-use; the wrapped sequential stream cannot be re-opened"
                );
            }
            return stream;
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException("Streaming storage object does not support random access");
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException("Streaming storage object has unknown length");
        }

        @Override
        public java.time.Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public org.elasticsearch.xpack.esql.datasources.spi.StoragePath path() {
            return StoragePath.of("stream://decompressed");
        }

        @Override
        public StorageIdentity storageIdentity() {
            return identity;
        }
    }
}
