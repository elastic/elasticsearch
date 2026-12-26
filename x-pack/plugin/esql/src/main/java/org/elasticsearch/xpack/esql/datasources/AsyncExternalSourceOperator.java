/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.NotSerializableExceptionWrapper;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.ValueBytes;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderStatus;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Source operator that retrieves data from external sources (Iceberg tables, Parquet files, etc.).
 * Modeled after {@link org.elasticsearch.compute.operator.exchange.ExchangeSourceOperator}.
 *
 * This operator uses an async pattern:
 * - Background thread reads from external source and fills a buffer
 * - Operator polls from buffer without blocking the Driver
 * - {@link #isBlocked()} signals when waiting for data
 */
public class AsyncExternalSourceOperator extends SourceOperator {

    private static final TransportVersion ESQL_CAPTURED_SOURCE_METADATA = TransportVersion.fromName("esql_captured_source_metadata");

    private final AsyncExternalSourceBuffer buffer;
    /**
     * This driver's warning sink, where {@link #emitPendingWarnings()} deposits what the producer recorded. Owning the
     * context rather than reaching for {@code HeaderWarning} is what makes the warnings survive a scan that runs
     * anywhere but the coordinator; see {@link #emitPendingWarnings()}.
     */
    private final DriverContext driverContext;
    /** Node telemetry sink; {@link ExternalSourceMetrics#NOOP} when none is wired (tests, connector factory path). */
    private final ExternalSourceMetrics externalSourceMetrics;
    /** Low-cardinality storage scheme dimension for this scan's histograms; {@code null} when unknown (connector path). */
    private final String scheme;
    /**
     * Format name from the resolved {@link org.elasticsearch.xpack.esql.datasources.spi.FormatReader#formatName()};
     * {@code null} on the connector path, folded to {@code unresolved} by the metrics holder.
     */
    private final String format;
    /**
     * Factory hold released from {@link #close()} so a producer that finishes during pipeline
     * construction cannot drop the last {@code operatorRefCount} before later {@code get()} calls.
     * No-op when this operator was not created by {@link AsyncExternalSourceOperatorFactory} or
     * {@link AsyncConnectorSourceOperatorFactory}.
     */
    private final Releasable onOperatorClose;
    /**
     * Dataset label injected by the factory at construction time, e.g.
     * {@code "in dataset [tmax] from data source [noaa] (s3)"}. {@code null} when the source is
     * not a registered dataset (inline {@code EXTERNAL}, connector path, or tests that do not wire it).
     * Annotated onto classified {@link ExternalException}s via {@link ExternalException#setDatasetContext}.
     */
    @Nullable
    private final String datasetLabel;
    /**
     * Optional hook fired from {@link #getOutput()} or {@link #isBlocked()} after a previous
     * non-empty page has been returned, so LimitOperator can charge remaining before the ramp
     * counts the page. {@link #isBlocked()} covers a paused reader whose next {@code getOutput}
     * never runs because the driver skips blocked sources.
     */
    @Nullable
    private final Runnable onPagePolled;
    /**
     * Fired when a non-empty page is returned, before LimitOperator charges it. Paired with
     * {@link #onPagePolled} so paged refill can wait until remaining is up to date.
     */
    @Nullable
    private final Runnable onPageEmitted;
    /**
     * Fired when a poll leaves the buffer empty, including a 0-row page that never increments
     * {@link #onPageEmitted}. Observed-LIMIT refill uses this as the buffer-empty half of caught-up.
     */
    @Nullable
    private final Runnable onMaybeCaughtUp;
    private boolean pendingPagePolled;
    /**
     * Reference point for the time-to-first-row measurement, captured when this SCAN OPERATOR is constructed
     * (per driver, after planning and discovery) — NOT at query start. The measurement is therefore a per-scan
     * proxy: a query with several external-source scans records one observation per scan.
     */
    private final long operatorStartNanos = System.nanoTime();
    private IsBlockedResult isBlocked = NOT_BLOCKED;
    private int pagesEmitted;
    private long rowsEmitted;
    private long bytesDecoded;
    private long processNanos;

    public AsyncExternalSourceOperator(AsyncExternalSourceBuffer buffer, DriverContext driverContext) {
        this(buffer, driverContext, ExternalSourceMetrics.NOOP, null, null, null, null);
    }

    public AsyncExternalSourceOperator(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ExternalSourceMetrics externalSourceMetrics,
        String scheme,
        String format
    ) {
        this(buffer, driverContext, externalSourceMetrics, scheme, format, null, null);
    }

    public AsyncExternalSourceOperator(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ExternalSourceMetrics externalSourceMetrics,
        String scheme,
        String format,
        Releasable onOperatorClose
    ) {
        this(buffer, driverContext, externalSourceMetrics, scheme, format, onOperatorClose, null);
    }

    public AsyncExternalSourceOperator(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ExternalSourceMetrics externalSourceMetrics,
        String scheme,
        String format,
        Releasable onOperatorClose,
        @Nullable String datasetLabel
    ) {
        this(buffer, driverContext, externalSourceMetrics, scheme, format, onOperatorClose, datasetLabel, null);
    }

    public AsyncExternalSourceOperator(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ExternalSourceMetrics externalSourceMetrics,
        String scheme,
        String format,
        Releasable onOperatorClose,
        @Nullable String datasetLabel,
        @Nullable Runnable onPagePolled
    ) {
        this(buffer, driverContext, externalSourceMetrics, scheme, format, onOperatorClose, datasetLabel, onPagePolled, null, null);
    }

    public AsyncExternalSourceOperator(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ExternalSourceMetrics externalSourceMetrics,
        String scheme,
        String format,
        Releasable onOperatorClose,
        @Nullable String datasetLabel,
        @Nullable Runnable onPagePolled,
        @Nullable Runnable onPageEmitted
    ) {
        this(
            buffer,
            driverContext,
            externalSourceMetrics,
            scheme,
            format,
            onOperatorClose,
            datasetLabel,
            onPagePolled,
            onPageEmitted,
            null
        );
    }

    public AsyncExternalSourceOperator(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ExternalSourceMetrics externalSourceMetrics,
        String scheme,
        String format,
        Releasable onOperatorClose,
        @Nullable String datasetLabel,
        @Nullable Runnable onPagePolled,
        @Nullable Runnable onPageEmitted,
        @Nullable Runnable onMaybeCaughtUp
    ) {
        this.buffer = Objects.requireNonNull(buffer, "buffer");
        this.driverContext = Objects.requireNonNull(driverContext, "driverContext");
        this.externalSourceMetrics = externalSourceMetrics == null ? ExternalSourceMetrics.NOOP : externalSourceMetrics;
        this.scheme = scheme;
        this.format = format;
        this.onOperatorClose = onOperatorClose == null ? () -> {} : onOperatorClose;
        this.datasetLabel = datasetLabel;
        this.onPagePolled = onPagePolled;
        this.onPageEmitted = onPageEmitted;
        this.onMaybeCaughtUp = onMaybeCaughtUp;
    }

    private void notifyPendingPagePolled() {
        if (pendingPagePolled) {
            pendingPagePolled = false;
            if (onPagePolled != null) {
                onPagePolled.run();
            }
        }
    }

    @Override
    public Page getOutput() {
        long startNanos = System.nanoTime();
        try {
            notifyPendingPagePolled();
            // Charge outstandingEmitted before size() drops, or a producer can see an empty buffer
            // and zero outstanding and LIST the next page before this one reaches WHERE/LIMIT.
            final var page = buffer.pollPage(p -> {
                if (onPagePolled != null && onPageEmitted != null && p.getPositionCount() > 0) {
                    onPageEmitted.run();
                }
            });
            if (page != null) {
                if (pagesEmitted == 0) {
                    // First page delivered: record time-to-first-row once. The record method self-guards (best-effort).
                    externalSourceMetrics.recordTimeToFirstRow((startNanos - operatorStartNanos) / 1_000_000, scheme, format);
                }
                pagesEmitted++;
                rowsEmitted += page.getPositionCount();
                // What the format reader decoded, measured as the page is handed on: the read that filled the
                // buffer ran on another thread, so this is the first place on the driver's that sees it.
                for (int channel = 0; channel < page.getBlockCount(); channel++) {
                    bytesDecoded += ValueBytes.of(page.getBlock(channel));
                }
                if (onPagePolled != null && page.getPositionCount() > 0) {
                    pendingPagePolled = true;
                }
                if (onMaybeCaughtUp != null && buffer.size() == 0) {
                    onMaybeCaughtUp.run();
                }
                return page;
            }
            if (buffer.failure() != null) {
                throw propagateFailure(buffer.failure());
            }
            return null;
        } finally {
            processNanos += System.nanoTime() - startNanos;
        }
    }

    private RuntimeException propagateFailure(Throwable t) {
        // t is pre-classified by AsyncExternalSourceBuffer.onFailure: Errors are stored as-is,
        // everything else is a typed RuntimeException (ExternalException or EsRejectedExecutionException).
        assert t instanceof NotSerializableExceptionWrapper == false
            : "external read failure reached propagation already serialized: " + t.getClass().getName();
        if (t instanceof Error error) {
            throw error;
        }
        RuntimeException classified = (RuntimeException) t;
        if (datasetLabel != null && classified instanceof ExternalException ee) {
            ee.setDatasetLabel(datasetLabel);
        }
        return classified;
    }

    /**
     * Whether a page is queued without firing {@link #onPagePolled}. Tests use this to wait for
     * overflow while LIMIT remaining is still positive: {@link #isBlocked()} and {@link #getOutput()}
     * would count the previous page and can double the filtered-LIMIT ramp.
     */
    boolean hasQueuedPage() {
        return buffer.size() > 0;
    }

    /**
     * Surface a producer failure without firing {@link #onPagePolled}. {@link #isFinished()} stays
     * false while a failure is pending, so waiters must check this instead of treating unfinished
     * as still waiting for a page.
     */
    void throwIfFailed() {
        if (buffer.failure() != null) {
            throw propagateFailure(buffer.failure());
        }
    }

    @Override
    public boolean isFinished() {
        // Keep "not finished" while a failure is pending so the driver calls getOutput() and the
        // exception propagates instead of treating the source as a clean EOF.
        return buffer.isFinished() && buffer.failure() == null;
    }

    @Override
    public void finish() {
        buffer.finish(true);
    }

    @Override
    public IsBlockedResult isBlocked() {
        // Driver checks isBlocked before getOutput. Count the last returned page here so a
        // paused reader with an empty buffer still reports progress without waiting for page K+1.
        notifyPendingPagePolled();
        if (isBlocked.listener().isDone()) {
            isBlocked = buffer.waitForReading();
            if (isBlocked.listener().isDone()) {
                isBlocked = NOT_BLOCKED;
            }
        }
        return isBlocked;
    }

    /**
     * {@link #status()} only reads the buffer and driver-thread counters, so it stays valid after
     * {@link #close()}. The driver resnapshots after async close so LIMIT teardown does not drop
     * producer close-time bytes, splits, or format-reader counters.
     */
    @Override
    public boolean finalStatusAfterAsyncActions() {
        return true;
    }

    @Override
    public void close() {
        try {
            emitPendingWarnings();
            // Driver.closeEarlyFinishedOperators can close after the last getOutput in the same
            // pass, so the pending handshake never runs on isBlocked. Settle it here or
            // outstandingEmitted stays positive and a sibling parked on caught-up waits forever.
            notifyPendingPagePolled();
            driverContext.waitForAsyncActions(ActionListener.running(this::recordParseAndSplits));
            finish();
        } finally {
            onOperatorClose.close();
        }
    }

    /**
     * Publishes the operator's final parse counters to node telemetry. Called once from {@link #close()} (the
     * driver guarantees a single close). Best-effort: an instrumentation failure must never break teardown.
     */
    private void recordParseAndSplits() {
        // Per-operator split count: this operator's own processed-split total, NOT buffer.splitsTotal() (which on
        // the slice-queue path is the GLOBAL sliceQueue.totalSlices() shared across every parallel operator — using
        // it would make each of N parallel operators record the whole-query total, inflating parse.splits_scanned).
        // The single-file / multi-file paths run one operator instance, so splitsProcessed converges to the same
        // value splitsTotal held there.
        long splitsProcessed = buffer.splitsProcessed();
        // Skip a scan that did no work (failed/empty open): recording parse/splits with all-zero values would
        // seed the parse/splits/duration histograms with zero observations. Mirrors the read-stall millis<=0
        // guard rationale — an empty scan is not a data point about parse throughput or split fan-out.
        if (rowsEmitted == 0 && splitsProcessed == 0) {
            return;
        }
        externalSourceMetrics.recordParse(
            rowsEmitted,
            TimeUnit.NANOSECONDS.toMillis(buffer.readCounters().readNanos()),
            TimeUnit.NANOSECONDS.toMillis(buffer.readCounters().readCpuNanos()),
            scheme,
            format
        );
        externalSourceMetrics.recordSplitsScanned(splitsProcessed, scheme, format);
    }

    /**
     * Drains the buffer's recorded warnings into this driver's {@link DriverContext} sink. The producer records them
     * off a forked reader / parse-worker thread, so the hand-off has to happen here: the driver calls {@link #close()}
     * on its own thread during teardown, before {@code DriverContext#finish} snapshots the sink (see #835).
     * <p>
     * The sink is {@link DriverContext#addWarning}, not {@link HeaderWarning}, because a driver's
     * {@code ThreadContext} response headers only reach the client when the driver happens to run on the coordinator.
     * {@code DriverCompletionInfo} ships this sink's contents back from whatever node ran the scan and the coordinator
     * re-emits them once, which is how every other ES|QL warning already travels. A read shipped to a data node
    * otherwise returned the right values with no warning at all.
     */
    private void emitPendingWarnings() {
        String warning;
        while ((warning = buffer.pollWarning()) != null) {
            driverContext.addWarning(warning);
        }
    }

    @Override
    public String toString() {
        // Profile display name. The class keeps the implementation-detail `Async` prefix to mirror
        // the AsyncOperator inheritance, but the public-facing profile output drops it so the
        // observable operator name reads cleanly to users.
        return "ExternalDataSourceOperator";
    }

    @Override
    public Status status() {
        // Failure is already classified by AsyncExternalSourceBuffer.onFailure; use it directly.
        Throwable statusFailure = buffer.failure();
        return new Status(
            buffer.size(),
            pagesEmitted,
            rowsEmitted,
            bytesDecoded,
            buffer.bytesInBuffer(),
            statusFailure,
            processNanos,
            buffer.splitsProcessed(),
            buffer.splitsTotal(),
            buffer.currentSplit(),
            buffer.bytesRead(),
            buffer.readCounters(),
            buffer.formatReaderStatus(),
            buffer.capturedSourceMetadataSnapshot(),
            buffer.isPartial(),
            buffer.requestCount(),
            buffer.retryCount(),
            buffer.diskCacheStats().toMap()
        );
    }

    public static class Status implements Operator.Status, org.elasticsearch.compute.operator.CapturingExternalSourceStatus {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "async_external_source",
            Status::new
        );

        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(Status.class, Status::toXContent)
            .required("pages_waiting", ProfileSchema.integer())
            .required("pages_emitted", ProfileSchema.integer())
            .required("rows_emitted", ProfileSchema.integer())
            .required("bytes_decoded", ProfileSchema.integer())
            .required("bytes_buffered", ProfileSchema.integer())
            .required("process_nanos", ProfileSchema.integer())
            .required("splits_processed", ProfileSchema.integer())
            .required("splits_total", ProfileSchema.integer())
            .required("current_split", ProfileSchema.integer())
            .required("bytes_read", ProfileSchema.integer())
            .required("request_count", ProfileSchema.integer())
            .required("retry_count", ProfileSchema.integer())
            .required("read_nanos", ProfileSchema.integer())
            .required("read_cpu_nanos", ProfileSchema.integer())
            .required("stripes_committed", ProfileSchema.integer())
            .required("partial", ProfileSchema.bool())
            .required("format_reader", ProfileSchema.dynamicObject(Map.of()))
            .optional("cache", ProfileSchema.dynamicObject(Map.of()))
            .optional("failure", ProfileSchema.string())
            .build();

        private static final TransportVersion ESQL_ASYNC_SOURCE_BYTES_BUFFERED = TransportVersion.fromName(
            "esql_async_source_bytes_buffered"
        );

        private static final TransportVersion ESQL_EXTERNAL_SOURCE_PROFILE = TransportVersion.fromName("esql_external_source_profile");

        private static final TransportVersion ESQL_EXTERNAL_PARTIAL_RESULTS = TransportVersion.fromName("esql_external_partial_results");

        private static final TransportVersion ESQL_READ_CPU_NANOS = TransportVersion.fromName("esql_read_cpu_nanos");

        private static final TransportVersion ESQL_EXTERNAL_SOURCE_REQUEST_COUNTS = TransportVersion.fromName("esql_external_planning_io");

        private static final TransportVersion ESQL_BYTES_DECODED = TransportVersion.fromName("esql_bytes_decoded");

        private static final TransportVersion ESQL_EXTERNAL_DISK_CACHE_PROFILE = TransportVersion.fromName(
            "esql_external_disk_cache_profile"
        );

        private final int pagesWaiting;
        private final int pagesEmitted;
        private final long rowsEmitted;
        /** The bytes the decoded values spell, against {@link #bytesRead} the bytes they were read from. */
        private final long bytesDecoded;
        private final long bytesBuffered;
        private final Throwable failure;
        private final long processNanos;
        private final int splitsProcessed;
        private final int splitsTotal;
        private final int currentSplit;
        private final long bytesRead;
        private final ExternalReadCounters readCounters;
        private final FormatReaderStatus formatReader;
        private final Map<String, List<Map<String, Object>>> capturedSourceMetadata;
        private final boolean partial;
        private final long requestCount;
        private final long retryCount;
        private final Map<String, Object> cache;

        Status(
            int pagesWaiting,
            int pagesEmitted,
            long rowsEmitted,
            long bytesDecoded,
            long bytesBuffered,
            Throwable failure,
            long processNanos,
            int splitsProcessed,
            int splitsTotal,
            int currentSplit,
            long bytesRead,
            ExternalReadCounters readCounters,
            FormatReaderStatus formatReader,
            Map<String, List<Map<String, Object>>> capturedSourceMetadata,
            boolean partial
        ) {
            this(
                pagesWaiting,
                pagesEmitted,
                rowsEmitted,
                bytesDecoded,
                bytesBuffered,
                failure,
                processNanos,
                splitsProcessed,
                splitsTotal,
                currentSplit,
                bytesRead,
                readCounters,
                formatReader,
                capturedSourceMetadata,
                partial,
                0L,
                0L
            );
        }

        Status(
            int pagesWaiting,
            int pagesEmitted,
            long rowsEmitted,
            long bytesDecoded,
            long bytesBuffered,
            Throwable failure,
            long processNanos,
            int splitsProcessed,
            int splitsTotal,
            int currentSplit,
            long bytesRead,
            ExternalReadCounters readCounters,
            FormatReaderStatus formatReader,
            Map<String, List<Map<String, Object>>> capturedSourceMetadata,
            boolean partial,
            long requestCount,
            long retryCount
        ) {
            this(
                pagesWaiting,
                pagesEmitted,
                rowsEmitted,
                bytesDecoded,
                bytesBuffered,
                failure,
                processNanos,
                splitsProcessed,
                splitsTotal,
                currentSplit,
                bytesRead,
                readCounters,
                formatReader,
                capturedSourceMetadata,
                partial,
                requestCount,
                retryCount,
                Map.of()
            );
        }

        Status(
            int pagesWaiting,
            int pagesEmitted,
            long rowsEmitted,
            long bytesDecoded,
            long bytesBuffered,
            Throwable failure,
            long processNanos,
            int splitsProcessed,
            int splitsTotal,
            int currentSplit,
            long bytesRead,
            ExternalReadCounters readCounters,
            FormatReaderStatus formatReader,
            Map<String, List<Map<String, Object>>> capturedSourceMetadata,
            boolean partial,
            long requestCount,
            long retryCount,
            Map<String, Object> cache
        ) {
            this.pagesWaiting = pagesWaiting;
            this.pagesEmitted = pagesEmitted;
            this.rowsEmitted = rowsEmitted;
            this.bytesDecoded = bytesDecoded;
            this.bytesBuffered = bytesBuffered;
            this.failure = failure;
            this.processNanos = processNanos;
            this.splitsProcessed = splitsProcessed;
            this.splitsTotal = splitsTotal;
            this.currentSplit = currentSplit;
            this.bytesRead = bytesRead;
            this.readCounters = readCounters;
            this.formatReader = formatReader;
            this.capturedSourceMetadata = capturedSourceMetadata == null ? Map.of() : capturedSourceMetadata;
            this.partial = partial;
            this.requestCount = requestCount;
            this.retryCount = retryCount;
            this.cache = cache == null || cache.isEmpty() ? Map.of() : cache;
        }

        Status(StreamInput in) throws IOException {
            pagesWaiting = in.readVInt();
            pagesEmitted = in.readVInt();
            rowsEmitted = in.readVLong();
            bytesDecoded = in.getTransportVersion().supports(ESQL_BYTES_DECODED) ? in.readVLong() : 0;
            bytesBuffered = in.getTransportVersion().supports(ESQL_ASYNC_SOURCE_BYTES_BUFFERED) ? in.readVLong() : 0;
            failure = in.readException();
            long readNanos;
            long readCpuNanos;
            if (in.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_PROFILE)) {
                processNanos = in.readVLong();
                splitsProcessed = in.readVInt();
                splitsTotal = in.readVInt();
                currentSplit = in.readVInt();
                bytesRead = in.readVLong();
                readNanos = in.readVLong();
                formatReader = in.readOptionalNamedWriteable(FormatReaderStatus.class);
            } else {
                processNanos = 0L;
                splitsProcessed = 0;
                splitsTotal = 0;
                currentSplit = 0;
                bytesRead = 0L;
                readNanos = 0L;
                formatReader = null;
            }
            readCpuNanos = in.getTransportVersion().supports(ESQL_READ_CPU_NANOS) ? in.readVLong() : 0L;
            readCounters = ExternalReadCounters.fromCounters(readNanos, readCpuNanos);
            if (in.getTransportVersion().supports(ESQL_CAPTURED_SOURCE_METADATA)) {
                int n = in.readVInt();
                if (n == 0) {
                    capturedSourceMetadata = Map.of();
                } else {
                    Map<String, List<Map<String, Object>>> tmp = new HashMap<>(n);
                    for (int i = 0; i < n; i++) {
                        String path = in.readString();
                        int contributionCount = in.readVInt();
                        List<Map<String, Object>> contributions = new ArrayList<>(contributionCount);
                        for (int j = 0; j < contributionCount; j++) {
                            contributions.add(in.readGenericMap());
                        }
                        tmp.put(path, contributions);
                    }
                    capturedSourceMetadata = tmp;
                }
            } else {
                capturedSourceMetadata = Map.of();
            }
            partial = in.getTransportVersion().supports(ESQL_EXTERNAL_PARTIAL_RESULTS) && in.readBoolean();
            if (in.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_REQUEST_COUNTS)) {
                requestCount = in.readVLong();
                retryCount = in.readVLong();
            } else {
                requestCount = 0L;
                retryCount = 0L;
            }
            if (in.getTransportVersion().supports(ESQL_EXTERNAL_DISK_CACHE_PROFILE)) {
                Map<String, Object> readCache = in.readGenericMap();
                cache = readCache == null || readCache.isEmpty() ? Map.of() : readCache;
            } else {
                cache = Map.of();
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(pagesWaiting);
            out.writeVInt(pagesEmitted);
            out.writeVLong(rowsEmitted);
            if (out.getTransportVersion().supports(ESQL_BYTES_DECODED)) {
                out.writeVLong(bytesDecoded);
            }
            if (out.getTransportVersion().supports(ESQL_ASYNC_SOURCE_BYTES_BUFFERED)) {
                out.writeVLong(bytesBuffered);
            }
            out.writeException(failure);
            if (out.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_PROFILE)) {
                out.writeVLong(processNanos);
                out.writeVInt(splitsProcessed);
                out.writeVInt(splitsTotal);
                out.writeVInt(currentSplit);
                out.writeVLong(bytesRead);
                out.writeVLong(readCounters.readNanos());
                out.writeOptionalNamedWriteable(formatReader);
            }
            if (out.getTransportVersion().supports(ESQL_READ_CPU_NANOS)) {
                out.writeVLong(readCounters.readCpuNanos());
            }
            if (out.getTransportVersion().supports(ESQL_CAPTURED_SOURCE_METADATA)) {
                out.writeVInt(capturedSourceMetadata.size());
                for (Map.Entry<String, List<Map<String, Object>>> e : capturedSourceMetadata.entrySet()) {
                    out.writeString(e.getKey());
                    List<Map<String, Object>> contributions = e.getValue();
                    out.writeVInt(contributions.size());
                    for (Map<String, Object> contribution : contributions) {
                        out.writeGenericMap(contribution);
                    }
                }
            }
            if (out.getTransportVersion().supports(ESQL_EXTERNAL_PARTIAL_RESULTS)) {
                out.writeBoolean(partial);
            }
            if (out.getTransportVersion().supports(ESQL_EXTERNAL_SOURCE_REQUEST_COUNTS)) {
                out.writeVLong(requestCount);
                out.writeVLong(retryCount);
            }
            if (out.getTransportVersion().supports(ESQL_EXTERNAL_DISK_CACHE_PROFILE)) {
                out.writeGenericMap(cache);
            }
        }

        @Override
        public Map<String, List<Map<String, Object>>> capturedSourceMetadata() {
            return capturedSourceMetadata;
        }

        /**
         * Number of canonical-stripe contributions this scan harvested across all files — the
         * cold-harvest vs miss signal. A scan that committed stripes ({@code > 0}) has populated the
         * coordinator's stats so a future identical query can short-circuit warm; a scan that committed
         * none ({@code == 0}, e.g. a safe-miss / harvest-scope-none re-scan) leaves the next query cold.
         * <p>
         * Derived from {@link #capturedSourceMetadata} rather than carried as a separate wire field: a
         * stripe-addressed contribution is exactly one carrying {@link ExternalStats#STRIPE_ORDINAL_KEY}
         * (with {@link ExternalStats#STRIPE_SIZE_KEY}, which marks it cacheable). Counts every such
         * record. The chunks of one read contribute one record per stripe between them, because their
         * pieces of a stripe are joined before they reach the sink; two reads that each cover part of a
         * stripe contribute one record each, since neither can see the other's pieces. So this is a "did
         * harvest happen, and how much" signal, not the deduped final stripe count.
         */
        public long stripesCommitted() {
            long count = 0;
            for (List<Map<String, Object>> contributions : capturedSourceMetadata.values()) {
                for (Map<String, Object> contribution : contributions) {
                    if (contribution.containsKey(ExternalStats.STRIPE_ORDINAL_KEY)
                        && contribution.containsKey(ExternalStats.STRIPE_SIZE_KEY)) {
                        count++;
                    }
                }
            }
            return count;
        }

        @Override
        public boolean partial() {
            return partial;
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        public int pagesWaiting() {
            return pagesWaiting;
        }

        public int pagesEmitted() {
            return pagesEmitted;
        }

        @Override
        public long rowsEmitted() {
            return rowsEmitted;
        }

        @Override
        public long bytesDecoded() {
            return bytesDecoded;
        }

        public long bytesBuffered() {
            return bytesBuffered;
        }

        public Throwable failure() {
            return failure;
        }

        /**
         * Wall time spent inside {@link AsyncExternalSourceOperator#getOutput()}'s read loop.
         * Producer-thread time (format-reader open, decode, decompression) lives in
         * {@code format_reader.read_nanos} on this same Status, not in this counter.
         */
        public long processNanos() {
            return processNanos;
        }

        public int splitsProcessed() {
            return splitsProcessed;
        }

        public int splitsTotal() {
            return splitsTotal;
        }

        public int currentSplit() {
            return currentSplit;
        }

        @Override
        public long bytesRead() {
            return bytesRead;
        }

        public long requestCount() {
            return requestCount;
        }

        public long retryCount() {
            return retryCount;
        }

        public Map<String, Object> cache() {
            return cache;
        }

        public ExternalReadCounters readCounters() {
            return readCounters;
        }

        @Override
        public long readNanos() {
            return readCounters.readNanos();
        }

        @Override
        public long readCpuNanos() {
            return readCounters.readCpuNanos();
        }

        public FormatReaderStatus formatReader() {
            return formatReader;
        }

        /**
         * Projects the operator's existing {@code rowsEmitted} counter into the
         * {@link Operator.Status#documentsFound()} contract so external-source-emitted
         * rows aggregate into the top-level {@code documents_found} of the ES|QL response
         * alongside Lucene-sourced operators, without introducing a new wire field.
         */
        @Override
        public long documentsFound() {
            return rowsEmitted;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        private static XContentBuilder toXContent(XContentBuilder builder, Status status, Params params) throws IOException {
            builder.startObject();
            builder.field("pages_waiting", status.pagesWaiting);
            builder.field("pages_emitted", status.pagesEmitted);
            builder.field("rows_emitted", status.rowsEmitted);
            builder.field("bytes_decoded", status.bytesDecoded);
            builder.field("bytes_buffered", status.bytesBuffered);
            builder.field("process_nanos", status.processNanos);
            builder.field("splits_processed", status.splitsProcessed);
            builder.field("splits_total", status.splitsTotal);
            builder.field("current_split", status.currentSplit);
            builder.field("bytes_read", status.bytesRead);
            builder.field("request_count", status.requestCount);
            builder.field("retry_count", status.retryCount);
            builder.field("read_nanos", status.readCounters.readNanos());
            builder.field("read_cpu_nanos", status.readCounters.readCpuNanos());
            builder.field("stripes_committed", status.stripesCommitted());
            builder.field("partial", status.partial);
            builder.startObject("format_reader");
            if (status.formatReader != null) {
                status.formatReader.toXContent(builder, params);
            }
            builder.endObject();
            if (status.cache.isEmpty() == false) {
                builder.field("cache", status.cache);
            }
            if (status.failure != null) {
                builder.field("failure", status.failure.getMessage());
            }
            return builder.endObject();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Status status = (Status) o;
            String thisFailureMsg = failure != null ? failure.getMessage() : null;
            String otherFailureMsg = status.failure != null ? status.failure.getMessage() : null;
            return pagesWaiting == status.pagesWaiting
                && pagesEmitted == status.pagesEmitted
                && rowsEmitted == status.rowsEmitted
                && bytesDecoded == status.bytesDecoded
                && bytesBuffered == status.bytesBuffered
                && processNanos == status.processNanos
                && splitsProcessed == status.splitsProcessed
                && splitsTotal == status.splitsTotal
                && currentSplit == status.currentSplit
                && bytesRead == status.bytesRead
                && requestCount == status.requestCount
                && retryCount == status.retryCount
                && readNanos() == status.readNanos()
                && readCpuNanos() == status.readCpuNanos()
                && partial == status.partial
                && Objects.equals(formatReader, status.formatReader)
                && Objects.equals(thisFailureMsg, otherFailureMsg)
                && Objects.equals(capturedSourceMetadata, status.capturedSourceMetadata)
                && Objects.equals(cache, status.cache);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                pagesWaiting,
                pagesEmitted,
                rowsEmitted,
                bytesDecoded,
                bytesBuffered,
                failure != null ? failure.getMessage() : null,
                processNanos,
                splitsProcessed,
                splitsTotal,
                currentSplit,
                bytesRead,
                requestCount,
                retryCount,
                readCounters.readNanos(),
                readCounters.readCpuNanos(),
                formatReader,
                capturedSourceMetadata,
                partial,
                cache
            );
        }

        @Override
        public String toString() {
            return Strings.toString(this);
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }
    }
}
