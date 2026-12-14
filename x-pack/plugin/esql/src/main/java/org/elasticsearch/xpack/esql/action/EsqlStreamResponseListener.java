/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.http.HttpChannel;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamWriter;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.elasticsearch.ElasticsearchException.REST_EXCEPTION_SKIP_STACK_TRACE;
import static org.elasticsearch.xpack.esql.action.NdjsonRowWriter.NEWLINE;
import static org.elasticsearch.xpack.esql.action.RestEsqlStreamQueryAction.NDJSON_MEDIA_TYPE;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;

/**
 * REST listener for the streaming ES|QL query endpoint. Subscribes to a {@link PageStreamPublisher}
 * and streams results as NDJSON to the HTTP client, one JSON line per logical unit:
 * <ul>
 *   <li>First line: {@code {"columns":[...]}}</li>
 *   <li>One line per row: a JSON array with the row's values in column order, {@code null} where there is no value</li>
 *   <li>Last line (success): {@code {"status":200,"took":N,"is_partial":false,"warnings":[...],"complete":true,
 *       "next_offset":N,"documents_found":N,...,"_clusters":{...}}}
 *       ({@code _clusters} is present only when {@link EsqlExecutionInfo#hasMetadataToReport()} is true: with
 *       {@code include_execution_metadata: true} (local-only queries included), on cross-cluster queries with
 *       {@code include_ccs_metadata: true}, or when a partial result carries cluster failures), optionally
 *       followed by a {@code "profile"} object when {@code profile: true} was set.</li>
 *   <li>Last line (failure after the first row line): {@code {"status":N,"took":N,"is_partial":<bool>,"warnings":[...],
 *       "complete":false,"next_offset":N,"error":{<standard ES error shape with root_cause, type, reason, caused_by>}}}</li>
 *   <li>Failure before the first row line: the terminal record is the only line, and the response carries
 *       the error HTTP status code.</li>
 *   <li>Last line (a limit was reached): {@code {"status":200,"took":N,"is_partial":<bool>,"warnings":[...],
 *       "complete":false,"next_offset":N}}. The query did not finish, so there are no statistics, {@code _clusters}
 *       or profile. {@code is_partial} reflects the failures recorded up to the point the response ended (for example a
 *       skipped remote cluster), and {@code warnings} are the ones reported up to that point, including those of the
 *       phases that had already completed; {@code complete: false} is what signals the truncation. The query is cancelled
 *       when the response is released.</li>
 * </ul>
 *
 * <p>{@code complete} is true only when the stream ended with a normal completion signal and, for a stream that is read back from
 * the storage, {@link EsqlStreamQueryAction.ResultStream#complete()} says that the whole result was delivered; any error, including
 * one raised after the success footer was published, makes it false, and so does ending at a limit.
 * {@code next_offset} is the position in the whole result of the first row that was not sent: the row the response started at,
 * see {@link EsqlStreamQueryAction.ResultStream#firstRow()}, plus the number of rows written to it. For a running query, which
 * starts at 0, that is the number of rows written. It counts rows written, not rows the client received.</p>
 *
 * <p>{@code max_rows} and {@code max_bytes} (see {@link StreamOptions}) end the response early. Bytes are counted
 * for the columns line and every row line, not the last line, and the first row is always written. The limits are
 * checked after each row. A response ends at a limit only when the result is known to have more rows: either the
 * limit falls inside a page, or the next signal after a page that filled it is another page. If that signal is the
 * end of the result instead, the response ends normally with {@code complete: true} (or what
 * {@link EsqlStreamQueryAction.ResultStream#complete()} says), so a result that is exactly as large as the limit is reported as
 * complete.</p>
 *
 * <p>The HTTP response is not sent until the publisher delivers the first page, the success footer or the
 * error. So a {@code 200} response never ends in an error without at least one row line before it.</p>
 *
 * <p>Each logical unit maps to one {@link ChunkedRestResponseBodyPart}. The columns and error parts each
 * emit a single small NDJSON line and ignore the {@code sizeHint} argument to {@code encodeChunk}. The
 * page and footer parts respect {@code sizeHint} and may span multiple {@code encodeChunk} calls: pages
 * because a page's row count and per-row JSON width are both unbounded; the footer because the
 * profile payload (when present) contains one entry per driver across all nodes. Pages are never coalesced
 * across parts: the next page is only available via an async {@code request(1)} call, and buffering to fill
 * a chunk would hold rows back from the client.</p>
 */
public class EsqlStreamResponseListener implements ActionListener<ActionResponse.Empty> {

    private static final Logger logger = LogManager.getLogger(EsqlStreamResponseListener.class);

    private final RestChannel channel;
    private final HttpChannel httpChannel;
    private final ThreadContext threadContext;
    private final Client client;
    private final ProjectId projectId;
    private final EscfBulkService escfBulkService;
    private final CircuitBreaker breaker;
    private final StreamOptions options;
    private final TimeValue keepAlive;
    private final StreamMetrics metrics;

    private final LongSupplier nanoTime;
    private final long startNanos;
    private final AtomicBoolean terminalEmitted = new AtomicBoolean(false);
    /**
     * How the response ended. It is set once, by whichever path wins {@link #terminalEmitted}, so it names what the response did
     * and not what the query did afterwards: a response that ends at a limit cancels the query, which fails with a cancellation
     * that must not overwrite the limit. Still {@code null} when the response is released before any of those paths ran.
     * The exceptions are a failure while encoding a chunk, see {@link #onEncodingFailure()}, and a failed send of the first part,
     * see {@link #onDeferredSendFailure} (a {@code sendResponse} that throws while sending the first part): in both the response
     * fails after an outcome may already have been set.
     * An outcome picked after the connection has closed is recorded as {@code CLIENT_CLOSED}, see {@link #decideTermination}.
     */
    private final AtomicReference<StreamMetrics.Termination> termination = new AtomicReference<>();
    private final AtomicBoolean metricsRecorded = new AtomicBoolean(false);

    private enum SendState {
        IDLE,
        IN_PROGRESS,
        RELEASED_IN_PROGRESS
    }

    /**
     * Whether a deferred send ({@link #sendDeferred}) is in progress, and whether the response was released during it. When a send
     * throws, {@code DefaultRestChannel} closes the response before rethrowing, which runs {@link #release()} before
     * {@link #onDeferredSendFailure} can set the failure outcome. So while a send is in progress {@link #release()} does not record
     * the metrics, it only notes the release, and {@link #sendDeferred} records them once the send has ended and the outcome is final.
     * Only recording the sample is deferred: its duration is still taken at the release, see {@link #releasedMillis}.
     */
    private final AtomicReference<SendState> deferredSendState = new AtomicReference<>(SendState.IDLE);
    /**
     * Milliseconds after {@link #startNanos} at which the response was first released, or {@code -1} before then. It is taken
     * when the response is released, even when recording the metrics is deferred (see {@link #deferredSendState}), so the
     * duration ends when the response closed and does not include the cleanup and failure handling that run after it.
     */
    private final AtomicLong releasedMillis = new AtomicLong(-1);
    /**
     * Milliseconds after {@link #startNanos} at which the first chunk with a row was encoded (before the HTTP write), or {@code -1}
     * while none has been.
     */
    private final AtomicLong firstRowMillis = new AtomicLong(-1);
    private volatile boolean subscribed = false;
    private final StreamingSubscriber subscriber = new StreamingSubscriber();

    private final Object continuationMonitor = new Object();
    private ActionListener<ChunkedRestResponseBodyPart> nextBodyPartListener;
    private ChunkedRestResponseBodyPart pendingTerminalPart;
    private ChunkedRestResponseBodyPart pendingPagePart;
    private boolean released = false;

    private volatile PageStreamPublisher publisher;
    private volatile List<ColumnInfoImpl> columns;
    private volatile boolean[] nullColumns;
    private volatile ZoneId zoneId;
    /** Whether the query has recorded failures so far; read when this listener builds its own last line. */
    private volatile BooleanSupplier isPartial = () -> false;
    /** The warnings of the phases that have completed so far; read when this listener builds its own last line. */
    private volatile Supplier<Set<String>> completedWarnings = Set::of;
    private final AtomicReference<Page> inFlightPage = new AtomicReference<>();
    private final AtomicLong rowsWritten = new AtomicLong();
    private final AtomicLong bytesWritten = new AtomicLong();
    /**
     * Whether this is the read of a stored stream, as {@code GET /_query/stream/{id}} does, and not the response of a running query,
     * as {@code POST /_query/stream} is. Only the first line depends on it: a stored read always shows the id of the stream it reads,
     * while a running query shows an id only when it stores its result.
     */
    private volatile boolean storedRead;
    /** See {@link EsqlStreamQueryAction.ResultStream#firstRow()}. */
    private volatile long firstRow;
    /** See {@link EsqlStreamQueryAction.ResultStream#complete()}. Not read when a limit or an error ends the response. */
    private volatile BooleanSupplier complete = () -> true;
    /** See {@link EsqlStreamQueryAction.ResultStream#limitFooter()}. {@code null} to build the line here. */
    private volatile Supplier<PageStreamPublisher.StreamFooter> limitFooter;
    private volatile SystemIndexStreamWriter writer;
    private volatile Exception storeFailure;
    private volatile String streamId;
    private volatile boolean streamIdEncoded;
    private final AtomicLong rowsSeen = new AtomicLong();
    private volatile long currentOffset;
    private volatile Supplier<ThreadContext.StoredContext> contextRestorer;
    private boolean responseSent = false;

    private volatile PageStreamPublisher.StreamFooter preHeaderFailureFooter;

    /**
     * A listener for the read of a stored stream. It has no writer, so it stores nothing, and it records no stream metrics, which
     * count {@code POST /_query/stream} only.
     *
     * @param firstRow the row the response starts at. It is passed here and not only with the stream, so that a failure before the
     *                 stream starts still reports it as {@code next_offset}
     */
    EsqlStreamResponseListener(RestChannel channel, ThreadContext threadContext, StreamOptions options, long firstRow) {
        this(channel, threadContext, null, null, null, null, options, null, StreamMetrics.NOOP);
        this.firstRow = firstRow;
        this.storedRead = true;
    }

    EsqlStreamResponseListener(
        RestChannel channel,
        ThreadContext threadContext,
        Client client,
        ProjectId projectId,
        EscfBulkService escfBulkService,
        CircuitBreaker breaker,
        StreamOptions options,
        TimeValue keepAlive,
        StreamMetrics metrics
    ) {
        this(channel, threadContext, client, projectId, escfBulkService, breaker, options, keepAlive, metrics, System::nanoTime);
    }

    /** The clock is a parameter so that tests can control the durations this listener reports. */
    EsqlStreamResponseListener(
        RestChannel channel,
        ThreadContext threadContext,
        Client client,
        ProjectId projectId,
        EscfBulkService escfBulkService,
        CircuitBreaker breaker,
        StreamOptions options,
        TimeValue keepAlive,
        StreamMetrics metrics,
        LongSupplier nanoTime
    ) {
        this.nanoTime = nanoTime;
        this.startNanos = nanoTime.getAsLong();
        this.channel = channel;
        this.httpChannel = channel.request().getHttpChannel();
        this.threadContext = threadContext;
        this.client = client;
        this.projectId = projectId;
        this.escfBulkService = escfBulkService;
        this.breaker = breaker;
        this.options = options;
        this.keepAlive = keepAlive;
        this.metrics = metrics;
    }

    /** How a response that ended with {@code e} is reported: a cancellation is a client that went away, anything else a failure. */
    private static StreamMetrics.Termination terminationOf(Exception e) {
        return ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null
            ? StreamMetrics.Termination.CLIENT_CLOSED
            : StreamMetrics.Termination.FAILED;
    }

    /**
     * Sets how the response ended, unless an outcome was already set. If the connection is already closed, the client went away
     * before this outcome was picked, so the response is recorded as {@code CLIENT_CLOSED}. A cancellation that the close causes
     * arrives asynchronously and may come after a page or the end of the result has already picked an outcome.
     * A close after this call does not change the outcome.
     */
    private void decideTermination(StreamMetrics.Termination outcome) {
        termination.compareAndSet(null, httpChannel.isOpen() ? outcome : StreamMetrics.Termination.CLIENT_CLOSED);
    }

    /**
     * Records that encoding a chunk failed on the server. The connection is closed right after, so the client gets a body with no
     * valid last line: the response failed, whatever was decided before (see {@link StreamMetrics.Termination#FAILED}, which
     * covers this truncated case). This overwrites an outcome that was already set (for
     * example {@code COMPLETED}, set when the success footer was published but not yet encoded), where the other paths only set
     * it if none was set. Without it a failure here would be recorded as a client that went away, or as a success.
     */
    private void onEncodingFailure() {
        termination.set(StreamMetrics.Termination.FAILED);
    }

    /**
     * Reports the response to the metrics, once: this runs from {@link #release()}, which can run more than once, and after the
     * last row and byte are counted. A response released with no outcome decided was cut off by the client.
     */
    private void recordMetrics() {
        if (metricsRecorded.compareAndSet(false, true) == false) {
            return;
        }
        assert releasedMillis.get() >= 0 : "metrics recorded before the response was released";
        StreamMetrics.Termination ended = termination.get();
        metrics.recordResponse(
            options.store().toString(),
            ended != null ? ended : StreamMetrics.Termination.CLIENT_CLOSED,
            options.hasRowLimit(),
            options.hasByteLimit(),
            rowsWritten.get(),
            bytesWritten.get(),
            releasedMillis.get(),
            firstRowMillis.get()
        );
    }

    /** Whether the rows and bytes written so far already fill {@code max_rows} or {@code max_bytes}. */
    private boolean limitReached() {
        return options.reached(rowsWritten.get(), bytesWritten.get());
    }

    /**
     * The last line of a response that ended at {@code max_rows} or {@code max_bytes}. The query did not finish, so there is
     * no completion info, {@code _clusters} or profile, and {@code complete} is false. The warnings come from the query's
     * captured context, so the line is the same whichever thread ends the response. If the store failed ({@code failure} is not
     * null), the line is an error footer instead.
     * <p>
     * A stream that is read back from the storage supplies this line itself, see
     * {@link EsqlStreamQueryAction.ResultStream#limitFooter()}.
     */
    private ChunkedRestResponseBodyPart limitFooterPart(Exception failure) {
        if (failure != null) {
            return new NdjsonFooterBodyPart(fallbackFailureFooter(failure), false);
        }
        Supplier<PageStreamPublisher.StreamFooter> supplied = limitFooter;
        if (supplied != null) {
            return new NdjsonFooterBodyPart(supplied.get(), false);
        }
        long elapsedMillis = (nanoTime.getAsLong() - startNanos) / 1_000_000L;
        PageStreamPublisher.StreamFooter footer = new PageStreamPublisher.StreamFooter(
            RestStatus.OK.getStatus(),
            elapsedMillis,
            isPartial.getAsBoolean(),
            queryWarnings(),
            null,
            null,
            null,
            null
        );
        return new NdjsonFooterBodyPart(footer, false);
    }

    /**
     * Ends the response at a limit. The caller has already seen that the result has more rows (a page, or the rest of the
     * current page), so the response is incomplete. Only one last line is ever written: if the response already ended some
     * other way, this does nothing. The query is cancelled when the response is released. If the store failed, the last line is an
     * error, so the response is recorded as {@code FAILED} (as {@code onComplete} does) and not as ending at a limit.
     */
    private void finishAtLimit() {
        if (terminalEmitted.compareAndSet(false, true) == false) {
            return;
        }
        // Read once, so the metric and the last line agree even if the store fails while this runs.
        Exception failure = storeFailure;
        decideTermination(
            failure != null ? StreamMetrics.Termination.FAILED
                : options.rowLimitReached(rowsWritten.get()) ? StreamMetrics.Termination.LIMIT_ROWS
                : StreamMetrics.Termination.LIMIT_BYTES
        );
        ChunkedRestResponseBodyPart footerPart = limitFooterPart(failure);
        if (responseSent == false) {
            // Nothing was sent yet (max_rows is 0): the response is the columns line and this last line.
            responseSent = true;
            synchronized (continuationMonitor) {
                pendingTerminalPart = footerPart;
            }
            sendDeferred(RestStatus.OK, new NdjsonColumnsBodyPart(columns, nullColumns), null);
            return;
        }
        deliverTerminalPart(footerPart);
    }

    /** Hands the last part to the response: to the continuation that is waiting for it, or parks it until one asks. */
    private void deliverTerminalPart(ChunkedRestResponseBodyPart footerPart) {
        ActionListener<ChunkedRestResponseBodyPart> next;
        synchronized (continuationMonitor) {
            next = nextBodyPartListener;
            if (next != null) {
                nextBodyPartListener = null;
            } else {
                pendingTerminalPart = footerPart;
            }
        }
        if (next != null) {
            next.onResponse(footerPart);
        }
    }

    void setPreHeaderFailureFooter(PageStreamPublisher.StreamFooter footer) {
        this.preHeaderFailureFooter = footer;
    }

    private PageStreamPublisher.StreamFooter fallbackFailureFooter(Exception e) {
        long elapsedMillis = (nanoTime.getAsLong() - startNanos) / 1_000_000L;
        return new PageStreamPublisher.StreamFooter(
            ExceptionsHelper.status(e).getStatus(),
            elapsedMillis,
            isPartial.getAsBoolean(),
            queryWarnings(),
            null,
            null,
            e,
            null
        );
    }

    /**
     * The query's warnings, read from the context captured when the stream started rather than from the calling thread,
     * which may be a Netty thread whose context holds none of the query's response headers. The warnings of the phases that
     * have already completed are not in those headers, so they are added from {@link #completedWarnings}, which keeps the
     * line consistent with {@code is_partial} when an earlier phase is what made the query partial.
     */
    private List<String> queryWarnings() {
        Supplier<ThreadContext.StoredContext> restorer = contextRestorer;
        if (restorer == null) {
            // Before the stream started: the caller is still on the query's own thread.
            return TransportEsqlStreamQueryAction.footerWarnings(threadContext, completedWarnings.get());
        }
        try (ThreadContext.StoredContext ignored = restorer.get()) {
            return TransportEsqlStreamQueryAction.footerWarnings(threadContext, completedWarnings.get());
        }
    }

    /**
     * Turns a success footer into a failure footer for a stream that failed after the footer was published,
     * keeping its timing, warnings, completion info, clusters and profile.
     */
    private static PageStreamPublisher.StreamFooter footerWithError(PageStreamPublisher.StreamFooter footer, Exception e) {
        return new PageStreamPublisher.StreamFooter(
            ExceptionsHelper.status(e).getStatus(),
            footer.tookMillis(),
            footer.isPartial(),
            footer.warnings(),
            footer.completionInfo(),
            footer.clusters(),
            e,
            footer.profile(),
            footer.failedPeakMemoryBytes()
        );
    }

    public ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener() {
        return ActionListener.wrap(this::initializeStream, this::onFailure);
    }

    @Override
    public void onResponse(ActionResponse.Empty empty) {
        // Compute has finished; the footer was already delivered through publisher.completeWithFooter.
        assert subscribed : "the transport action completed successfully without ever initializing the stream";
    }

    private void initializeStream(EsqlStreamQueryAction.ResultStream resultStream) {
        // a different row would give a next_offset that makes the client read rows again, or skip some
        assert firstRow == resultStream.firstRow()
            : "the stream starts at row [" + resultStream.firstRow() + "] but the listener was created for row [" + firstRow + "]";
        this.publisher = resultStream.publisher();
        this.columns = resultStream.columns();
        this.nullColumns = resultStream.nullColumns();
        this.zoneId = resultStream.zoneId();
        this.isPartial = resultStream.isPartial();
        this.completedWarnings = resultStream.completedWarnings();
        this.firstRow = resultStream.firstRow();
        this.complete = resultStream.complete();
        this.limitFooter = resultStream.limitFooter();
        if (storedRead) {
            assert resultStream.streamId() != null : "the read of a stored stream needs the id of the stream";
            // a running query writes its id only when it stores its result, and gets it from the writer below
            this.streamId = resultStream.streamId().encoded();
        }
        assert zoneId != null : "ResultStream must carry the resolved query time zone";
        this.contextRestorer = threadContext.newRestorableContext(false);
        if (client != null && options.store() != StreamOptions.Store.NONE) {
            writer = new SystemIndexStreamWriter(
                createSystemIndexClient(client, projectId),
                escfBulkService,
                breaker,
                TransportVersion.current(),
                this::onStoreFailure
            );
            streamId = writer.createStarted(
                resultStream.streamId(),
                Instant.ofEpochMilli(client.threadPool().absoluteTimeInMillis() + keepAlive.millis()),
                zoneId,
                List.copyOf(columns),
                resultStream.originHeaders(),
                List.of()
            );
        }
        resultStream.publisher().subscribe(subscriber);
        subscribed = true;
        requestNextPage();
    }

    void onStoreFailure(Exception e) {
        logger.warn("Failed to store stream data", e);
        storeFailure = e;
        boolean stop;
        if (limitReached()) {
            finishAtLimit();
            stop = true;
        } else {
            synchronized (continuationMonitor) {
                stop = released;
            }
        }
        Flow.Subscription subscription = subscriber.subscription;
        if (stop && subscription != null) {
            subscription.cancel();
        }
    }

    private void requestNextPage() {
        Flow.Subscription subscription = subscriber.subscription;
        if (storeFailure != null && limitReached()) {
            finishAtLimit();
            subscription.cancel();
        } else if (writer == null) {
            subscription.request(1);
        } else {
            writer.onCapacity(() -> subscription.request(1));
        }
    }

    private void release() {
        releasedMillis.compareAndSet(-1, (nanoTime.getAsLong() - startNanos) / 1_000_000L);
        if (deferredSendState.compareAndSet(SendState.IN_PROGRESS, SendState.RELEASED_IN_PROGRESS) == false) {
            recordMetrics();
        }
        synchronized (continuationMonitor) {
            released = true;
            nextBodyPartListener = null;
        }
        Flow.Subscription subscription = subscriber.subscription;
        boolean keepStoring = writer != null
            && streamIdEncoded
            && storeFailure == null
            && (options.store() == StreamOptions.Store.ALL || terminalEmitted.get());
        try {
            if (subscription != null && keepStoring == false) {
                subscription.cancel();
                if (writer != null) {
                    writer.markCanceled((nanoTime.getAsLong() - startNanos) / 1_000_000L);
                }
            }
        } finally {
            Page page = inFlightPage.getAndSet(null);
            if (page != null) {
                if (keepStoring) {
                    writer.appendPage(currentOffset, page);
                }
                page.releaseBlocks();
                if (keepStoring) {
                    requestNextPage();
                }
            }
        }
    }

    @Override
    public void onFailure(Exception e) {
        try {
            if (subscribed) {
                logger.debug("transport failure after stream started; delivering the error via the publisher", e);
                return;
            }
            if (terminalEmitted.compareAndSet(false, true) == false) {
                logger.debug("failure response already sent; discarding duplicate onFailure", e);
                return;
            }
            decideTermination(terminationOf(e));
            PageStreamPublisher.StreamFooter footer = preHeaderFailureFooter != null ? preHeaderFailureFooter : fallbackFailureFooter(e);
            RestStatus status = RestStatus.fromCode(footer.status());
            RestResponse response = RestResponse.chunked(status, new NdjsonFooterBodyPart(footer, false), this::release);
            if (e instanceof ElasticsearchException ese) {
                response.copyHeaders(ese);
            }
            channel.sendResponse(response);
        } catch (Exception inner) {
            inner.addSuppressed(e);
            logger.error("failed to send failure response", inner);
        } finally {
            PageStreamPublisher p = publisher;
            if (p != null) {
                p.failStream(e);
            }
        }
    }

    private void sendDeferred(RestStatus status, ChunkedRestResponseBodyPart firstPart, @Nullable Exception error) {
        try (ThreadContext.StoredContext ignored = contextRestorer.get()) {
            try {
                RestResponse response = RestResponse.chunked(status, firstPart, this::release);
                if (error instanceof ElasticsearchException ese) {
                    response.copyHeaders(ese);
                }
                deferredSendState.set(SendState.IN_PROGRESS);
                channel.sendResponse(response);
            } catch (Exception e) {
                onDeferredSendFailure(status, e);
            } finally {
                if (deferredSendState.getAndSet(SendState.IDLE) == SendState.RELEASED_IN_PROGRESS) {
                    recordMetrics();
                }
            }
        }
    }

    /**
     * Handles a {@code sendResponse} that throws while sending the first part. A write failure that the HTTP layer reports later,
     * through the response's completion listener, does not come here: it only runs {@link #release()}, so the outcome decided
     * before the send stands. This overwrites the outcome with {@code set}, where most paths only set it if none
     * was set: {@code onComplete}, {@code finishAtLimit} and {@code onError} decide the outcome before they send, but when the
     * send fails what they decided never reached the client, so the response must not be recorded as completed or as ended
     * at a limit. This takes effect because the metrics are not recorded while the send is in progress, see
     * {@link #deferredSendState}.
     *
     * <p>The error response sent at the end is best effort. On the real REST path the channel has already marked the response as
     * sent, so it rejects this second send and the client gets no error body. In production the rejection is an
     * {@code IllegalStateException}, which is only logged here. With assertions enabled, as in tests, {@code RestController}
     * throws an {@code AssertionError} instead, which escapes this method, so this method does not return normally there.
     * The cleanup above has already run by then. See {@link StreamMetrics.Termination#FAILED}.</p>
     */
    private void onDeferredSendFailure(RestStatus status, Exception e) {
        logger.warn("failed to send streaming response", e);
        terminalEmitted.set(true);
        termination.set(terminationOf(e));
        synchronized (continuationMonitor) {
            pendingPagePart = null;
            pendingTerminalPart = null;
        }
        release();
        publisher.failStream(e);
        if (status != RestStatus.OK) {
            return;
        }
        try {
            PageStreamPublisher.StreamFooter footer = fallbackFailureFooter(e);
            RestStatus errorStatus = RestStatus.fromCode(footer.status());
            channel.sendResponse(RestResponse.chunked(errorStatus, new NdjsonFooterBodyPart(footer, false), this::release));
        } catch (Exception inner) {
            inner.addSuppressed(e);
            logger.warn("failed to send failure response", inner);
        }
    }

    private void requestNextChunk(ActionListener<ChunkedRestResponseBodyPart> listener) {
        ChunkedRestResponseBodyPart ready;
        synchronized (continuationMonitor) {
            if (pendingPagePart != null) {
                ready = pendingPagePart;
                pendingPagePart = null;
            } else if (pendingTerminalPart != null) {
                ready = pendingTerminalPart;
                pendingTerminalPart = null;
            } else {
                ready = null;
                nextBodyPartListener = listener;
            }
        }
        if (ready != null) {
            listener.onResponse(ready);
        } else {
            // IMPORTANT: subscription.request(1) must be called *after* releasing continuationMonitor.
            // PageStreamPublisher.deliverPages() calls subscriber.onNext() outside its own monitor, and
            // onNext() acquires continuationMonitor. If request(1) were called while holding
            // continuationMonitor the lock order would be continuationMonitor → publisher-monitor in this
            // direction but publisher-monitor → continuationMonitor in deliverPages(), creating a deadlock.
            Flow.Subscription subscription = subscriber.subscription;
            assert subscription != null : "requestNextChunk before onSubscribe; initializeStream must subscribe before sendResponse";
            requestNextPage();
        }
    }

    private class StreamingSubscriber implements Flow.Subscriber<Page> {
        private volatile Flow.Subscription subscription;

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void onNext(Page page) {
            int positions = page.getPositionCount();
            if (positions > 0) {
                currentOffset = rowsSeen.getAndAdd(positions);
            }
            if (limitReached()) {
                // The last page filled the limit exactly and this page shows that the result goes on, so the response
                // ends here, incomplete. (If the result had ended instead, onComplete would have run.) The Driver drops empty
                // pages, but one that got here would prove nothing, so it is skipped and the next signal decides.
                boolean moreRows = positions > 0;
                if (writer != null) {
                    writer.appendPage(currentOffset, page);
                }
                page.releaseBlocks();
                if (moreRows) {
                    finishAtLimit();
                }
                if (moreRows == false || writer != null) {
                    requestNextPage();
                }
                return;
            }
            if (responseSent == false) {
                responseSent = true;
                Page previous = inFlightPage.getAndSet(page);
                assert previous == null : "a page is already in flight before the response was sent";
                synchronized (continuationMonitor) {
                    pendingPagePart = new NdjsonPageBodyPart(page, columns, nullColumns, zoneId);
                }
                sendDeferred(RestStatus.OK, new NdjsonColumnsBodyPart(columns, nullColumns), null);
                return;
            }
            ActionListener<ChunkedRestResponseBodyPart> next;
            synchronized (continuationMonitor) {
                next = released ? null : nextBodyPartListener;
                nextBodyPartListener = null;
                if (next != null) {
                    Page previous = inFlightPage.getAndSet(page);
                    assert previous == null : "a page is already in flight; demand must be one page at a time";
                }
            }
            if (next == null) {
                if (writer != null) {
                    writer.appendPage(currentOffset, page);
                }
                page.releaseBlocks();
                if (writer != null) {
                    requestNextPage();
                }
                return;
            }
            next.onResponse(new NdjsonPageBodyPart(page, columns, nullColumns, zoneId));
        }

        @Override
        public void onError(Throwable throwable) {
            Exception e = throwable instanceof Exception ex ? ex : new RuntimeException(throwable);
            if (writer != null) {
                long tookMillis = (nanoTime.getAsLong() - startNanos) / 1_000_000L;
                if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null) {
                    writer.markCanceled(tookMillis);
                } else {
                    writer.markFailed(tookMillis, e);
                }
            }
            if (terminalEmitted.compareAndSet(false, true)) {
                decideTermination(terminationOf(e));
                PageStreamPublisher.StreamFooter footer = publisher.footer();
                if (footer == null) {
                    footer = fallbackFailureFooter(e);
                } else if (footer.error() == null) {
                    // completeWithFooter ran, then the stream failed: the stored footer is a success footer, but the
                    // buffered pages were dropped, so it must be reported as a failure.
                    footer = footerWithError(footer, e);
                }
                ChunkedRestResponseBodyPart footerPart = new NdjsonFooterBodyPart(footer, false);
                if (responseSent == false) {
                    responseSent = true;
                    sendDeferred(RestStatus.fromCode(footer.status()), footerPart, footer.error());
                    return;
                }
                deliverTerminalPart(footerPart);
            }
        }

        @Override
        public void onComplete() {
            if (writer != null) {
                PageStreamPublisher.StreamFooter completed = publisher.footer();
                writer.markComplete(completed.isPartial(), completed.tookMillis());
            }
            if (terminalEmitted.compareAndSet(false, true)) {
                PageStreamPublisher.StreamFooter footer = publisher.footer();
                Exception failure = storeFailure;
                decideTermination(failure == null ? StreamMetrics.Termination.COMPLETED : StreamMetrics.Termination.FAILED);
                ChunkedRestResponseBodyPart footerPart = failure == null
                    ? new NdjsonFooterBodyPart(footer, complete.getAsBoolean())
                    : new NdjsonFooterBodyPart(footerWithError(footer, failure), false);
                if (responseSent == false) {
                    responseSent = true;
                    synchronized (continuationMonitor) {
                        pendingTerminalPart = footerPart;
                    }
                    sendDeferred(RestStatus.OK, new NdjsonColumnsBodyPart(columns, nullColumns), null);
                    return;
                }
                deliverTerminalPart(footerPart);
            }
        }
    }

    private class NdjsonColumnsBodyPart implements ChunkedRestResponseBodyPart {
        private final List<ColumnInfoImpl> cols;
        private final boolean[] nullColumns;
        private boolean encoded = false;

        NdjsonColumnsBodyPart(List<ColumnInfoImpl> cols, boolean[] nullColumns) {
            this.cols = cols;
            this.nullColumns = nullColumns;
        }

        @Override
        public boolean isPartComplete() {
            return encoded;
        }

        @Override
        public boolean isLastPart() {
            return false;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            requestNextChunk(listener);
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            final RecyclerBytesStreamOutput out = new RecyclerBytesStreamOutput(recycler);
            try {
                writeJson(out, builder -> {
                    builder.startObject();
                    if (streamId != null) {
                        builder.field("stream_id", streamId);
                    }
                    if (nullColumns != null) {
                        builder.startArray("all_columns");
                        for (ColumnInfoImpl col : cols) {
                            col.toXContent(builder, channel.request());
                        }
                        builder.endArray();
                        builder.startArray("columns");
                        for (int c = 0; c < cols.size(); c++) {
                            if (nullColumns[c] == false) {
                                cols.get(c).toXContent(builder, channel.request());
                            }
                        }
                        builder.endArray();
                    } else {
                        builder.startArray("columns");
                        for (ColumnInfoImpl col : cols) {
                            col.toXContent(builder, channel.request());
                        }
                        builder.endArray();
                    }
                    builder.endObject();
                });
                out.write(NEWLINE);
                encoded = true;
                streamIdEncoded = streamId != null;
                bytesWritten.addAndGet(out.size());
                return out.moveToBytesReference();
            } catch (Exception e) {
                onEncodingFailure();
                logger.error("failure encoding columns chunk", e);
                IOUtils.closeWhileHandlingException(out);
                throw e;
            }
        }

        @Override
        public String getResponseContentTypeString() {
            return NDJSON_MEDIA_TYPE;
        }
    }

    private class NdjsonPageBodyPart implements ChunkedRestResponseBodyPart {
        private final Page page;
        // Holds the resume state across encodeChunk calls: the converters and the next row of the page.
        private final NdjsonRowWriter rows;
        private boolean encoded = false;           // true once the part is done: last row written, limit reached, or failure
        // The totals of the response only include a chunk once it is done, so the limit adds the chunk being written to them.
        private final NdjsonRowWriter.RowLimit limit = (rowsInChunk, bytesInChunk) -> options.reached(
            rowsWritten.get() + rowsInChunk,
            bytesWritten.get() + bytesInChunk
        );

        NdjsonPageBodyPart(Page page, List<ColumnInfoImpl> cols, boolean[] nullColumns, ZoneId zoneId) {
            this.page = page;
            this.rows = new NdjsonRowWriter(page, cols, nullColumns, zoneId);
        }

        @Override
        public boolean isPartComplete() {
            return encoded;
        }

        @Override
        public boolean isLastPart() {
            return false;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            requestNextChunk(listener);
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            if (inFlightPage.get() != page) {
                throw new IllegalStateException("in-flight page was already released; the response is torn down");
            }
            final RecyclerBytesStreamOutput chunkStream = new RecyclerBytesStreamOutput(recycler);
            try {
                // The writer writes rows until the chunk reaches sizeHint, the page ends or a limit is reached. It checks the limit
                // before each row, and once more when the chunk is full, so a reached limit is reported by the call that wrote the
                // last row and never costs an extra, empty chunk. A limit that falls on the last row of the page is not acted on
                // here: whether the result goes on is only known when the next signal arrives (see onNext and onComplete).
                final int written = rows.writeRows(chunkStream, channel.request(), sizeHint, limit);
                assert written > 0 || rows.allRowsWritten() : "a page part is only created while the limit is not reached (see onNext)";
                final boolean limitInsidePage = rows.stoppedAtLimit();
                rowsWritten.addAndGet(written);
                bytesWritten.addAndGet(chunkStream.size());
                if (written > 0) {
                    firstRowMillis.compareAndSet(-1, (nanoTime.getAsLong() - startNanos) / 1_000_000L);
                }
                if (rows.allRowsWritten() || limitInsidePage) {
                    encoded = true;
                    if (writer != null) {
                        if (limitInsidePage || options.store() == StreamOptions.Store.ALL) {
                            writer.appendPage(currentOffset, page);
                        } else {
                            writer.skipPage(currentOffset, page.getPositionCount());
                        }
                    }
                }
                if (limitInsidePage) {
                    // Rows of this page remain unsent, so the result goes on: end the response here. The rows are counted
                    // first so that next_offset in the last line includes this chunk.
                    finishAtLimit();
                    if (writer != null) {
                        requestNextPage();
                    }
                }
                return chunkStream.moveToBytesReference();
            } catch (Exception e) {
                onEncodingFailure();
                logger.error("failure encoding page chunk", e);
                encoded = true; // part is dead; never re-enter it
                IOUtils.closeWhileHandlingException(chunkStream);
                releasePage();
                if (writer != null) {
                    publisher.failStream(e);
                }
                throw e;
            } finally {
                if (encoded) {
                    releasePage();
                }
            }
        }

        private void releasePage() {
            if (inFlightPage.compareAndSet(page, null)) {
                page.releaseBlocks();
            }
        }

        @Override
        public String getResponseContentTypeString() {
            return NDJSON_MEDIA_TYPE;
        }
    }

    private class NdjsonFooterBodyPart implements ChunkedRestResponseBodyPart {
        private final PageStreamPublisher.StreamFooter footer;
        private final boolean complete;
        private boolean encoded = false;

        private RecyclerBytesStreamOutput target;
        private final OutputStream out = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                target.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                target.write(b, off, len);
            }
        };
        private XContentBuilder builder;                          // created on the first encodeChunk
        private Iterator<? extends ToXContent> contentIterator;  // built on the first encodeChunk

        NdjsonFooterBodyPart(PageStreamPublisher.StreamFooter footer, boolean complete) {
            this.footer = footer;
            this.complete = complete;
        }

        @Override
        public boolean isPartComplete() {
            return encoded;
        }

        @Override
        public boolean isLastPart() {
            return true;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            assert false : "no continuations";
            listener.onFailure(new IllegalStateException("no continuations available"));
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            final RecyclerBytesStreamOutput chunkStream = new RecyclerBytesStreamOutput(recycler);
            target = chunkStream;
            try {
                ToXContent.Params params = channel.request();
                if (builder == null) {
                    builder = XContentFactory.jsonBuilder(out);
                    builder.startObject();
                    Iterator<? extends ToXContent> statusChunk = Iterators.single((b, p) -> {
                        b.field("status", footer.status());
                        b.field("took", footer.tookMillis());
                        b.field(EsqlExecutionInfo.IS_PARTIAL_FIELD.getPreferredName(), footer.isPartial());
                        b.array("warnings", footer.warnings().toArray(String[]::new));
                        b.field("complete", complete);
                        b.field("next_offset", firstRow + rowsWritten.get());
                        if (footer.completionInfo() != null) {
                            DriverCompletionInfo ci = footer.completionInfo();
                            b.field("documents_found", ci.documentsFound());
                            b.field("values_loaded", ci.valuesLoaded());
                            b.field("rows_emitted", ci.rowsEmitted());
                            b.field("bytes_read", ci.bytesRead());
                            b.field("read_nanos", ci.readNanos());
                            b.field("cpu_nanos", ci.cpuNanos());
                            b.field("driver_nanos", ci.driverNanos());
                            b.field("search_load_nanos", ci.searchLoad().loadNanos());
                            b.field("search_cpu_nanos", ci.searchLoad().cpuNanos());
                            b.field("search_waiting_nanos", ci.searchLoad().waitingNanos());
                            b.field("search_peak_memory_bytes", ci.peakMemoryBytes());
                        } else if (footer.failedPeakMemoryBytes() > 0) {
                            // a failed query reports no stats, but how much memory it held
                            b.field("search_peak_memory_bytes", footer.failedPeakMemoryBytes());
                        }
                        if (footer.clusters() != null) {
                            b.field("_clusters");
                            footer.clusters().toXContent(b, p);
                        }
                        if (footer.error() != null) {
                            ElasticsearchException.generateFailureXContent(
                                b,
                                errorParams(footer.status()),
                                footer.error(),
                                channel.detailedErrorsEnabled()
                            );
                        }
                        return b;
                    });
                    contentIterator = footer.profile() != null
                        ? Iterators.concat(statusChunk, footer.profile().toXContentChunked(params))
                        : statusChunk;
                }
                while (contentIterator.hasNext()) {
                    contentIterator.next().toXContent(builder, params);
                    builder.flush();
                    if (chunkStream.size() >= sizeHint) {
                        break;
                    }
                }
                if (contentIterator.hasNext() == false) {
                    builder.endObject();
                    builder.close();
                    builder = null;
                    chunkStream.write(NEWLINE);
                    encoded = true;
                }
                final var result = chunkStream.moveToBytesReference();
                target = null;
                return result;
            } catch (Exception e) {
                onEncodingFailure();
                logger.error("failure encoding footer chunk", e);
                encoded = true;
                if (builder != null) {
                    // The footer object is half written, so skip the check that the JSON is well-formed.
                    try {
                        builder.closeAllowIllFormed();
                    } catch (Exception closeFailure) {
                        e.addSuppressed(closeFailure);
                    }
                    builder = null;
                }
                IOUtils.closeWhileHandlingException(chunkStream);
                target = null;
                throw e;
            }
        }

        @Override
        public String getResponseContentTypeString() {
            return NDJSON_MEDIA_TYPE;
        }
    }

    private ToXContent.Params errorParams(int statusCode) {
        ToXContent.Params params = channel.request();
        if (statusCode != RestStatus.UNAUTHORIZED.getStatus()
            && params.paramAsBoolean(RestController.ERROR_TRACE_PARAM, RestController.ERROR_TRACE_DEFAULT)) {
            params = new ToXContent.DelegatingMapParams(Map.of(REST_EXCEPTION_SKIP_STACK_TRACE, "false"), params);
        }
        return params;
    }

    @FunctionalInterface
    private interface JsonWriter {
        void write(XContentBuilder builder) throws IOException;
    }

    private static void writeJson(RecyclerBytesStreamOutput out, JsonWriter writer) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder(new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                out.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                out.write(b, off, len);
            }
        })) {
            writer.write(builder);
        }
    }
}
