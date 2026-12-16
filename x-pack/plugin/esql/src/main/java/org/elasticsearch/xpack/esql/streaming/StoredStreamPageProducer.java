/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction.ResultStream;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * Publishes the stored result of a stream to a {@link PageStreamPublisher}, which the REST layer writes the response from, for
 * {@code GET /_query/stream/{id}}. It does what the compute engine does for {@code POST /_query/stream}: it hands the
 * {@link ResultStream} to the {@link org.elasticsearch.xpack.esql.action.EsqlStreamResponseListener}, adds pages and ends the stream
 * with a footer. Nothing drives it, so it runs its own loop:
 * <ol>
 *   <li>wait until the client asks for more ({@link PageStreamPublisher#waitForWriting()}), so a slow client slows the reads;</li>
 *   <li>read a batch of pages from the stream index with a {@link SystemIndexStreamReader};</li>
 *   <li>decode the pages, add them, and wait again.</li>
 * </ol>
 * The stream ends at the end of the result, at {@code max_rows} or {@code max_bytes}, at the first read that finds no pages after
 * {@code wait_timeout}, when the client cancels, or on a failure.
 * <p>
 * The caller reads the metadata and checks the owner before the producer starts. The producer reads the metadata again only for a
 * stream that was running and has ended since, so that the last line has its final status. The transport action completes once, when
 * everything is handed to the publisher, or earlier if the subscriber cancels, and never before the reads under way end.
 * <p>
 * The reads wait for pages of a running stream until {@code wait_timeout} has passed since the start. After that, they return only the
 * pages that are already visible, and the first read that finds none ends the response. The client comes back with {@code next_offset}.
 * Only the first read, and the reads before the deadline, refresh the shard when they find nothing.
 */
public class StoredStreamPageProducer {

    private final CancellableTask task;
    private final GetStreamResultRequest request;
    private final SystemIndexStreamReader reader;
    private final BlockFactory blockFactory;
    private final ActionListener<ActionResponse.Empty> actionListener;
    private final int maxBatchRows;
    private final long maxBatchBytes;
    private final LongSupplier relativeTimeInMillis;
    private final long waitDeadlineMillis;

    private final PageStreamPublisher publisher = new PageStreamPublisher();
    private final PageStreamPublisher.Producer producer = publisher.registerProducer();
    private final AtomicBoolean actionListenerCompleted = new AtomicBoolean();
    private final RefCounted pendingWork = AbstractRefCounted.of(this::notifyActionListener);
    private volatile Exception actionFailure;
    /**
     * Set by the first of {@link #finish} and {@link #failRequest} to end the stream. The other one then does nothing, so the last
     * line always belongs to what ended the stream: the end of the read or a failure of the read, such as a cancelled task.
     */
    private final AtomicBoolean ended = new AtomicBoolean();

    /** The metadata the footer is built from: the one the stream was found with, or a newer one. */
    private volatile StreamMetadata latest;
    /**
     * Whether the response has the whole stored result, which the listener cannot tell from a stream that is running or was read only
     * up to {@code max_rows}. For a status only request: whether the stream is complete. See {@link #completeAt}.
     */
    private volatile boolean readComplete;
    /** The position in the result of the next row to read. */
    private long nextRow;
    /** The page to read next, or {@code -1} before the first read, which finds the page that holds {@code nextRow}. */
    private int nextSeq = -1;
    /** How many rows may still be read before {@code max_rows} is reached. */
    private long rowsLeft;
    /** Whether {@code max_rows} was reached before the last row of the pages of the last read, so rows of that read were not returned. */
    private boolean limitLeftRows;
    private boolean firstRead = true;

    /**
     * @param metadata the metadata of the stream, already checked: the stream exists, has not expired and belongs to the caller
     * @param maxBatchRows the most rows one read of pages returns, the value of {@code esql.stream.max_batch_rows}
     * @param maxBatchBytes the most bytes one read of pages returns, the value of {@code esql.stream.max_batch_bytes}
     */
    public StoredStreamPageProducer(
        CancellableTask task,
        GetStreamResultRequest request,
        StreamMetadata metadata,
        SystemIndexStreamReader reader,
        BlockFactory blockFactory,
        ActionListener<ActionResponse.Empty> actionListener,
        int maxBatchRows,
        long maxBatchBytes,
        LongSupplier relativeTimeInMillis
    ) {
        this.maxBatchRows = maxBatchRows;
        this.maxBatchBytes = maxBatchBytes;
        this.relativeTimeInMillis = relativeTimeInMillis;
        this.waitDeadlineMillis = relativeTimeInMillis.getAsLong() + request.waitTimeout().millis();
        this.task = task;
        this.request = request;
        this.latest = metadata;
        this.reader = reader;
        this.blockFactory = blockFactory;
        this.actionListener = actionListener;
        this.nextRow = request.offset();
        // clamped so that nextRow + rowsLeft cannot overflow
        this.rowsLeft = request.hasRowLimit()
            ? Math.min(request.maxRows(), Long.MAX_VALUE - request.offset())
            : Long.MAX_VALUE - request.offset();
    }

    public void start() {
        StreamMetadata metadata = latest;
        if (metadata.status() == StreamMetadata.Status.COMPLETE && metadata.completionInfo() != null) {
            long totalRows = metadata.completionInfo().rows();
            if (request.offset() > totalRows) {
                failRequestBeforeStart(
                    new StreamOffsetOutOfRangeException(
                        "offset [" + request.offset() + "] is beyond the end of the result [" + totalRows + "]"
                    )
                );
                return;
            }
        }
        if (task.isCancelled()) {
            failRequestBeforeStart(task.getTaskCancelledException());
            return;
        }
        request.resultStreamListener()
            .onResponse(
                new ResultStream(
                    columns(metadata),
                    publisher,
                    null,
                    metadata.zoneId(),
                    StreamId.decode(request.streamId()),
                    () -> isPartial(latest),
                    () -> Set.copyOf(latest.warnings()),
                    Map.of(),
                    request.offset(),
                    () -> readComplete,
                    // the last line when the listener ends the response at max_bytes: the same as when max_rows ends the reads
                    () -> footer(latest, false)
                )
            );
        // The listener of the result stream may have failed the stream without subscribing, and then nothing will ever close the
        // publisher: the action ends here, with the failure.
        Exception failedAtStart = publisher.failure();
        if (failedAtStart != null) {
            completeActionListener(failedAtStart);
            return;
        }
        // The action completes when everything is published, see finish(). If the subscriber cancels, or the stream fails, before that,
        // it completes here: nothing more will be published. Only the publisher can say which of the two it was, and when.
        publisher.addCloseListener(ActionListener.running(() -> completeActionListener(publisher.failure())));
        // A cancelled task ends the stream at once, and does not wait for a read that is under way.
        task.addListener(() -> failRequest(task.getTaskCancelledException()));
        try {
            if (request.statusOnly()) {
                // a request for the status gets the stored failure of a stream that failed
                finish(false, true);
            } else {
                readWhenRequested();
            }
        } catch (Exception e) {
            // The stream was handed to its listener, which now waits for it. A failure here, such as a reader that throws on the
            // first read, has to fail the stream too, or the response would never end.
            failRequest(e);
        }
    }

    /**
     * Reads the next batch once the client asks for more than the publisher already holds. The publisher wakes the producer after every
     * delivered page, so it asks again after each wake-up, as a driver asks {@code isBlocked}.
     */
    private void readWhenRequested() {
        IsBlockedResult blocked = publisher.waitForWriting();
        if (blocked.listener().isDone() == false) {
            blocked.listener().addListener(ActionListener.wrap(ignored -> readWhenRequested(), this::failRequest));
            return;
        }
        if (publisher.isClosed()) {
            // the subscriber cancelled or the stream ended: the close listener completes the request
            return;
        }
        readPages();
    }

    /**
     * Reads the next batch: from the page that holds {@code nextRow} the first time, and from the page after the last one read after
     * that.
     */
    private void readPages() {
        String id = request.streamId();
        long remainingWait = remainingWaitMillis();
        TimeValue waitTimeout = TimeValue.timeValueMillis(remainingWait);
        boolean refreshIfEmpty = firstRead || remainingWait > 0;
        TransportReadStreamPagesAction.Request read = nextSeq < 0
            ? TransportReadStreamPagesAction.Request.fromRow(id, nextRow, maxBatchRows, maxBatchBytes, waitTimeout, refreshIfEmpty)
            : TransportReadStreamPagesAction.Request.fromSeq(id, nextSeq, maxBatchRows, maxBatchBytes, waitTimeout, refreshIfEmpty);
        if (pendingWork.tryIncRef() == false) {
            return;
        }
        firstRead = false;
        reader.getStreamPages(
            read,
            ActionListener.releaseAfter(ActionListener.wrap(this::onPages, this::failRequest), pendingWork::decRef)
        );
    }

    /**
     * Hands the pages of one read to the publisher and decides what comes next: read more or end the response. The transport service
     * releases the response when this listener returns, by which time every page is decoded.
     */
    private void onPages(TransportReadStreamPagesAction.Response response) {
        boolean resultEnded;
        boolean hasPages;
        try {
            hasPages = response.pages().isEmpty() == false;
            resultEnded = response.resultEnded();
            if (hasPages && addPages(response.pages()) == false) {
                return;
            }
        } catch (Exception e) {
            failRequest(e);
            return;
        }
        if (hasPages && rowsLeft <= 0 && (limitLeftRows || resultEnded == false)) {
            // max_rows stopped the reads, and rows are left or may be. A limit that ends exactly at the last row of a result that has
            // ended is not this case: nothing is left, so the response ends like one of a read with no limit.
            finish(false, false);
        } else if (resultEnded) {
            finishEndedResult();
        } else if (hasPages || remainingWaitMillis() > 0) {
            readWhenRequested();
        } else {
            finish(false, false);
        }
    }

    private long remainingWaitMillis() {
        return Math.max(0, waitDeadlineMillis - relativeTimeInMillis.getAsLong());
    }

    /**
     * Adds the wanted rows: from {@code nextRow}, which may be inside the first page, to the end of the pages or to {@code max_rows}.
     * A page is decoded only when it is added.
     *
     * @return false if the subscriber is gone and the page was not taken
     */
    private boolean addPages(List<TransportReadStreamPagesAction.PageDocument> documents) throws IOException {
        limitLeftRows = false;
        for (TransportReadStreamPagesAction.PageDocument document : documents) {
            if (rowsLeft <= 0) {
                limitLeftRows = true;
                break;
            }
            if (document.offset() > nextRow) {
                throw new StreamOffsetOutOfRangeException(
                    "the rows from [" + nextRow + "] to [" + document.offset() + "] of the stream are not stored"
                );
            }
            Page page = document.asPage(blockFactory);
            boolean added = false;
            try {
                int positions = page.getPositionCount();
                // only the first page of a read from a row starts before it
                int from = (int) Math.min(positions, Math.max(0, nextRow - document.offset()));
                int to = (int) Math.min(positions, from + rowsLeft);
                limitLeftRows = to < positions;
                if (from > 0 || to < positions) {
                    Page slice = page.slice(from, to);
                    page.releaseBlocks();
                    page = slice;
                }
                int rows = to - from;
                nextRow += rows;
                rowsLeft -= rows;
                nextSeq = document.seq() + 1;
                added = true;
                if (producer.addPage(page) == false) {
                    return false;
                }
            } finally {
                if (added == false) {
                    page.releaseBlocks();
                }
            }
        }
        return true;
    }

    /**
     * The result ended. A stream that was running when it was found has ended since, so its metadata is read again for the last line
     * (its status, and the failure of a stream that failed). The owner is not checked again.
     */
    private void finishEndedResult() {
        if (latest.status() != StreamMetadata.Status.RUNNING) {
            finish(true, true);
            return;
        }
        if (pendingWork.tryIncRef() == false) {
            return;
        }
        reader.getStreamMetadata(request.streamId(), ActionListener.releaseAfter(ActionListener.wrap(fresh -> {
            latest = fresh;
            finish(true, true);
        }, this::failRequest), pendingWork::decRef));
    }

    /**
     * Ends the stream with the footer of the latest metadata.
     *
     * @param readToEnd whether a read found no more rows, as opposed to a limit that stopped the reads
     * @param reportStoredFailure whether the last line carries the stored failure of a stream that failed or was canceled. Not when
     *                            {@code max_rows} stopped the reads, or when a read found no page without seeing the end of the result:
     *                            stored rows may be left, and an error would keep the client from coming back for them. It gets the
     *                            failure from the read that sees the end of the result.
     */
    private void finish(boolean readToEnd, boolean reportStoredFailure) {
        StreamMetadata metadata = latest;
        // A request for the status reads no rows, so it asks whether the stream is complete, not whether this response has every row:
        // otherwise a client that waits for a stream to end by asking for its status would never see it end.
        boolean complete = request.statusOnly() ? metadata.status() == StreamMetadata.Status.COMPLETE : completeAt(metadata, readToEnd);
        PageStreamPublisher.StreamFooter footer = footer(metadata, reportStoredFailure);
        if (ended.compareAndSet(false, true) == false) {
            // the read failed first, for example its task was cancelled: the stream has its last line
            return;
        }
        readComplete = complete;
        producer.finish();
        // The rows that were published are delivered first, and then the last line, which carries the failure of the stream, if it failed.
        // The response is a success even when there is no row: the read worked, and the failure is the one of the query that stored the
        // stream, which was reported when it happened. An HTTP error for each read of it would report that failure again every time.
        publisher.completeWithFooter(footer);
        // everything is published: the action ends the way the publisher did
        completeActionListener(publisher.failure());
    }

    /**
     * Whether the response has the whole stored result: the stream is {@code COMPLETE} and the rows read reach the stored total, or
     * {@code readToEnd} when no total was stored. A stream that is running, failed or canceled is never complete, and neither is a read
     * that stopped before the total. A status only request is answered in {@link #finish}.
     * <p>
     * TODO (follow-up): a complete stream whose read finds no more rows before the stored total has lost pages. That should be an error.
     * It ends as not complete for now, and the client is told to come back.
     */
    private boolean completeAt(StreamMetadata metadata, boolean readToEnd) {
        if (metadata.status() != StreamMetadata.Status.COMPLETE) {
            return false;
        }
        Long totalRows = metadata.completionInfo() == null ? null : metadata.completionInfo().rows();
        if (totalRows == null) {
            // Without a stored row count the end can only be told from a read that found nothing more.
            return readToEnd;
        }
        // A read that started past the end has not delivered the result. start() rejects such an offset for a stream that had ended
        // when it was found; this is the stream that ended during the read.
        return nextRow >= totalRows && request.offset() <= totalRows;
    }

    /** Fails the request before the stream exists: nothing was handed to the listener of the result stream yet. */
    private void failRequestBeforeStart(Exception e) {
        producer.finish();
        completeActionListener(e);
    }

    /**
     * Fails the stream the client is reading and the action, once, unless the read already ended. The last line carries the failure of
     * this read, with the stored took and warnings of the stream.
     */
    private void failRequest(Exception e) {
        if (ended.compareAndSet(false, true) == false) {
            // the read already ended: what it published is delivered, with its last line
            return;
        }
        StreamMetadata metadata = latest;
        StreamMetadata.StreamCompletionInfo completion = metadata.completionInfo();
        publisher.failStream(
            e,
            footer(
                ExceptionsHelper.status(e).getStatus(),
                completion == null ? 0L : completion.tookMillis(),
                isPartial(metadata),
                metadata,
                e
            )
        );
        completeActionListener(e);
    }

    /**
     * Completes the listener of the action, once the reads under way end: the first call wins, because the stream can end in several
     * racing ways (a failed read, a cancelled task, a subscriber that went away, the end of the result).
     *
     * @param failure {@code null} for a success, as {@code POST /_query/stream} ends even when its last line carries an error, or the
     *                exception to fail the action with
     */
    private void completeActionListener(@Nullable Exception failure) {
        if (actionListenerCompleted.compareAndSet(false, true) == false) {
            return;
        }
        actionFailure = failure;
        pendingWork.decRef();
    }

    private void notifyActionListener() {
        Exception failure = actionFailure;
        if (failure != null) {
            actionListener.onFailure(failure);
        } else {
            actionListener.onResponse(ActionResponse.Empty.INSTANCE);
        }
    }

    private static List<ColumnInfoImpl> columns(StreamMetadata metadata) {
        return metadata.columns().stream().map(ColumnInfoImpl.class::cast).toList();
    }

    private static boolean isPartial(StreamMetadata metadata) {
        return metadata.completionInfo() != null && metadata.completionInfo().partial();
    }

    /**
     * The last line of a stream that is read back: status, {@code took} (0 while the stream runs), the stored warnings and, if
     * {@code reportStoredFailure}, the stored failure of a stream that failed or was canceled.
     */
    static PageStreamPublisher.StreamFooter footer(StreamMetadata metadata, boolean reportStoredFailure) {
        StreamMetadata.StreamCompletionInfo completion = metadata.completionInfo();
        long tookMillis = completion == null ? 0L : completion.tookMillis();
        boolean partial = isPartial(metadata);
        if (reportStoredFailure == false) {
            return footer(RestStatus.OK.getStatus(), tookMillis, partial, metadata, null);
        }
        return switch (metadata.status()) {
            case RUNNING, COMPLETE -> footer(RestStatus.OK.getStatus(), tookMillis, partial, metadata, null);
            case FAILED -> {
                StreamMetadata.StreamFailure failure = completion == null ? null : completion.failure();
                if (failure == null) {
                    Exception error = new ElasticsearchStatusException("{}", RestStatus.INTERNAL_SERVER_ERROR, "the stream failed");
                    yield footer(RestStatus.INTERNAL_SERVER_ERROR.getStatus(), tookMillis, partial, metadata, error);
                }
                // The stored status is null when its code is one this node does not know, which a newer node may have written. The
                // failure is still reported, with its reason, as an internal error.
                RestStatus status = failure.status() == null ? RestStatus.INTERNAL_SERVER_ERROR : failure.status();
                String type = failure.type();
                // the reason is an argument, not the message, so that braces in it are not read as placeholders
                Exception error = new ElasticsearchStatusException("{}", status, failure.reason() == null ? type : failure.reason()) {
                    @Override
                    protected String getExceptionName() {
                        // the type the failure was stored with, which is the one the POST reported it with
                        return type;
                    }
                };
                yield footer(status.getStatus(), tookMillis, partial, metadata, error);
            }
            case CANCELED -> {
                Exception error = new TaskCancelledException("the stream was canceled");
                yield footer(ExceptionsHelper.status(error).getStatus(), tookMillis, partial, metadata, error);
            }
        };
    }

    private static PageStreamPublisher.StreamFooter footer(
        int status,
        long tookMillis,
        boolean partial,
        StreamMetadata metadata,
        Exception error
    ) {
        return new PageStreamPublisher.StreamFooter(status, tookMillis, partial, metadata.warnings(), null, null, error, null);
    }
}
