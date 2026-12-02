/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction.ResultStream;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Publishes the stored result of a stream to a {@link PageStreamPublisher}, which the REST layer reads from to write the response.
 * <p>
 * It plays for {@code GET /_query/stream/{id}} the part that the compute engine plays for {@code POST /_query/stream}: it registers a
 * producer, hands the {@link ResultStream} to the {@link org.elasticsearch.xpack.esql.action.EsqlStreamResponseListener}, and then
 * adds pages and finishes the stream with a footer. Unlike a driver it has nobody to call it, so it runs its own loop:
 * <ol>
 *   <li>wait until the client asks for more ({@link PageStreamPublisher#waitForWriting()}), so a slow client slows the reads and the
 *       memory used is a few batches, not the result;</li>
 *   <li>read a batch of rows from the {@link StreamStorage};</li>
 *   <li>add the pages, and go back to waiting.</li>
 * </ol>
 * The metadata is read once, before the producer starts, by the caller, which also checks that the stream belongs to the user. It is
 * not read again before every batch: the owner of a stream does not change, and the status of a stream that has ended does not either.
 * Only a stream that was still running is looked at again, once, after a read that found no more rows, so that the last line says
 * what the stream is by then.
 * <p>
 * TODO (follow-up, page read): {@code wait_timeout} is not used yet, so a read never waits for rows. Wait for them, and test it,
 * when the pages are read from the index, where the storage can wait.
 * <p>
 * The stream ends when a read is empty, when {@code max_rows} rows were read, when the client cancels, or when something fails.
 * <p>
 * The transport action that runs this completes, as the one of {@code POST /_query/stream} does, when everything is published: the
 * footer or the failure was handed to the publisher, and the client may not have read it yet. It completes earlier if the subscriber
 * cancels before that. It completes once, whichever way the stream ends.
 */
public class StoredStreamPageProducer {

    /**
     * The most rows asked of the storage at once, so that a read of a large result does not hold the result in memory.
     * <p>
     * For testing purposes for now: it makes a large result come in several reads, which is what the tests of the in-memory store
     * check. The batch size is not tuned for the storage that reads from the index.
     * <p>
     * TODO (follow-up, page read): size a batch by bytes, not rows, because the memory a batch holds depends on how wide its rows are.
     */
    static final int READ_BATCH_ROWS = 1_000;

    private final CancellableTask task;
    private final GetStreamResultRequest request;
    private final StreamStorage storage;
    private final ActionListener<ActionResponse.Empty> actionListener;

    private final PageStreamPublisher publisher = new PageStreamPublisher();
    private final PageStreamPublisher.Producer producer = publisher.registerProducer();
    private final AtomicBoolean actionListenerCompleted = new AtomicBoolean();

    /**
     * The metadata the footer and the live views of the result stream are built from: the one the stream was found with, or, for a
     * stream that was running then, the one read after the last read.
     */
    private volatile StreamMetadata latest;
    /**
     * Whether the response has the whole stored result, not whether its last page was sent. For a status only request, which reads no
     * rows, it is whether the stream is complete. Set when the stream is finished, and read
     * by the listener through {@link ResultStream#complete()}, because the listener cannot tell a stream that is still running, or
     * that was read only up to {@code max_rows}, from one that reached the end. See {@link #completeAt}.
     */
    private volatile boolean readComplete;
    /** The position in the result of the next row to read. */
    private long nextRow;
    /** How many rows may still be read before {@code max_rows} is reached. */
    private long rowsLeft;

    /**
     * @param metadata the metadata of the stream, already checked: the stream exists, has not expired and belongs to the caller
     */
    public StoredStreamPageProducer(
        CancellableTask task,
        GetStreamResultRequest request,
        StreamMetadata metadata,
        StreamStorage storage,
        ActionListener<ActionResponse.Empty> actionListener
    ) {
        this.task = task;
        this.request = request;
        this.latest = metadata;
        this.storage = storage;
        this.actionListener = actionListener;
        this.nextRow = request.offset();
        // clamped so that nextRow + rowsLeft cannot overflow inside the storage
        this.rowsLeft = request.hasRowLimit()
            ? Math.min(request.maxRows(), Long.MAX_VALUE - request.offset())
            : Long.MAX_VALUE - request.offset();
    }

    /** Starts the stream: hands it to the listener of the request, and then reads the pages when the client asks for them. */
    public void start() {
        StreamMetadata metadata = latest;
        // An offset past the end of a finished stream is a 400, not an empty response that says complete. The prototype does not check
        // this; it is kept from the earlier version of this GET. A running stream has no known total, so its offset is not checked.
        if (metadata.status() == StreamMetadata.Status.COMPLETE && metadata.completionInfo() != null) {
            long totalRows = metadata.completionInfo().rows() == null ? Long.MAX_VALUE : metadata.completionInfo().rows();
            if (request.offset() > totalRows) {
                failRequestBeforeStart(
                    new IllegalArgumentException("offset [" + request.offset() + "] is beyond the end of the result [" + totalRows + "]")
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
                    null,
                    () -> isPartial(latest),
                    () -> Set.copyOf(latest.warnings()),
                    Map.of(),
                    request.streamId(),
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
            // The stream was handed to its listener, which now waits for it. A failure here, such as a storage that throws on the
            // first read, has to fail the stream too, or the response would never end.
            failRequest(e);
        }
    }

    /**
     * Reads the next batch once the client has asked for more than is already waiting in the publisher. The publisher wakes the producer
     * whenever a page was delivered, whether or not it is writable by then, so the answer is asked for again after every wake-up, as a
     * driver asks {@code isBlocked} again before it adds input.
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
        readPage();
    }

    /**
     * Reads the next batch of rows.
     * <p>
     * TODO (follow-up, page read): {@code wait_timeout} is not honored yet: the read returns at once, with the rows that are
     * stored. It will be honored in a follow-up PR, after the read of the pages from the index is wired in, where the storage can
     * wait for rows.
     */
    private void readPage() {
        long rows = Math.min(READ_BATCH_ROWS, rowsLeft);
        storage.getPages(request.streamId(), nextRow, rows, ActionListener.wrap(this::onPages, this::failRequest));
    }

    /**
     * Hands the pages of one read to the publisher, and decides what comes next: read more, or end the response.
     * <p>
     * TODO (follow-up, page read): revisit this method. Who owns the pages {@code getPages} returns decides whether the loop still
     * has to release the pages it did not reach, see {@link #releaseFrom}, and a storage that waits for rows may be able to say
     * whether the result ended, instead of the metadata being read again after an empty read.
     */
    private void onPages(List<Page> pages) {
        int handedOver = 0;
        try {
            for (Page page : pages) {
                int positions = page.getPositionCount();
                nextRow += positions;
                rowsLeft -= positions;
                handedOver++;
                // the producer owns the page from here on, whether it takes it or not
                if (producer.addPage(page) == false) {
                    releaseFrom(pages, handedOver);
                    return;
                }
            }
        } catch (RuntimeException e) {
            releaseFrom(pages, handedOver);
            failRequest(e);
            return;
        }
        if (pages.isEmpty() == false) {
            if (rowsLeft <= 0) {
                finish(false, false);
            } else {
                readWhenRequested();
            }
            return;
        }
        // An empty read. A stream that had ended when it was found has no more rows: its pages were all there before its status was.
        if (latest.status() != StreamMetadata.Status.RUNNING) {
            finish(true, true);
            return;
        }
        // The stream was running when it was found, and may have ended since: the last line has to say what it is now. The owner is not
        // checked again, it does not change.
        storage.getMetadata(request.streamId(), ActionListener.wrap(fresh -> {
            if (fresh == null) {
                throw new ResourceNotFoundException(request.streamId());
            }
            latest = fresh;
            if (fresh.status() == StreamMetadata.Status.RUNNING) {
                // Still running: this is all there is for now. Rows may have been added since the read of the pages, so the result
                // is not complete because that one read was empty.
                finish(false, true);
            } else {
                // It ended after the read of the pages, and rows may have been added before it did. They are read before the last
                // line, which may carry a failure: a client that sees one would not come back for them. The stream has ended now,
                // so the read that finds no more rows is the end.
                readPage();
            }
        }, this::failRequest));
    }

    /**
     * Releases the pages from {@code from} on, which were not handed to the producer. {@code getPages} returns pages that are already
     * built, so the ones the loop did not reach would otherwise leak.
     * <p>
     * TODO (follow-up, page read): the prototype (#167844) needs no such method, because its reader returns encoded pages and
     * decodes one at a time, straight into {@code addPage}. Decide whether {@code getPages} should hand over pages that are decoded
     * when taken, or one releasable object that owns the ones not taken yet, so that this method can go.
     */
    private static void releaseFrom(List<Page> pages, int from) {
        for (int i = from; i < pages.size(); i++) {
            pages.get(i).releaseBlocks();
        }
    }

    /**
     * Ends the stream with the footer of the latest metadata.
     *
     * @param readToEnd whether a read found no more rows, as opposed to a limit that stopped the reads
     * @param reportStoredFailure whether the last line carries the failure of a stream that failed or was canceled. It does not when
     *                            {@code max_rows} stopped the reads: stored rows may be left, and a client that sees an error would not
     *                            come back for them. The client gets the failure when it reads on, from the read that finds no more rows.
     */
    private void finish(boolean readToEnd, boolean reportStoredFailure) {
        StreamMetadata metadata = latest;
        // A request for the status reads no rows, so it asks whether the stream is complete, not whether this response has every row:
        // otherwise a client that waits for a stream to end by asking for its status would never see it end.
        readComplete = request.statusOnly() ? metadata.status() == StreamMetadata.Status.COMPLETE : completeAt(metadata, readToEnd);
        producer.finish();
        PageStreamPublisher.StreamFooter footer = footer(metadata, reportStoredFailure);
        if (footer.error() != null && publisher.rowsPublished() == 0) {
            // no row was published, so the response can still be an HTTP error
            publisher.failStream(footer.error(), footer);
        } else {
            // the rows that were published are delivered first, and then the last line, which carries the error
            publisher.completeWithFooter(footer);
        }
        // everything is published: the action ends the way the publisher did
        completeActionListener(publisher.failure());
    }

    /**
     * Whether the response has the whole stored result: the stream is {@code COMPLETE} and the rows read reach the stored total, or
     * {@code readToEnd} says that a read found nothing more when no total was stored. A stream that is running, failed or canceled
     * is never complete, and neither is a read that stopped before the total ({@code max_rows}). A status only request is not
     * answered here: it reads no rows, and says whether the stream is complete, see {@link #finish}.
     * <p>
     * TODO (follow-up, page read): a complete stream whose read finds no more rows before the stored total has lost pages. That must
     * be an error then. It is not one now, because the storage that reads from the index returns no pages yet: such a read ends as
     * not complete, and the client is told to come back.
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
     * Fails the stream the client is reading and the action, once: the first ending of the action wins. The last line carries the
     * failure of this read with what is stored about the stream, the time its query took and its warnings, as the last line does
     * however else the read ends. Without it the listener would report the time this request has run.
     */
    private void failRequest(Exception e) {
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
     * Completes the listener of the action, once: the first call wins and every later one does nothing, because the stream can end
     * in several ways that race (a failed read, a cancelled task, a subscriber that went away, the end of the result).
     *
     * @param failure how the action ends: {@code null} for a success, as {@code POST /_query/stream} ends even when its last line
     *                carries an error, or the exception to fail it with
     */
    private void completeActionListener(@Nullable Exception failure) {
        if (actionListenerCompleted.compareAndSet(false, true) == false) {
            return;
        }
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
     * The last line of a stream that is read back: status, {@code took} (0 while the stream runs), the warnings stored with the stream
     * and, if {@code reportStoredFailure}, the stored failure of a stream that failed or was canceled.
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
                Exception error = failure == null
                    ? new ElasticsearchStatusException("{}", RestStatus.INTERNAL_SERVER_ERROR, "the stream failed")
                    // the reason is an argument, not the message, so that braces in it are not read as placeholders
                    : new ElasticsearchStatusException(
                        "{}",
                        failure.status(),
                        failure.reason() == null ? failure.type() : failure.reason()
                    );
                yield footer(ExceptionsHelper.status(error).getStatus(), tookMillis, partial, metadata, error);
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
