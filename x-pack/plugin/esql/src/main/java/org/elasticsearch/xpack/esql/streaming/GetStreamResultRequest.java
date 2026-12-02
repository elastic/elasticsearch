/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * Request to read a stored stream result: the rows from {@link #offset()} on, limited by {@link #maxRows()} and {@link #maxBytes()} when
 * they are set.
 * <p>
 * The request runs on the node that receives it and is never sent to another node, so it is not serializable. Its task is cancellable so
 * that a client disconnect stops a wait for rows.
 * <p>
 * As for {@code EsqlStreamQueryRequest}, the stream itself is not the response of the action: the REST layer sets a
 * {@link #resultStreamListener()} that receives the columns and the {@code PageStreamPublisher} the pages are published to. The action
 * completes when everything is published.
 * <p>
 * Unlike the {@code max_bytes} of {@code POST /_query/stream}, which must be greater than 0, a {@code max_bytes} of {@code 0} is valid
 * here, and so is a {@code max_rows} of {@code 0}: either one asks for the status only, see {@link #statusOnly()}. The stream POST has to
 * write at least one row to make progress, but a read has no such need.
 */
public class GetStreamResultRequest extends UntypedActionRequest {

    /** Value of {@link #maxRows()} and {@link #maxBytes()} when the limit was not provided. */
    public static final long NO_LIMIT = -1L;

    /**
     * The longest {@code wait_timeout} accepted. A wait holds a connection and a listener, so it is bounded; a client that needs more
     * simply asks again, from the offset it has reached.
     */
    public static final TimeValue MAX_WAIT_TIMEOUT = TimeValue.timeValueMinutes(5);

    private final String streamId;
    private final long offset;
    private final long maxRows;
    private final long maxBytes;
    private final TimeValue waitTimeout;
    @Nullable
    private final ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener;

    /**
     * @param streamId    the stream id
     * @param offset      first row to return, {@code >= 0}
     * @param maxRows     stop after this many rows, {@code >= 0}, or {@link #NO_LIMIT}. {@code 0} returns the status only.
     * @param maxBytes    stop after about this many bytes of rows, {@code >= 0}, or {@link #NO_LIMIT}. {@code 0} returns the status only.
     * @param waitTimeout how long to wait for rows when there are none yet. TODO (follow-up, page read): it is validated and
     *                    carried, but not honored yet: a read returns at once. {@code null}, zero or negative means do not wait,
     *                    as an unset {@code wait_for_completion_timeout} does for the async API. Over REST the only negative value that
     *                    can be sent is {@code -1}, with or without a unit such as {@code -1s}, because the time parser rejects every other
     *                    negative duration. Must not exceed {@link #MAX_WAIT_TIMEOUT}.
     */
    public GetStreamResultRequest(String streamId, long offset, long maxRows, long maxBytes, TimeValue waitTimeout) {
        this(streamId, offset, maxRows, maxBytes, waitTimeout, null);
    }

    /**
     * @param resultStreamListener receives the stream once it starts, see {@link #resultStreamListener()}. Not part of {@link #equals}.
     */
    public GetStreamResultRequest(
        String streamId,
        long offset,
        long maxRows,
        long maxBytes,
        TimeValue waitTimeout,
        @Nullable ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener
    ) {
        this.streamId = streamId;
        this.resultStreamListener = resultStreamListener;
        if (offset < 0) {
            throw new IllegalArgumentException("[offset] must be greater than or equal to 0 but was [" + offset + "]");
        }
        if (maxRows < 0 && maxRows != NO_LIMIT) {
            throw new IllegalArgumentException("[max_rows] must be greater than or equal to 0 but was [" + maxRows + "]");
        }
        if (maxBytes < 0 && maxBytes != NO_LIMIT) {
            throw new IllegalArgumentException("[max_bytes] must be greater than or equal to 0 but was [" + maxBytes + "]");
        }
        if (waitTimeout != null && waitTimeout.compareTo(MAX_WAIT_TIMEOUT) > 0) {
            throw new IllegalArgumentException(
                "[wait_timeout] must be less than or equal to [" + MAX_WAIT_TIMEOUT + "] but was [" + waitTimeout + "]"
            );
        }
        this.offset = offset;
        this.maxRows = maxRows;
        this.maxBytes = maxBytes;
        this.waitTimeout = waitTimeout == null ? TimeValue.MINUS_ONE : waitTimeout;
    }

    public String streamId() {
        return streamId;
    }

    public long offset() {
        return offset;
    }

    public long maxRows() {
        return maxRows;
    }

    public long maxBytes() {
        return maxBytes;
    }

    public TimeValue waitTimeout() {
        return waitTimeout;
    }

    /** Where the stream is delivered to, set by the REST layer. {@code null} for a request that nobody streams the result of. */
    @Nullable
    public ActionListener<EsqlStreamQueryAction.ResultStream> resultStreamListener() {
        return resultStreamListener;
    }

    /**
     * A copy of this request that delivers the stream to {@code listener}. The REST layer parses the request before it has the
     * listener that writes the response, so the listener is added afterwards.
     */
    public GetStreamResultRequest withResultStreamListener(ActionListener<EsqlStreamQueryAction.ResultStream> listener) {
        return new GetStreamResultRequest(streamId, offset, maxRows, maxBytes, waitTimeout, listener);
    }

    public boolean hasRowLimit() {
        return maxRows != NO_LIMIT;
    }

    public boolean hasByteLimit() {
        return maxBytes != NO_LIMIT;
    }

    /**
     * {@code max_rows=0} or {@code max_bytes=0}: only the status is returned, no pages are read and there is no wait. {@code complete}
     * in the last line then says whether the stream is complete, since there are no rows for it to be about.
     */
    public boolean statusOnly() {
        return maxRows == 0 || maxBytes == 0;
    }

    @Override
    public ActionRequestValidationException validate() {
        if (streamId == null || streamId.isEmpty()) {
            ActionRequestValidationException e = new ActionRequestValidationException();
            e.addValidationError("id is required");
            return e;
        }
        return null;
    }

    @Override
    public Task createTask(TaskId taskId, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        return new CancellableTask(taskId.getId(), type, action, "stream get result", parentTaskId, headers);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        TransportAction.localOnly();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        GetStreamResultRequest that = (GetStreamResultRequest) o;
        return offset == that.offset
            && maxRows == that.maxRows
            && maxBytes == that.maxBytes
            && Objects.equals(streamId, that.streamId)
            && waitTimeout.equals(that.waitTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(streamId, offset, maxRows, maxBytes, waitTimeout);
    }
}
