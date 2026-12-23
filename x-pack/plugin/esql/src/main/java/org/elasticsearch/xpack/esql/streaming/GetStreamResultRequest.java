/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.esql.action.EsqlStreamListener;
import org.elasticsearch.xpack.esql.action.StreamListenerSubscriber;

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
 * As for {@code EsqlStreamQueryRequest}, the stream is not the response of the action: the REST layer sets an
 * {@link EsqlStreamListener} that receives it.
 * <p>
 * Unlike the {@code max_bytes} of {@code POST /_query/stream}, which must be greater than 0, a {@code max_bytes} of {@code 0} is valid
 * here, and so is a {@code max_rows} of {@code 0}: either one asks for the status only, see {@link #statusOnly()}. The stream POST has to
 * write at least one row to make progress, but a read has no such need.
 * <p>
 * With a {@link #keepAlive()} the request also changes when the stream expires, before it reads anything, as {@code keep_alive} does
 * for {@code GET /_query/async/{id}}. It is the one case in which a read writes to the stream.
 */
public class GetStreamResultRequest extends UntypedActionRequest {

    /** Value of {@link #maxRows()} and {@link #maxBytes()} when the limit was not provided. */
    public static final long NO_LIMIT = -1L;

    /**
     * The longest {@code wait_timeout} accepted. A wait holds a connection and a listener, so it is bounded; a client that needs more
     * simply asks again, from the offset it has reached.
     */
    public static final TimeValue MAX_WAIT_TIMEOUT = TimeValue.timeValueMinutes(5);

    public static final TimeValue DEFAULT_WAIT_TIMEOUT = TimeValue.timeValueMinutes(1);

    private final String streamId;
    private final long offset;
    private final long maxRows;
    private final long maxBytes;
    private final TimeValue waitTimeout;
    @Nullable
    private final TimeValue keepAlive;
    @Nullable
    private final StreamListenerSubscriber streamSubscriber;

    /**
     * @param streamId    the stream id
     * @param offset      first row to return, {@code >= 0}
     * @param maxRows     stop after this many rows, {@code >= 0}, or {@link #NO_LIMIT}. {@code 0} returns the status only.
     * @param maxBytes    stop after about this many bytes of rows, {@code >= 0}, or {@link #NO_LIMIT}. {@code 0} returns the status only.
     * @param waitTimeout how long to wait for rows that are not stored yet, until {@code maxRows} or {@code maxBytes} is reached.
     *                    {@code null} means {@link #DEFAULT_WAIT_TIMEOUT}. Zero means do not wait. Must be between zero and
     *                    {@link #MAX_WAIT_TIMEOUT}.
     * @param keepAlive   how long to keep the stream from now on, which replaces the expiration time stored for it and so may shorten
     *                    it. {@code null} leaves the expiration time as it is. Must be greater than zero: unlike the async GET,
     *                    which ignores a value that is not, this request rejects it. The upper limit is a cluster setting, checked
     *                    by the action.
     */
    public GetStreamResultRequest(
        String streamId,
        long offset,
        long maxRows,
        long maxBytes,
        TimeValue waitTimeout,
        @Nullable TimeValue keepAlive
    ) {
        this(streamId, offset, maxRows, maxBytes, waitTimeout, keepAlive, null);
    }

    /**
     * @param streamListener receives the stream once it starts. Not part of {@link #equals}.
     */
    private GetStreamResultRequest(
        String streamId,
        long offset,
        long maxRows,
        long maxBytes,
        TimeValue waitTimeout,
        @Nullable TimeValue keepAlive,
        @Nullable EsqlStreamListener streamListener
    ) {
        this.streamId = streamId;
        this.streamSubscriber = streamListener == null ? null : new StreamListenerSubscriber(streamListener);
        if (offset < 0) {
            throw new IllegalArgumentException("[offset] must be greater than or equal to 0 but was [" + offset + "]");
        }
        if (maxRows < 0 && maxRows != NO_LIMIT) {
            throw new IllegalArgumentException("[max_rows] must be greater than or equal to 0 but was [" + maxRows + "]");
        }
        if (maxBytes < 0 && maxBytes != NO_LIMIT) {
            throw new IllegalArgumentException("[max_bytes] must be greater than or equal to 0 but was [" + maxBytes + "]");
        }
        if (waitTimeout != null && waitTimeout.millis() < 0) {
            throw new IllegalArgumentException("[wait_timeout] must be greater than or equal to 0 but was [" + waitTimeout + "]");
        }
        if (waitTimeout != null && waitTimeout.compareTo(MAX_WAIT_TIMEOUT) > 0) {
            throw new IllegalArgumentException(
                "[wait_timeout] must be less than or equal to [" + MAX_WAIT_TIMEOUT + "] but was [" + waitTimeout + "]"
            );
        }
        if (keepAlive != null && keepAlive.millis() <= 0) {
            throw new IllegalArgumentException("[keep_alive] must be greater than 0 but was [" + keepAlive + "]");
        }
        this.keepAlive = keepAlive;
        this.offset = offset;
        this.maxRows = maxRows;
        this.maxBytes = maxBytes;
        this.waitTimeout = waitTimeout == null ? DEFAULT_WAIT_TIMEOUT : waitTimeout;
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

    /** How long to keep the stream from now on, or {@code null} to leave its expiration time as it is. */
    @Nullable
    public TimeValue keepAlive() {
        return keepAlive;
    }

    /** Receives the stream, set by the REST layer. {@code null} when nobody streams the result. */
    @Nullable
    public StreamListenerSubscriber streamSubscriber() {
        return streamSubscriber;
    }

    /**
     * A copy of this request with the listener. The REST layer parses the request before it has the listener, so it is added after.
     */
    public GetStreamResultRequest withStreamListener(EsqlStreamListener listener) {
        return new GetStreamResultRequest(streamId, offset, maxRows, maxBytes, waitTimeout, keepAlive, listener);
    }

    public boolean hasRowLimit() {
        return maxRows != NO_LIMIT;
    }

    public boolean hasByteLimit() {
        return maxBytes != NO_LIMIT;
    }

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
            && waitTimeout.equals(that.waitTimeout)
            && Objects.equals(keepAlive, that.keepAlive);
    }

    @Override
    public int hashCode() {
        return Objects.hash(streamId, offset, maxRows, maxBytes, waitTimeout, keepAlive);
    }
}
