/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.seqno.LocalCheckpointTracker;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * {@link AsyncOperator} performs an external computation specified in
 * {@link #performAsync(Page, ActionListener)}. This operator acts as a client
 * to reduce communication overhead and fetches a {@code Fetched} at a time.
 * It's the responsibility of subclasses to transform that {@code Fetched} into
 * output.
 * <p>
 *     This operator will also take care of merging response headers from the thread context into the main thread,
 *     which <b>must</b> be the one that closes this.
 * </p>
 *
 * @see #performAsync(Page, ActionListener)
 */
public abstract class AsyncOperator<Fetched> implements Operator {

    private static final TransportVersion ESQL_PROFILE_ASYNC_NANOS = TransportVersion.fromName("esql_profile_async_nanos");

    /**
     * Guarded by {@code this}.
     */
    private SubscribableListener<Void> blockedFuture;

    private final Map<Long, Fetched> buffers = ConcurrentCollections.newConcurrentMap();
    private final FailureCollector failureCollector = new FailureCollector();
    private final DriverContext driverContext;

    private final int maxOutstandingRequests;
    private final ResponseHeadersCollector responseHeadersCollector;
    private final LongAdder processNanos = new LongAdder();

    private boolean finished = false;
    private volatile boolean closed = false;

    /*
     * The checkpoint tracker is used to maintain the order of emitted pages after passing through this async operator.
     * - Generates a new sequence number for each incoming page
     * - Uses the processed checkpoint for pages that have completed this computation
     * - Uses the persisted checkpoint for pages that have already been emitted to the next operator
     */
    private final LocalCheckpointTracker checkpoint = new LocalCheckpointTracker(
        SequenceNumbers.NO_OPS_PERFORMED,
        SequenceNumbers.NO_OPS_PERFORMED
    );

    /**
     * Create an operator that performs an external computation
     *
     * @param maxOutstandingRequests the maximum number of outstanding requests
     */
    public AsyncOperator(DriverContext driverContext, ThreadContext threadContext, int maxOutstandingRequests) {
        this.driverContext = driverContext;
        this.maxOutstandingRequests = maxOutstandingRequests;
        this.responseHeadersCollector = new ResponseHeadersCollector(threadContext);
    }

    /**
     * The {@link DriverContext} of the driver running this operator. Subclasses that fetch results from another
     * (possibly remote) driver use this to replay that driver's warnings into this driver's per-driver sink.
     */
    protected final DriverContext driverContext() {
        return driverContext;
    }

    @Override
    public boolean needsInput() {
        final long outstandingPages = checkpoint.getMaxSeqNo() - checkpoint.getPersistedCheckpoint();
        return outstandingPages < maxOutstandingRequests;
    }

    @Override
    public void addInput(Page input) {
        startAsync(() -> releasePageOnAnyThread(input), listener -> performAsync(input, listener));
    }

    /**
     * Starts one async action whose result is emitted in order with the results of {@link #performAsync}. This lets a
     * subclass start an action that isn't tied to a single input page, for example one that covers every page it has
     * buffered, while keeping this operator's ordering, blocking, failure and response-header handling.
     *
     * @param releaseOnFailure released if the action fails, or right away if an earlier action already failed
     * @param action           starts the action and completes the given listener with its result
     */
    protected final void startAsync(Releasable releaseOnFailure, Consumer<ActionListener<Fetched>> action) {
        if (failureCollector.hasFailure()) {
            releaseOnFailure.close();
            return;
        }
        final long seqNo = checkpoint.generateSeqNo();
        driverContext.addAsyncAction();
        boolean success = false;
        try {
            final ActionListener<Fetched> listener = ActionListener.wrap(output -> buffers.put(seqNo, output), e -> {
                releaseOnFailure.close();
                failureCollector.unwrapAndCollect(e);
            });
            final long startNanos = System.nanoTime();
            action.accept(ActionListener.runAfter(listener, () -> {
                responseHeadersCollector.collect();
                processNanos.add(System.nanoTime() - startNanos);
                onSeqNoCompleted(seqNo);
                driverContext.removeAsyncAction();
            }));
            success = true;
        } finally {
            if (success == false) {
                driverContext.removeAsyncAction();
            }
        }
    }

    protected static void releasePageOnAnyThread(Page page) {
        page.allowPassingToDifferentDriver();
        page.releaseBlocks();
    }

    protected abstract void releaseFetchedOnAnyThread(Fetched result);

    /**
     * Performs an external computation and notify the listener when the result is ready.
     *
     * @param inputPage the input page
     * @param listener  the listener
     */
    protected abstract void performAsync(Page inputPage, ActionListener<Fetched> listener);

    protected abstract void doClose();

    private void onSeqNoCompleted(long seqNo) {
        checkpoint.markSeqNoAsProcessed(seqNo);
        // a failure wakes the driver even while earlier results are still in flight, so it fails at once
        if (checkpoint.getPersistedCheckpoint() < checkpoint.getProcessedCheckpoint() || failureCollector.hasFailure()) {
            notifyIfBlocked();
        }
        if (closed || failureCollector.hasFailure()) {
            discardResults();
        }
    }

    private void notifyIfBlocked() {
        final SubscribableListener<Void> future;
        // Under the lock, like isBlocked: either it sees the result, or this sees its future. Read outside the lock, the
        // future could still be null while isBlocked, which missed the result, was about to create it.
        synchronized (this) {
            future = blockedFuture;
            this.blockedFuture = null;
        }
        if (future != null) {
            future.onResponse(null);
        }
    }

    private void checkFailure() {
        Exception e = failureCollector.getFailure();
        if (e != null) {
            discardResults();
            throw ExceptionsHelper.convertToRuntime(e);
        }
    }

    private void discardResults() {
        long nextCheckpoint;
        while ((nextCheckpoint = checkpoint.getPersistedCheckpoint() + 1) <= checkpoint.getProcessedCheckpoint()) {
            Fetched result = buffers.remove(nextCheckpoint);
            checkpoint.markSeqNoAsPersisted(nextCheckpoint);
            if (result != null) {
                releaseFetchedOnAnyThread(result);
            }
        }
    }

    @Override
    public final void close() {
        // not finish(): a subclass reacts there to the end of its input, which a closing operator never saw
        finished = true;
        closed = true;
        discardResults();
        responseHeadersCollector.finish();
        doClose();
    }

    @Override
    public void finish() {
        finished = true;
    }

    @Override
    public boolean isFinished() {
        if (finished && checkpoint.getPersistedCheckpoint() == checkpoint.getMaxSeqNo()) {
            checkFailure();
            return true;
        } else {
            return false;
        }
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        synchronized (this) {
            return checkpoint.getPersistedCheckpoint() < checkpoint.getProcessedCheckpoint();
        }
    }

    /**
     * Get a {@link Fetched} from the buffer.
     * @return a result if one is ready or {@code null} if none are available.
     */
    public final Fetched fetchFromBuffer() {
        checkFailure();
        long persistedCheckpoint = checkpoint.getPersistedCheckpoint();
        if (persistedCheckpoint < checkpoint.getProcessedCheckpoint()) {
            persistedCheckpoint++;
            Fetched result = buffers.remove(persistedCheckpoint);
            checkpoint.markSeqNoAsPersisted(persistedCheckpoint);
            return result;
        } else {
            return null;
        }
    }

    /**
     * Blocks while requests are in flight and no result is ready, also once the input finished. Otherwise the driver of an
     * operator whose input finished would call {@link #getOutput} in a loop until the last result arrives.
     */
    @Override
    public IsBlockedResult isBlocked() {
        // TODO: Add an exchange service between async operation instead?
        if (canMakeProgress()) {
            return Operator.NOT_BLOCKED;
        }
        synchronized (this) {
            if (canMakeProgress()) {
                return Operator.NOT_BLOCKED;
            }
            if (blockedFuture == null) {
                blockedFuture = new SubscribableListener<>();
            }
            return new IsBlockedResult(blockedFuture, getClass().getSimpleName());
        }
    }

    /**
     * Whether the driver has something to do with this operator: no request is in flight, a result is ready, or a
     * request failed.
     */
    private boolean canMakeProgress() {
        long persistedCheckpoint = checkpoint.getPersistedCheckpoint();
        return persistedCheckpoint == checkpoint.getMaxSeqNo()
            || persistedCheckpoint < checkpoint.getProcessedCheckpoint()
            || failureCollector.hasFailure();
    }

    @Override
    public final Operator.Status status() {
        return status(checkpoint.getMaxSeqNo() + 1, checkpoint.getProcessedCheckpoint() + 1, processNanos.sum());
    }

    protected Operator.Status status(long receivedPages, long completedPages, long processNanos) {
        return new Status(receivedPages, completedPages, processNanos);
    }

    public static class Status implements Operator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "async_operator",
            Status::new
        );
        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(Status.class, (builder, status, params) -> {
            builder.startObject();
            status.innerToXContent(builder);
            return builder.endObject();
        })
            .required("process_nanos", ProfileSchema.integer())
            .optional("process_time", ProfileSchema.string())
            .required("pages_received", ProfileSchema.integer())
            .required("pages_completed", ProfileSchema.integer())
            .build();

        final long receivedPages;
        final long completedPages;
        final long processNanos;

        protected Status(long receivedPages, long completedPages, long processNanos) {
            this.receivedPages = receivedPages;
            this.completedPages = completedPages;
            this.processNanos = processNanos;
        }

        protected Status(StreamInput in) throws IOException {
            this.receivedPages = in.readVLong();
            this.completedPages = in.readVLong();
            this.processNanos = in.getTransportVersion().supports(ESQL_PROFILE_ASYNC_NANOS)
                ? in.readVLong()
                : TimeValue.timeValueMillis(in.readVLong()).nanos();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(receivedPages);
            out.writeVLong(completedPages);
            out.writeVLong(
                out.getTransportVersion().supports(ESQL_PROFILE_ASYNC_NANOS)
                    ? processNanos
                    : TimeValue.timeValueNanos(processNanos).millis()
            );
        }

        public long receivedPages() {
            return receivedPages;
        }

        public long completedPages() {
            return completedPages;
        }

        public long processNanos() {
            return processNanos;
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        protected final XContentBuilder innerToXContent(XContentBuilder builder) throws IOException {
            builder.field("process_nanos", processNanos);
            if (builder.humanReadable()) {
                builder.field("process_time", TimeValue.timeValueNanos(processNanos));
            }
            builder.field("pages_received", receivedPages);
            builder.field("pages_completed", completedPages);
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Status status = (Status) o;
            return receivedPages == status.receivedPages && completedPages == status.completedPages && processNanos == status.processNanos;
        }

        @Override
        public int hashCode() {
            return Objects.hash(receivedPages, completedPages, processNanos);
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
