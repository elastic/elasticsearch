/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.http.HttpChannel;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.ToXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.elasticsearch.common.settings.Setting.boolSetting;

public class IncrementalBulkService {

    private static final Logger logger = LogManager.getLogger(IncrementalBulkService.class);
    public static final String CHUNK_WAIT_TIME_HISTOGRAM_NAME = "es.rest.incremental_bulk.wait_for_next_chunk.duration.histogram";
    public static final String BULK_SESSION_TASK_TYPE = "bulk";
    public static final String BULK_SESSION_ACTION = "internal:bulk";

    public static final Setting<Boolean> INCREMENTAL_BULK = boolSetting(
        "rest.incremental_bulk",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Overall wall-clock timeout for a single incremental bulk request, measured from the moment the
     * request session is created. A non-positive value (the default) disables the timeout. When it
     * elapses the request's {@link Handler#bulkSessionTask} is cancelled, which causes the next chunk
     * to fail with a {@link org.elasticsearch.tasks.TaskCancelledException}.
     */
    public static final Setting<TimeValue> REQUEST_TIMEOUT = Setting.timeSetting(
        "rest.incremental_bulk.request_timeout",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The most that the responses to the incremental bulk requests of one connection may retain on the heap while the client has not
     * read them yet. A response is held for as long as the client takes to read it, which for a client that does not is forever, and
     * nothing else bounds it. A connection that exceeds this limit is closed, which drops the responses accumulated so far. A negative
     * value means no limit.
     */
    public static final Setting<ByteSizeValue> MAX_RETAINED_RESPONSE_SIZE = Setting.byteSizeSetting(
        "rest.incremental_bulk.max_retained_response_size",
        ByteSizeValue.of(64, ByteSizeUnit.MB),
        ByteSizeValue.MINUS_ONE,
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private final Client client;
    private final AtomicBoolean enabledForTests = new AtomicBoolean(true);
    private final IndexingPressure indexingPressure;
    private final TaskManager taskManager;
    private final ThreadPool threadPool;
    @Nullable
    private volatile TimeValue requestTimeout;
    private volatile long maxRetainedResponseBytes = MAX_RETAINED_RESPONSE_SIZE.getDefault(Settings.EMPTY).getBytes();
    // What the responses of each connection retain, for the connections that retain something: an entry is removed when its count
    // returns to zero. HttpChannel does not override equals and hashCode, so this is keyed by identity.
    private final Map<HttpChannel, RetainedByChannel> retainedByChannel = new ConcurrentHashMap<>();

    /* Capture in milliseconds because the APM histogram only has a range of 100,000 */
    private final LongHistogram chunkWaitTimeMillisHistogram;

    /**
     * Test-only constructor for callers that have no {@link ClusterSettings} to wire. Requests created by
     * this instance never time out; production code must use the {@link ClusterSettings}-aware constructor
     * so that {@link #REQUEST_TIMEOUT} is honoured.
     */
    public IncrementalBulkService(
        Client client,
        IndexingPressure indexingPressure,
        MeterRegistry meterRegistry,
        TaskManager taskManager,
        ThreadPool threadPool
    ) {
        this(client, indexingPressure, meterRegistry, taskManager, threadPool, null);
    }

    /**
     * @param clusterSettings used to watch {@link #REQUEST_TIMEOUT}; when {@code null} no overall request
     *                        timeout is enforced (see the test-only constructor above).
     */
    public IncrementalBulkService(
        Client client,
        IndexingPressure indexingPressure,
        MeterRegistry meterRegistry,
        TaskManager taskManager,
        ThreadPool threadPool,
        @Nullable ClusterSettings clusterSettings
    ) {
        this.client = client;
        this.indexingPressure = indexingPressure;
        this.taskManager = taskManager;
        this.threadPool = threadPool;
        this.chunkWaitTimeMillisHistogram = meterRegistry.registerLongHistogram(
            CHUNK_WAIT_TIME_HISTOGRAM_NAME,
            "Total time in millis spent waiting for next chunk of a bulk request",
            "ms"
        );
        if (clusterSettings != null) {
            clusterSettings.initializeAndWatch(REQUEST_TIMEOUT, value -> this.requestTimeout = value);
            clusterSettings.initializeAndWatch(MAX_RETAINED_RESPONSE_SIZE, value -> this.maxRetainedResponseBytes = value.getBytes());
        }
    }

    /**
     * @param channel the connection that the request is received on, which is closed if what the responses to its requests retain grows
     *                too much, see {@link #MAX_RETAINED_RESPONSE_SIZE}
     */
    public Handler newBulkRequest(
        @Nullable ActiveShardCount waitForActiveShards,
        @Nullable TimeValue timeout,
        @Nullable WriteRequest.RefreshPolicy refreshPolicy,
        Set<String> paramsUsed,
        HttpChannel channel
    ) {
        ensureEnabled();
        Handler handler = new Handler(
            client,
            indexingPressure,
            waitForActiveShards,
            timeout,
            refreshPolicy,
            chunkWaitTimeMillisHistogram,
            paramsUsed,
            newRetainedResponse(channel),
            taskManager,
            threadPool
        );
        // Scheduled after construction (rather than in the Handler constructor) so the timeout callback
        // never captures a partially-initialized Handler.
        handler.scheduleTimeout(requestTimeout);
        return handler;
    }

    /**
     * What the responses of one connection retain. Mutated only while computing its entry in {@link #retainedByChannel}.
     */
    private static final class RetainedByChannel {
        long bytes;
        boolean closeRequested;
    }

    /**
     * What the response to one bulk sub-request retains on the heap, until it has been released (which is up to the time the client
     * takes to read it).
     */
    static final class RetainedBytesPerResponse implements Releasable {

        private static final long CLOSED = -1;

        private final HttpChannel channel;
        private final Map<HttpChannel, RetainedByChannel> bytesRetainedByChannelMap;
        private final LongSupplier maxRetainedResponseBytes;
        // what this response has accounted for on the channel, or CLOSED once it has been released
        private final AtomicLong bytesRetainedPerResponse = new AtomicLong();

        /**
         * @param channel                          the connection that the response is sent to
         * @param bytesRetainedByChannelMap        what the responses of each connection retain, shared by all of them
         * @param maxRetainedResponseBytesSupplier the limit on what the responses of a connection retain, which is read on every use as
         *                                         it can change
         */
        RetainedBytesPerResponse(
            HttpChannel channel,
            Map<HttpChannel, RetainedByChannel> bytesRetainedByChannelMap,
            LongSupplier maxRetainedResponseBytesSupplier
        ) {
            this.channel = channel;
            this.bytesRetainedByChannelMap = bytesRetainedByChannelMap;
            this.maxRetainedResponseBytes = maxRetainedResponseBytesSupplier;
        }

        /**
         * Accounts for more bytes retained, and closes the connection if what its responses retain has become too much.
         * <p>
         * Calling this is delicate because of that close. Closing the connection ends the request, which releases its response, and
         * that in turn closes this reservation ({@link #close()}). That can happen on the calling thread, before this method returns.
         * Two things follow for the caller:
         * <ul>
         *     <li>It must hold a reference that keeps the response from being released for the duration of the call. Otherwise the
         *     reservation could be closed, and its bytes given back, before the caller has finished keeping the response that these
         *     bytes belong to, which then stays on the heap without being accounted for.
         *     {@link BulkResponseBuilder#add} does this by acquiring a reference of its own before serializing.</li>
         *     <li>It must not hold a lock that the release takes, because the release would then run in the middle of what that lock
         *     protects. {@link BulkResponseBuilder#closeInternal} clears the responses and closes this reservation while holding the
         *     monitor of the builder, so that is the lock {@link BulkResponseBuilder#add} must not be holding around this call.</li>
         * </ul>
         * Once this returns, the caller must not assume that the response is still retained: it may have been released by then.
         */
        public void addAndMaybeCloseChannel(long newBytesRetained) {
            assert newBytesRetained >= 0 : newBytesRetained;
            if (newBytesRetained == 0) {
                return;
            }
            // This is not expected to run concurrently with, or after, #close, since the response is not released while it is being added
            // to, but if it does then nothing is leaked. The channel is updated before the bytes are claimed below: a close that comes
            // after the claim releases these bytes too, and one that comes before it is noticed by the claim, which takes them back off
            // the channel. Claiming first would let a close in between release less than what is then added to the channel.
            final AtomicBoolean closeChannel = new AtomicBoolean();
            final AtomicLong total = new AtomicLong();
            bytesRetainedByChannelMap.compute(channel, (ignored, retained) -> {
                if (retained == null) {
                    retained = new RetainedByChannel();
                }
                retained.bytes += newBytesRetained;
                total.set(retained.bytes);
                final long limit = maxRetainedResponseBytes.getAsLong();
                if (limit >= 0 && retained.bytes > limit && retained.closeRequested == false) {
                    retained.closeRequested = true;
                    closeChannel.set(true);
                }
                return retained;
            });
            // a released response is left as it is, so that adding to it again, or releasing it again, does not change anything
            if (bytesRetainedPerResponse.getAndUpdate(current -> current == CLOSED ? CLOSED : current + newBytesRetained) == CLOSED) {
                release(newBytesRetained);
            }
            // Also when the response had been released, since the connection has been marked as asked to close above, and it was over
            // the limit at that point. Otherwise it would never be closed.
            if (closeChannel.get() && channel.isOpen()) {
                logger.warn(
                    "closing http channel [{}] because the responses that it has not read yet retain [{}] bytes, which is over the limit "
                        + "of [{}] bytes set by [{}]",
                    channel,
                    total.get(),
                    maxRetainedResponseBytes.getAsLong(),
                    MAX_RETAINED_RESPONSE_SIZE.getKey()
                );
                channel.close();
            }
        }

        /**
         * Stops accounting for the bytes of this response, which is no longer retained.
         */
        @Override
        public void close() {
            final long released = bytesRetainedPerResponse.getAndSet(CLOSED);
            if (released > 0) {
                release(released);
            }
        }

        /**
         * What all the responses of this connection retain, including the ones of other requests, for tests.
         */
        long retainedBytes() {
            final RetainedByChannel retained = bytesRetainedByChannelMap.get(channel);
            return retained == null ? 0 : retained.bytes;
        }

        private void release(long released) {
            bytesRetainedByChannelMap.compute(channel, (ignored, retained) -> {
                assert retained != null && retained.bytes >= released : "released more than was retained";
                retained.bytes -= released;
                return retained.bytes == 0 ? null : retained;
            });
        }
    }

    // package private for tests
    RetainedBytesPerResponse newRetainedResponse(HttpChannel channel) {
        return new RetainedBytesPerResponse(channel, retainedByChannel, () -> maxRetainedResponseBytes);
    }

    /**
     * The number of connections that retain something, for tests.
     */
    int channelsWithRetainedResponses() {
        return retainedByChannel.size();
    }

    private void ensureEnabled() {
        if (enabledForTests.get() == false) {
            throw new AssertionError("Unexpected incremental bulk request");
        }
    }

    // This method only exists to tests that the feature flag works. Remove once we no longer need the flag.
    public void setForTests(boolean value) {
        enabledForTests.set(value);
    }

    public static class Enabled implements Supplier<Boolean> {

        private final AtomicBoolean incrementalBulksEnabled = new AtomicBoolean(true);

        public Enabled() {}

        public Enabled(ClusterSettings clusterSettings) {
            incrementalBulksEnabled.set(clusterSettings.get(INCREMENTAL_BULK));
            clusterSettings.addSettingsUpdateConsumer(INCREMENTAL_BULK, incrementalBulksEnabled::set);
        }

        @Override
        public Boolean get() {
            return incrementalBulksEnabled.get();
        }
    }

    /**
     * Collects the responses to the sub-requests of one incremental bulk request. These are retained until the response to the whole
     * request has been written to the client, which takes as long as the client takes to read it, so the causes of their failed items,
     * which are most of what they take on the heap, are held serialized, see {@link SerializedException}, and accounted for in what the
     * connection retains, see {@link RetainedBytesPerResponse}. The connection is closed if that grows too much.
     * <p>
     * The accounting is released when the last reference to this is released, and there are up to two:
     * <ul>
     *     <li>the handler's, which it holds from its creation until it is closed, which the REST layer does when it starts sending the
     *     response, or when the client goes away</li>
     *     <li>the completion's, which {@link Handler#lastItems} acquires, and which is either released when the request fails as a whole,
     *     or handed over to the response that {@link #build()} returns, which holds it until its own last reference is released, that
     *     is, once the REST layer has written it out</li>
     * </ul>
     * <p>
     * This does not synchronize access to the responses, which relies on those accesses never overlapping: {@link #add} and
     * {@link #build()} are called one after the other by the handler, which runs one sub-request at a time, and {@link #closeInternal}
     * only runs once every reference has been released, including the one that {@link #add} and the caller of {@link #build()} hold
     * while they access the responses. The release of a reference makes what was done before it visible to whoever releases the last
     * one.
     */
    private static final class BulkResponseBuilder extends AbstractRefCounted {

        private final List<BulkResponse> accumulatedResponses = new ArrayList<>(2);
        private final RetainedBytesPerResponse retainedBytesPerResponse;

        BulkResponseBuilder(RetainedBytesPerResponse retainedBytesPerResponse) {
            this.retainedBytesPerResponse = retainedBytesPerResponse;
        }

        /**
         * Adds the response to the next sub-request. The caller must not retain the given response, since its failures are only
         * replaced by serialized ones in the response that is retained here. A response that is added after the last reference to this
         * has been released is dropped.
         */
        void add(BulkResponse response) {
            if (tryIncRef() == false) {
                return;
            }
            try {
                // Accounting for the response may close the connection, which may release this builder, possibly on the same thread. The
                // reference acquired above keeps this from being closed until the response has been added.
                final BulkResponse compactResponse = response.hasFailures() ? withSerializedCauses(response) : response;
                accumulatedResponses.add(compactResponse);
            } finally {
                decRef();
            }
        }

        /**
         * Returns a copy of the response in which the failed items hold their causes serialized. Many items often fail for one reason,
         * such as a shard that is unavailable, and then share one cause, which is serialized once and stays shared.
         */
        private BulkResponse withSerializedCauses(BulkResponse response) {
            final BulkItemResponse[] items = response.getItems();
            // the offsets of each distinct cause in the serialized causes
            final Map<Exception, int[]> offsets = new IdentityHashMap<>();
            // uses plain heap-based buffers (which don't have to be closed) per request, instead of pooled ones, because the pooled ones
            // reserve in 16KiB increments which is too much
            final BytesStreamOutput out = new BytesStreamOutput();
            final BytesReference serializedCauses;
            try {
                for (BulkItemResponse item : items) {
                    if (item.isFailed() && offsets.containsKey(item.getFailure().getCause()) == false) {
                        final int start = Math.toIntExact(out.position());
                        ElasticsearchException.writeExceptionWithoutStackTrace(item.getFailure().getCause(), out);
                        offsets.put(item.getFailure().getCause(), new int[] { start, Math.toIntExact(out.position()) - start });
                    }
                }
                serializedCauses = out.bytes();
            } catch (Exception e) {
                // Not expected, an exception that cannot be serialized is written as a wrapper. The response is still valid as it is, so
                // prefer keeping it unaccounted for over failing a sub-request that has already been executed.
                assert false : e;
                logger.warn("failed to serialize the causes of bulk item failures, retaining them as they are", e);
                return response;
            }
            // one stand-in per distinct cause, so that the items that share a cause still do
            final Map<Exception, SerializedException> standIns = new IdentityHashMap<>(offsets.size());
            final BulkItemResponse[] compactItems = new BulkItemResponse[items.length];
            for (int i = 0; i < items.length; i++) {
                final BulkItemResponse item = items[i];
                if (item.isFailed()) {
                    final BulkItemResponse.Failure failure = item.getFailure();
                    final SerializedException standIn = standIns.computeIfAbsent(failure.getCause(), cause -> {
                        final int[] causeBounds = offsets.get(cause);
                        return new SerializedException(serializedCauses.slice(causeBounds[0], causeBounds[1]));
                    });
                    // a copy of the failure with the stand-in as its cause, and the status given explicitly since it cannot be derived
                    // from the stand-in
                    final BulkItemResponse.Failure compactFailure = new BulkItemResponse.Failure(
                        failure.getIndex(),
                        failure.getId(),
                        standIn,
                        failure.getStatus(),
                        failure.getSeqNo(),
                        failure.getTerm(),
                        failure.isAborted(),
                        failure.getFailureStoreStatus()
                    );
                    compactFailure.setFailureStoreCause(failure.getFailureStoreCause());
                    compactItems[i] = BulkItemResponse.failure(item.getItemId(), item.getOpType(), compactFailure);
                } else {
                    compactItems[i] = item;
                }
            }
            // what the buffer has allocated, which the slices keep on the heap, and which is more than what has been written to it
            retainedBytesPerResponse.addAndMaybeCloseChannel(serializedCauses.ramBytesUsed());
            return new BulkResponse(compactItems, response.getTookInMillis(), response.getIngestTookInMillis());
        }

        /**
         * Builds the combined response, which takes over the caller's reference to this and releases it together with its own last
         * reference: the caller must release the returned response with {@link BulkResponse#decRef()} once it has been passed on.
         */
        BulkResponse build() {
            assert hasReferences() : "already released";
            final BulkResponse response = new RefCountedBulkResponse(BulkResponse.combine(accumulatedResponses), this::decRef);
            accumulatedResponses.clear();
            return response;
        }

        /**
         * Stops accounting for the responses that have been added. A response that has been built keeps its items.
         */
        @Override
        protected void closeInternal() {
            accumulatedResponses.clear();
            retainedBytesPerResponse.close();
        }
    }

    /**
     * A {@link BulkResponse} that runs an action once its last reference has been released
     * (because a plain {@link BulkResponse} is always referenced).
     * <p>
     * Its items must not be read once it has been released: they are no longer accounted for by then, so whoever still reads them is
     * holding on to memory that the connection no longer accounts for.
     */
    private static final class RefCountedBulkResponse extends BulkResponse {

        private final RefCounted refCounted;

        RefCountedBulkResponse(BulkResponse response, Releasable onLastReferenceReleased) {
            super(response.getItems(), response.getTookInMillis(), response.getIngestTookInMillis(), response.getIncrementalState());
            this.refCounted = AbstractRefCounted.of(onLastReferenceReleased::close);
        }

        @Override
        public boolean hasFailures() {
            assert hasReferences() : "already released";
            return super.hasFailures();
        }

        @Override
        public String buildFailureMessage() {
            assert hasReferences() : "already released";
            return super.buildFailureMessage();
        }

        @Override
        public BulkItemResponse[] getItems() {
            assert hasReferences() : "already released";
            return super.getItems();
        }

        @Override
        public Iterator<BulkItemResponse> iterator() {
            assert hasReferences() : "already released";
            return super.iterator();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            assert hasReferences() : "already released";
            super.writeTo(out);
        }

        @Override
        public Iterator<? extends ToXContent> toXContentChunked(ToXContent.Params params) {
            assert hasReferences() : "already released";
            return super.toXContentChunked(params);
        }

        @Override
        public void incRef() {
            refCounted.incRef();
        }

        @Override
        public boolean tryIncRef() {
            return refCounted.tryIncRef();
        }

        @Override
        public boolean decRef() {
            return refCounted.decRef();
        }

        @Override
        public boolean hasReferences() {
            return refCounted.hasReferences();
        }
    }

    public static class Handler implements Releasable {

        public static final BulkRequest.IncrementalState EMPTY_STATE = new BulkRequest.IncrementalState(Collections.emptyMap(), true);

        private final Client client;
        private final ActiveShardCount waitForActiveShards;
        private final TimeValue timeout;
        private final Set<String> paramsUsed;
        private final WriteRequest.RefreshPolicy refreshPolicy;

        private final ArrayList<Releasable> releasables = new ArrayList<>(4);
        // The responses to the sub-requests so far, with the causes of their failed items serialized and accounted for in what the
        // connection retains. This handler holds a reference until it is closed, and so does the completion of the request once the last
        // items have been received, since that outlives this handler, which is closed as soon as the request body has been fully read.
        private final BulkResponseBuilder bulkResponseBuilder;
        private final IndexingPressure.Incremental incrementalOperation;
        private final Releasable requestContextReservation;
        // Ideally this should be in RestBulkAction, but it's harder to inject the metric registry there
        private final LongHistogram chunkWaitTimeMillisHistogram;
        private boolean closed = false;
        private boolean globalFailure = false;
        private boolean incrementalRequestSubmitted = false;
        private boolean bulkInProgress = false;
        private Exception bulkActionLevelFailure = null;
        private BulkRequest bulkRequest = null;
        private final TaskManager taskManager;
        private final ThreadPool threadPool;
        private final CancellableTask bulkSessionTask;
        // Cancels the request after REQUEST_TIMEOUT elapses; null when no timeout is configured.
        private volatile Scheduler.Cancellable pendingTimeout;

        protected Handler(
            Client client,
            IndexingPressure indexingPressure,
            @Nullable ActiveShardCount waitForActiveShards,
            @Nullable TimeValue timeout,
            @Nullable WriteRequest.RefreshPolicy refreshPolicy,
            LongHistogram chunkWaitTimeMillisHistogram,
            Set<String> paramsUsed,
            RetainedBytesPerResponse retainedResponse,
            TaskManager taskManager,
            ThreadPool threadPool
        ) {
            this.client = client;
            this.threadPool = threadPool;
            this.taskManager = taskManager;
            this.waitForActiveShards = waitForActiveShards;
            this.timeout = timeout;
            this.refreshPolicy = refreshPolicy;
            this.paramsUsed = paramsUsed;
            this.chunkWaitTimeMillisHistogram = chunkWaitTimeMillisHistogram;
            this.bulkResponseBuilder = new BulkResponseBuilder(retainedResponse);
            // The REST request's context (headers and transient security metadata) is retained until this handler closes, which
            // outlives the coordinating operations that are split off per sub-request. Reserve it once for the handler's lifetime.
            this.requestContextReservation = indexingPressure.markCoordinatingOperationStarted(
                0,
                threadPool.getThreadContext().estimatedRequestContextBytes(),
                false
            );
            try {
                this.incrementalOperation = indexingPressure.startIncrementalCoordinating(0, 0, false);
            } catch (Exception e) {
                requestContextReservation.close();
                throw e;
            }

            try (var ignored = threadPool.getThreadContext().newTraceContext()) {
                bulkSessionTask = (CancellableTask) taskManager.register(
                    BULK_SESSION_TASK_TYPE,
                    BULK_SESSION_ACTION,
                    new TaskAwareRequest() {
                        @Override
                        public void setParentTask(TaskId taskId) {}

                        @Override
                        public void setRequestId(long requestId) {}

                        @Override
                        public TaskId getParentTask() {
                            return TaskId.EMPTY_TASK_ID;
                        }

                        @Override
                        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                            return new CancellableTask(id, type, action, getDescription(), parentTaskId, headers);
                        }
                    }
                );
                createNewBulkRequest(EMPTY_STATE);
            } catch (Exception e) {
                // The caller never receives this Handler, so nothing would be left to release the reservations.
                Releasables.close(incrementalOperation, requestContextReservation);
                throw e;
            }
        }

        /**
         * Schedules cancellation of this request once {@code requestTimeout} elapses. A no-op when the
         * timeout is null or non-positive. Called once, immediately after construction.
         */
        private void scheduleTimeout(@Nullable TimeValue requestTimeout) {
            // Guard on millis(), not nanos(): ThreadPool#schedule floors the delay to whole milliseconds, so a
            // sub-millisecond timeout would otherwise arm a zero-delay task that cancels the request immediately.
            if (requestTimeout != null && requestTimeout.millis() > 0) {
                try {
                    pendingTimeout = threadPool.schedule(
                        () -> cancel("request timed out after [" + requestTimeout + "]", () -> {}),
                        requestTimeout,
                        threadPool.generic()
                    );
                } catch (EsRejectedExecutionException e) {
                    // Failing to arm cancellation tracking is not a reason to reject the bulk request: the timeout is best effort.
                    assert e.isExecutorShutdown() : e;
                }
            }
        }

        /** Cancels the pending timeout, if any. Idempotent; safe to call once the request has finished. */
        private void cancelTimeout() {
            Scheduler.Cancellable pending = pendingTimeout;
            if (pending != null) {
                pending.cancel();
            }
        }

        /**
         * Stashes the thread context before propagating the cancellation. {@code internal:admin/tasks/ban}
         * (and its matching unban) can never be granted to a user and must run as the system user.
         * {@link ThreadPool#schedule} preserves the REST caller's context into the timeout lambda, so
         * without the stash the security interceptor would deny the ban request. Mirrors
         * {@link org.elasticsearch.tasks.TaskCancellationService} sending {@code cancel_child}.
         */
        public void cancel(String reason, Runnable listener) {
            try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
                threadPool.getThreadContext().markAsSystemContext();
                taskManager.cancelTaskAndDescendants(bulkSessionTask, reason, false, ActionListener.running(listener));
            }
        }

        public IndexingPressure.Incremental getIncrementalOperation() {
            return incrementalOperation;
        }

        public void updateWaitForChunkMetrics(long chunkWaitTimeInMillis) {
            chunkWaitTimeMillisHistogram.record(chunkWaitTimeInMillis);
        }

        public void addItems(List<DocWriteRequest<?>> items, Releasable releasable, Runnable nextItems) {
            assert closed == false;
            assert bulkInProgress == false;

            if (bulkActionLevelFailure != null) {
                shortCircuitDueToTopLevelFailure(items, releasable);
                nextItems.run();
            } else {
                assert bulkRequest != null;
                if (internalAddItems(items, releasable)) {
                    Optional<Releasable> maybeSplit = incrementalOperation.maybeSplit();
                    if (maybeSplit.isPresent()) {
                        Releasable coordinating = maybeSplit.get();
                        final boolean isFirstRequest = incrementalRequestSubmitted == false;
                        incrementalRequestSubmitted = true;
                        final ArrayList<Releasable> toRelease = new ArrayList<>(releasables);
                        releasables.clear();
                        bulkInProgress = true;
                        // the individual item requests list is mutated by the transport action, and requests marked as failed are set to
                        // null; we need to copy it in case the request as a whole is failed, so that we can mark all items as failures
                        final List<DocWriteRequest<?>> submittedItems = new ArrayList<>(bulkRequest.requests());
                        client.bulk(bulkRequest, ActionListener.runAfter(new ActionListener<>() {
                            @Override
                            public void onResponse(BulkResponse bulkResponse) {
                                handleBulkSuccess(bulkResponse);
                                createNewBulkRequest(
                                    new BulkRequest.IncrementalState(bulkResponse.getIncrementalState().shardLevelFailures(), true)
                                );
                            }

                            @Override
                            public void onFailure(Exception e) {
                                handleBulkFailure(isFirstRequest, e, submittedItems);
                            }
                        }, () -> {
                            bulkInProgress = false;
                            toRelease.forEach(Releasable::close);
                            coordinating.close();
                            nextItems.run();
                        }));
                    } else {
                        nextItems.run();
                    }
                } else {
                    nextItems.run();
                }
            }
        }

        public void lastItems(List<DocWriteRequest<?>> items, Releasable releasable, ActionListener<BulkResponse> listener) {
            assert bulkInProgress == false;
            // Released when the listener is completed: by errorResponse on a global failure, and otherwise by the combined response,
            // which takes it over and holds it until its own last reference is released. A listener that holds on to the response for
            // longer than its call, such as one that writes it to a REST channel, must therefore acquire its own reference.
            bulkResponseBuilder.incRef();
            ActionListener<BulkResponse> finalListener = ActionListener.runBefore(listener, () -> {
                cancelTimeout();
                taskManager.unregister(bulkSessionTask);
            });
            if (bulkActionLevelFailure != null) {
                shortCircuitDueToTopLevelFailure(items, releasable);
                errorResponse(finalListener);
            } else {
                assert bulkRequest != null;
                if (internalAddItems(items, releasable)) {
                    Releasable coordinating = incrementalOperation.split();
                    final ArrayList<Releasable> toRelease = new ArrayList<>(releasables);
                    releasables.clear();
                    // We do not need to set this back to false as this will be the last request.
                    bulkInProgress = true;
                    // the individual item requests list is mutated by the transport action, and requests marked as failed are set to
                    // null; we need to copy it in case the request as a whole is failed, so that we can mark all items as failures
                    final List<DocWriteRequest<?>> submittedItems = new ArrayList<>(bulkRequest.requests());
                    client.bulk(bulkRequest, ActionListener.runBefore(new ActionListener<>() {

                        private final boolean isFirstRequest = incrementalRequestSubmitted == false;

                        @Override
                        public void onResponse(BulkResponse bulkResponse) {
                            handleBulkSuccess(bulkResponse);
                            ActionListener.respondAndRelease(finalListener, bulkResponseBuilder.build());
                        }

                        @Override
                        public void onFailure(Exception e) {
                            handleBulkFailure(isFirstRequest, e, submittedItems);
                            errorResponse(finalListener);
                        }
                    }, () -> {
                        toRelease.forEach(Releasable::close);
                        coordinating.close();
                    }));
                } else {
                    errorResponse(finalListener);
                }
            }
        }

        @Override
        public void close() {
            if (closed == false) {
                closed = true;
                cancelTimeout();
                incrementalOperation.close();
                requestContextReservation.close();
                releasables.forEach(Releasable::close);
                releasables.clear();
                bulkResponseBuilder.decRef();
                if (taskManager.getCancellableTask(bulkSessionTask.getId()) != null) {
                    cancel("handler closed", () -> taskManager.unregister(bulkSessionTask));
                }
            }
        }

        private void shortCircuitDueToTopLevelFailure(List<DocWriteRequest<?>> items, Releasable releasable) {
            assert releasables.isEmpty();
            assert incrementalOperation.currentOperationsSize() == 0;
            assert bulkRequest == null;
            if (globalFailure == false) {
                addItemLevelFailures(items);
            }
            Releasables.close(releasable);
        }

        private void errorResponse(ActionListener<BulkResponse> listener) {
            if (globalFailure) {
                bulkResponseBuilder.decRef();
                listener.onFailure(bulkActionLevelFailure);
            } else {
                ActionListener.respondAndRelease(listener, bulkResponseBuilder.build());
            }
        }

        private void handleBulkSuccess(BulkResponse bulkResponse) {
            bulkResponseBuilder.add(bulkResponse);
            bulkRequest = null;
        }

        private void handleBulkFailure(boolean isFirstRequest, Exception e, List<DocWriteRequest<?>> items) {
            assert bulkActionLevelFailure == null;
            globalFailure = isFirstRequest;
            bulkActionLevelFailure = e instanceof TaskCancelledException tce
                ? new ElasticsearchStatusException(tce.getMessage(), RestStatus.TOO_MANY_REQUESTS, tce)
                : e;
            if (globalFailure == false) {
                // a global failure fails the request as a whole, without a response to put item level failures in
                addItemLevelFailures(items);
            }
            bulkRequest = null;
        }

        private void addItemLevelFailures(List<DocWriteRequest<?>> items) {
            BulkItemResponse[] bulkItemResponses = new BulkItemResponse[items.size()];
            int idx = 0;
            for (DocWriteRequest<?> item : items) {
                BulkItemResponse.Failure failure = new BulkItemResponse.Failure(item.index(), item.id(), bulkActionLevelFailure);
                bulkItemResponses[idx++] = BulkItemResponse.failure(idx, item.opType(), failure);
            }

            bulkResponseBuilder.add(new BulkResponse(bulkItemResponses, 0, 0));
        }

        private boolean internalAddItems(List<DocWriteRequest<?>> items, Releasable releasable) {
            bulkRequest.add(items);
            releasables.add(releasable);
            if (bulkSessionTask.isCancelled()) {
                failAndRelease(bulkSessionTask.getTaskCancelledException());
                return false;
            } else {
                try {
                    long ramBytesUsed = 0;
                    for (final var item : items) {
                        ramBytesUsed += item.ramBytesUsed();
                    }
                    incrementalOperation.increment(items.size(), ramBytesUsed);
                    return true;
                } catch (EsRejectedExecutionException e) {
                    failAndRelease(e);
                    return false;
                }
            }
        }

        private void failAndRelease(Exception e) {
            handleBulkFailure(incrementalRequestSubmitted == false, e, bulkRequest.requests());
            incrementalOperation.split().close();
            releasables.forEach(Releasable::close);
            releasables.clear();
        }

        private void createNewBulkRequest(BulkRequest.IncrementalState incrementalState) {
            assert bulkRequest == null;
            assert bulkSessionTask != null;
            assert taskManager != null;
            bulkRequest = new BulkRequest();
            bulkRequest.setParentTask(new TaskId(taskManager.getNodeId(), bulkSessionTask.getId()));
            bulkRequest.incrementalState(incrementalState);

            if (waitForActiveShards != null) {
                bulkRequest.waitForActiveShards(waitForActiveShards);
            }
            if (timeout != null) {
                bulkRequest.timeout(timeout);
            }
            if (refreshPolicy != null) {
                bulkRequest.setRefreshPolicy(refreshPolicy);
            }
            bulkRequest.requestParamsUsed(paramsUsed);
        }

        // Visible for testing
        protected Task getBulkSessionTask() {
            return bulkSessionTask;
        }
    }
}
