/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.fetch.chunk;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.search.ShardResponseReservation;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

import static org.elasticsearch.action.search.SearchTransportService.FETCH_ID_ACTION_NAME;

public class TransportFetchPhaseCoordinationAction extends HandledTransportAction<
    TransportFetchPhaseCoordinationAction.Request,
    TransportFetchPhaseCoordinationAction.Response> {

    /*
     * Transport action that coordinates chunked fetch operations from the coordinator node.
     * Handles receiving chunks, accumulating them in order, and building the final result.
     * <p>
     * This action orchestrates the chunked fetch flow by:
     * <ol>
     *   <li>Registering a {@link FetchPhaseResponseStream} for accumulating chunks</li>
     *   <li>Setting coordinator information on the fetch request</li>
     *   <li>Sending the request to the data node via the standard fetch transport action</li>
     *   <li>Building the final result from accumulated chunks when the data node completes</li>
     * </ol>
     * <p>
     * +-------------------+                  +-------------+                          +-----------+
     * | FetchSearchPhase  |                  | Coordinator |                          | Data Node |
     * +-------------------+                  +-------------+                          +-----------+
     *      |                                     |                                          |
     *      |- execute(request, dataNode)-------->|                                          | --[Initialization Phase]
     *      |                                     |---[ShardFetchRequest]------------------->|
     *      |                                     |                                          | --[[Chunked Streaming Phase]
     *      |                                     |<---[HITS chunk 1]------------------------|
     *      |                                     |----[ACK (Empty)]------------------------>|
     *      |                                     |       ....                               |
     *      |                                     |<---[HITS chunk N]------------------------|
     *      |                                     |----[ACK (Empty)]------------------------>|
     *      |                                     |                                          | --[Completion Phase]
     *      |                                     |<--FetchSearchResult----------------------|
     *      |                                     |   (final response)                       |
     *      |                                     |                                          |
     *      |                                     |--[Build final result]                    |
     *      |                                     |  (from accumulated chunks)               |
     *      |<-- FetchSearchResult (complete) ----|                                          |
     */
    private static final Logger LOGGER = LogManager.getLogger(TransportFetchPhaseCoordinationAction.class);

    public static final ActionType<Response> TYPE = new ActionType<>("internal:data/read/search/fetch/coordination");

    public static final TransportVersion CHUNKED_FETCH_PHASE = TransportVersion.fromName("chunked_fetch_phase");

    public static final TransportVersion CHUNKED_FETCH_DOC_ID_ORDER = TransportVersion.fromName("chunked_fetch_doc_id_order");

    private final TransportService transportService;
    private final ActiveFetchPhaseTasks activeFetchPhaseTasks;
    private final CircuitBreakerService circuitBreakerService;

    /**
     * Required for deserializing SearchHits from chunk bytes that may contain NamedWriteable
     * fields (e.g., LookupField from lookup runtime fields). See {@link NamedWriteableAwareStreamInput}.
     */
    private final NamedWriteableRegistry namedWriteableRegistry;

    public static class Request extends ActionRequest {
        private final ShardFetchSearchRequest shardFetchRequest;
        private final DiscoveryNode dataNode;
        private final Map<String, String> headers;
        // Not serialized: this request is always sent to the local node, so writeTo is never
        // called in practice. The consumers are wired up by the caller and used in doExecute
        // to count the bytes of the actual data-node round trip.
        private final LongConsumer requestBytesConsumer;
        private final LongConsumer resultBytesConsumer;
        private final Consumer<Exception> onCoordinatorTrip;
        // The options that the fetch request is sent to the data node with. Not serialized, like the consumers.
        private final TransportRequestOptions dataNodeRequestOptions;

        public Request(
            ShardFetchSearchRequest shardFetchRequest,
            DiscoveryNode dataNode,
            Map<String, String> headers,
            LongConsumer requestBytesConsumer,
            LongConsumer resultBytesConsumer,
            Consumer<Exception> onCoordinatorTrip
        ) {
            this(
                shardFetchRequest,
                dataNode,
                headers,
                requestBytesConsumer,
                resultBytesConsumer,
                onCoordinatorTrip,
                TransportRequestOptions.EMPTY
            );
        }

        public Request(
            ShardFetchSearchRequest shardFetchRequest,
            DiscoveryNode dataNode,
            Map<String, String> headers,
            LongConsumer requestBytesConsumer,
            LongConsumer resultBytesConsumer,
            Consumer<Exception> onCoordinatorTrip,
            TransportRequestOptions dataNodeRequestOptions
        ) {
            this.shardFetchRequest = shardFetchRequest;
            this.dataNode = dataNode;
            this.headers = headers;
            this.requestBytesConsumer = requestBytesConsumer;
            this.resultBytesConsumer = resultBytesConsumer;
            this.onCoordinatorTrip = onCoordinatorTrip;
            this.dataNodeRequestOptions = dataNodeRequestOptions;
        }

        public Request(StreamInput in) throws IOException {
            super(in);
            this.shardFetchRequest = new ShardFetchSearchRequest(in);
            this.dataNode = new DiscoveryNode(in);
            this.headers = in.readMap(StreamInput::readString);
            this.requestBytesConsumer = l -> {};
            this.resultBytesConsumer = l -> {};
            this.onCoordinatorTrip = e -> {};
            this.dataNodeRequestOptions = TransportRequestOptions.EMPTY;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            shardFetchRequest.writeTo(out);
            dataNode.writeTo(out);
            out.writeMap(headers, StreamOutput::writeString);
        }

        @Override
        public ActionRequestValidationException validate() {
            return null;
        }

        public ShardFetchSearchRequest getShardFetchRequest() {
            return shardFetchRequest;
        }

        public DiscoveryNode getDataNode() {
            return dataNode;
        }

        public Map<String, String> getHeaders() {
            return headers;
        }
    }

    public static class Response extends ActionResponse {
        private final FetchSearchResult result;

        public Response(FetchSearchResult result) {
            this.result = result;
        }

        public Response(StreamInput in) throws IOException {
            this.result = new FetchSearchResult(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            result.writeTo(out);
        }

        public FetchSearchResult getResult() {
            return result;
        }
    }

    @Inject
    public TransportFetchPhaseCoordinationAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ActiveFetchPhaseTasks activeFetchPhaseTasks,
        CircuitBreakerService circuitBreakerService,
        NamedWriteableRegistry namedWriteableRegistry
    ) {
        super(TYPE.name(), transportService, actionFilters, Request::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.transportService = transportService;
        this.activeFetchPhaseTasks = activeFetchPhaseTasks;
        this.circuitBreakerService = circuitBreakerService;
        this.namedWriteableRegistry = namedWriteableRegistry;
    }

    // Creates and registers a response stream for the coordinating task
    @Override
    public void doExecute(Task task, Request request, ActionListener<Response> listener) {
        final long coordinatingTaskId = task.getId();

        // Set coordinator information on the request
        final ShardFetchSearchRequest fetchReq = request.getShardFetchRequest();
        fetchReq.setCoordinatingNode(transportService.getLocalNode());
        fetchReq.setCoordinatingTaskId(coordinatingTaskId);

        // Create and register response stream
        assert fetchReq.getShardSearchRequest() != null;
        ShardId shardId = fetchReq.getShardSearchRequest().shardId();
        int expectedTotalDocs = fetchReq.docIds().length;

        CircuitBreaker circuitBreaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        FetchPhaseResponseStream responseStream = new FetchPhaseResponseStream(shardId.getId(), expectedTotalDocs, circuitBreaker);
        responseStream.setCoordinatorTripListener(request.onCoordinatorTrip);
        Releasable registration = activeFetchPhaseTasks.registerResponseBuilder(coordinatingTaskId, shardId, responseStream);

        // Listener that answers with the data node's classic hits, or with the hits it streamed
        ActionListener<FetchSearchResult> childListener = ActionListener.runAfter(ActionListener.wrap(dataNodeResult -> {
            // A streaming fetch returns its hits as chunks and leaves hits() empty. Non-empty hits mean the data node fell back to a
            // classic fetch (for example, chunked fetch is disabled on that node or it has no connection to the coordinator), and
            // its lastChunkBytes may lack positions, so the classic result is passed on as is.
            SearchHits classicHits = dataNodeResult.hits();
            if (classicHits != null && classicHits.getHits().length > 0) {
                assert responseStream.isEmpty() : "data node returned classic hits for shard [" + shardId + "] after streaming chunks";
                dataNodeResult.clearLastChunkBytes();
                listener.<FetchSearchResult>map(Response::new).onResponse(dataNodeResult);
            } else {
                respondWithStreamedHits(dataNodeResult, responseStream, shardId, listener);
            }
        }, listener::onFailure), () -> Releasables.close(registration, responseStream::decRef));

        final ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            for (var e : request.getHeaders().entrySet()) {
                final String key = e.getKey();
                final String value = e.getValue();
                final String existing = threadContext.getHeader(key);
                if (existing == null) {
                    threadContext.putHeader(key, value);
                } else {
                    assert existing.equals(value) : "header [" + key + "] already present with different value";
                }
            }

            final TaskId parent = task.getParentTaskId();
            if (parent != null && parent.isSet()) {
                fetchReq.setParentTask(parent);
            }

            // skip tracking bytes for local requests
            boolean isRemote = request.getDataNode().equals(transportService.getLocalNode()) == false;
            if (isRemote) {
                // Wire the result consumer so intermediate chunk bytes are counted alongside
                // the final FetchSearchResult bytes tracked by countingReader below.
                responseStream.setChunkBytesConsumer(request.resultBytesConsumer);
            }
            // The data node's result carries the last chunk, or all hits if it fell back to a classic fetch
            final ShardResponseReservation reservation = new ShardResponseReservation(
                circuitBreaker,
                ShardResponseReservation.FETCH_BREAKER_LABEL,
                request.onCoordinatorTrip
            );
            transportService.sendRequest(
                request.getDataNode(),
                FETCH_ID_ACTION_NAME,
                isRemote ? SearchTransportService.countingRequest(fetchReq, request.requestBytesConsumer) : fetchReq,
                request.dataNodeRequestOptions,
                new ActionListenerResponseHandler<>(
                    childListener,
                    isRemote
                        ? SearchTransportService.countingReader(FetchSearchResult::new, request.resultBytesConsumer)
                        : FetchSearchResult::new,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                ) {
                    @Override
                    public Releasable reserveResponseBytes(int bytes) {
                        return reservation.reserve(bytes);
                    }

                    @Override
                    public void handleException(TransportException e) {
                        reservation.reportTrip(e);
                        super.handleException(e);
                    }
                }
            );
        }
    }

    /**
     * Adds the hits of the last chunk embedded in the data node's result to those already streamed, and responds with all of
     * them in their original order.
     */
    private void respondWithStreamedHits(
        FetchSearchResult dataNodeResult,
        FetchPhaseResponseStream responseStream,
        ShardId shardId,
        ActionListener<Response> listener
    ) throws IOException {
        BytesReference lastChunkBytes = dataNodeResult.getLastChunkBytes();
        int hitCount = dataNodeResult.getLastChunkHitCount();

        // Process the embedded last chunk if present
        if (lastChunkBytes != null && hitCount > 0) {
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Received final chunk [{}] for shard [{}]", hitCount, shardId);
            }

            long estimatedRetainedBytes = 0L;
            try (StreamInput in = new NamedWriteableAwareStreamInput(lastChunkBytes.streamInput(), namedWriteableRegistry)) {
                for (int i = 0; i < hitCount; i++) {
                    int position = in.readVInt();
                    SearchHit hit = SearchHit.readFrom(in);
                    estimatedRetainedBytes += hit.ramBytesUsed();
                    responseStream.addHitWithSequence(hit, position);
                }
            }
            responseStream.chargeRetainedBytes(estimatedRetainedBytes);
        }

        // Build final result from all accumulated hits
        FetchSearchResult finalResult = responseStream.buildFinalResult(
            dataNodeResult.getContextId(),
            dataNodeResult.getSearchShardTarget(),
            dataNodeResult.profileResult()
        );
        finalResult.setDirectoryMetrics(dataNodeResult.getDirectoryMetrics());
        responseStream.transferBreakerBytesTo(finalResult);

        // Release the birth ref after passing ownership to the listener via consumeResult's incRef.
        try {
            listener.<FetchSearchResult>map(Response::new).onResponse(finalResult);
        } finally {
            finalResult.decRef();
        }
    }
}
