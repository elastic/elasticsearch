/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.replication.ReplicationResponse;
import org.elasticsearch.action.support.replication.TransportWriteAction;
import org.elasticsearch.action.update.UpdateHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.translog.Translog;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * This is a utility class that holds the per request state needed to perform bulk operations on the primary.
 * More specifically, it maintains an index to the current executing bulk item, which allows execution
 * to stop and wait for external events such as mapping updates.
 */
class BulkPrimaryExecutionContext {

    enum ItemProcessingState {
        /** Item execution is ready to start, no operations have been performed yet */
        INITIAL,
        /**
         * The incoming request has been translated to a request that can be executed on the shard.
         * This is used to convert update requests to a fully specified index or delete requests.
         */
        TRANSLATED,
        /**
         * the request can not execute with the current mapping and should wait for a new mapping
         * to arrive from the master. A mapping request for the needed changes has already been
         * submitted
         */
        WAIT_FOR_MAPPING_UPDATE,
        /** The request has been executed on the primary shard (successfully or not) */
        EXECUTED,
        /**
         * No further handling of current request is needed. The result has been converted to a user response
         * and execution can continue to the next item (if available).
         */
        COMPLETED
    }

    private final BulkShardRequest request;
    private final IndexShard primary;
    private final IndexingPressure.PrimaryExpansionTracker pressureExpansionTracker;
    private final PreResolvedUpdates preResolvedUpdates;
    // Whether every node in the cluster understands the in-place doc-values update operation (see
    // DocValuesUpdateRequest#DOC_VALUES_UPDATE),
    // computed once from the minimum cluster transport version when this context is created. When false, updates take the
    // read-modify-reindex
    // path so an older node never receives an operation it cannot apply.
    private final boolean inPlaceDocValuesUpdatesSupported;
    private Translog.Location locationToSync = null;
    private int currentIndex = -1;

    private ItemProcessingState currentItemState;
    private DocWriteRequest<?> requestToExecute;
    private BulkItemResponse executionResult;
    private int updateRetryCounter;
    // the mappings that a stale mapping update was last retried for, as a key so that the mappings themselves can be released
    // while a mapping update that is still needed is pending
    private MappingLookup.CacheKey staleMappingUpdateRetryForMappings;
    // whether an operation of the request required a mapping update
    private boolean hasMappingUpdate;
    private int mappingUpdateLookAheadEnd;

    BulkPrimaryExecutionContext(BulkShardRequest request, IndexShard primary) {
        this(request, primary, IndexingPressure.PrimaryExpansionTracker.noop());
    }

    BulkPrimaryExecutionContext(
        BulkShardRequest request,
        IndexShard primary,
        IndexingPressure.PrimaryExpansionTracker pressureExpansionTracker
    ) {
        // Convenience/test entry points assume a homogeneous cluster; the production path passes the real cluster-version check below.
        this(request, primary, pressureExpansionTracker, PreResolvedUpdates.EMPTY, true);
    }

    BulkPrimaryExecutionContext(
        BulkShardRequest request,
        IndexShard primary,
        IndexingPressure.PrimaryExpansionTracker pressureExpansionTracker,
        PreResolvedUpdates preResolvedUpdates,
        boolean inPlaceDocValuesUpdatesSupported
    ) {
        this.request = request;
        this.primary = primary;
        this.pressureExpansionTracker = pressureExpansionTracker;
        this.preResolvedUpdates = preResolvedUpdates;
        this.inPlaceDocValuesUpdatesSupported = inPlaceDocValuesUpdatesSupported;
        assert preResolvedUpdates == PreResolvedUpdates.EMPTY || assertPreResolvedSlotsMatchUpdateItems(request, preResolvedUpdates);
        advance();
    }

    boolean inPlaceDocValuesUpdatesSupported() {
        return inPlaceDocValuesUpdatesSupported;
    }

    private int findNextNonAborted(int startIndex) {
        final int length = request.items().length;
        while (startIndex < length && isAborted(request.items()[startIndex].getPrimaryResponse())) {
            startIndex++;
        }
        return startIndex;
    }

    private static boolean isAborted(BulkItemResponse response) {
        return response != null && response.isFailed() && response.getFailure().isAborted();
    }

    /** move to the next item to execute */
    private void advance() {
        assert currentItemState == ItemProcessingState.COMPLETED || currentIndex == -1
            : "moving to next but current item wasn't completed (state: " + currentItemState + ")";
        currentItemState = ItemProcessingState.INITIAL;
        currentIndex = findNextNonAborted(currentIndex + 1);
        updateRetryCounter = 0;
        requestToExecute = null;
        executionResult = null;
        staleMappingUpdateRetryForMappings = null;
        assert assertInvariants(ItemProcessingState.INITIAL);
    }

    /** gets the current, untranslated item request */
    public DocWriteRequest<?> getCurrent() {
        return getCurrentItem().request();
    }

    /** Takes the current item's pre-resolved update, or null if absent or already taken (e.g. on retry) */
    @Nullable
    public UpdateHelper.PreResolvedUpdate takePreResolvedUpdate() {
        return preResolvedUpdates.take(currentIndex);
    }

    public BulkShardRequest getBulkShardRequest() {
        return request;
    }

    /** returns the result of the request that has been executed on the shard */
    public BulkItemResponse getExecutionResult() {
        assert assertInvariants(ItemProcessingState.EXECUTED);
        return executionResult;
    }

    /** returns the number of times the current update operation has been retried */
    public int getUpdateRetryCounter() {
        return updateRetryCounter;
    }

    /** returns true if the request needs to wait for a mapping update to arrive from the master */
    public boolean requiresWaitingForMappingUpdate() {
        return currentItemState == ItemProcessingState.WAIT_FOR_MAPPING_UPDATE;
    }

    /**
     * returns true if the current request is in INITIAL state
     */
    public boolean isInitial() {
        return currentItemState == ItemProcessingState.INITIAL;
    }

    /**
     * returns true if {@link #advance()} has moved the current item beyond the
     * end of the {@link BulkShardRequest#items()} array.
     */
    public boolean hasMoreOperationsToExecute() {
        return currentIndex < request.items().length;
    }

    /** returns the name of the index the current request used */
    public String getConcreteIndex() {
        return getCurrentItem().index();
    }

    /** returns a translog location that is needed to be synced in order to persist all operations executed so far */
    public Translog.Location getLocationToSync() {
        assert hasMoreOperationsToExecute() == false;
        // we always get to the end of the list by using advance, which in turn sets the state to INITIAL
        assert assertInvariants(ItemProcessingState.INITIAL);
        return locationToSync;
    }

    private BulkItemRequest getCurrentItem() {
        return request.items()[currentIndex];
    }

    /** returns the primary shard */
    public IndexShard getPrimary() {
        return primary;
    }

    /**
     * sets the request that should actually be executed on the primary. This can be different then the request
     * received from the user (specifically, an update request is translated to an indexing or delete request).
     */
    public void setRequestToExecute(DocWriteRequest<?> writeRequest) {
        assert assertInvariants(ItemProcessingState.INITIAL);
        requestToExecute = writeRequest;
        currentItemState = ItemProcessingState.TRANSLATED;
        assert assertInvariants(ItemProcessingState.TRANSLATED);
    }

    public void trackMemoryConsumptionForTranslatedUpdateRequest(DocWriteRequest<?> translatedRequest) {
        assert assertInvariants(ItemProcessingState.INITIAL);
        long expandedBytes = expansionDeltaBytes(getCurrent(), translatedRequest);
        if (expandedBytes > 0) {
            pressureExpansionTracker.addExpandedBytes(expandedBytes);
        }
    }

    /**
     * Additional bytes to reserve when the prepared write is larger than the incoming update in RAM estimates
     * ({@link org.apache.lucene.util.Accountable#ramBytesUsed()}), or zero otherwise.
     */
    static long expansionDeltaBytes(DocWriteRequest<?> update, DocWriteRequest<?> translated) {
        long prepared = translated.ramBytesUsed();
        long reserved = update.ramBytesUsed();
        return Math.max(0L, prepared - reserved);
    }

    /** returns the request that should be executed on the shard. */
    @SuppressWarnings("unchecked")
    public <T extends DocWriteRequest<T>> T getRequestToExecute() {
        assert assertInvariants(ItemProcessingState.TRANSLATED);
        return (T) requestToExecute;
    }

    /** indicates that the current operation can not be completed and needs to wait for a new mapping from the master */
    public void markAsRequiringMappingUpdate() {
        assert assertInvariants(ItemProcessingState.TRANSLATED);
        currentItemState = ItemProcessingState.WAIT_FOR_MAPPING_UPDATE;
        requestToExecute = null;
        hasMappingUpdate = true;
        assert assertInvariants(ItemProcessingState.WAIT_FOR_MAPPING_UPDATE);
    }

    /**
     * Returns true if the mapping update of the current operation should be sent together with the ones of the operations that
     * follow it, which {@link MapperService#INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING} enables.
     * <p>
     * The first mapping update of a request is sent on its own, so that only requests that need several mapping updates parse
     * documents ahead of time. An operation that a look-ahead already went through sends its own update if it still needs one.
     */
    public boolean shouldLookAheadForMappingUpdates() {
        return hasMappingUpdate && currentIndex >= mappingUpdateLookAheadEnd && primary.indexSettings().isCombineDynamicMappingUpdates();
    }

    /**
     * Offers the index requests that follow the current operation to the predicate, in the order they are executed, until it
     * rejects one or an operation is not an index request. Aborted operations are skipped.
     */
    public void lookAheadForMappingUpdates(Predicate<IndexRequest> accept) {
        assert shouldLookAheadForMappingUpdates();
        final BulkItemRequest[] items = request.items();
        int index = currentIndex + 1;
        for (; index < items.length; index++) {
            if (isAborted(items[index].getPrimaryResponse())) {
                continue;
            }
            if (items[index].request() instanceof IndexRequest indexRequest && accept.test(indexRequest)) {
                continue;
            }
            break;
        }
        mappingUpdateLookAheadEnd = index;
    }

    public void resetForUpdateRetry() {
        assert assertInvariants(ItemProcessingState.EXECUTED);
        updateRetryCounter++;
        resetForExecutionRetry();
    }

    public void resetForMappingUpdateRetry() {
        assert assertInvariants(ItemProcessingState.WAIT_FOR_MAPPING_UPDATE);
        resetForExecutionRetry();
    }

    /**
     * Don't bother the master node if the mapping update is a noop.
     * This may happen if there was a concurrent mapping update that added the same field.
     *
     * @param mappings the current mappings of the index. This is used to guard against infinite loops.
     * @throws IllegalStateException if retried multiple times with the same mappings, to guard against infinite loops.
     */
    public void resetForNoopMappingUpdateRetry(MappingLookup mappings) {
        assert assertInvariants(ItemProcessingState.TRANSLATED);
        final MappingLookup.CacheKey mappingsKey = mappings.cacheKey();
        if (staleMappingUpdateRetryForMappings == mappingsKey) {
            // This should never happen: if we end up here, there is probably a bug.
            // It seems that we are in a livelock/infinite loop: we have already retried, and are about to retry again.
            // As no state has changed in the meantime (the mappings are still the same),
            // we cannot expect another retry to yield a different result.
            // A possible cause is that we added more dynamic mappers in DocumentParserContext.getDynamicMapper than the field limit allows.
            // The additional fields are then ignored by the mapping merge, and the process repeats.
            // This is only found while dynamic updates are validated in full, which is the case while the master is rejecting updates.
            // Otherwise, such an update is sent to the master, which acknowledges it without publishing a new mapping version.
            // The item then waits for a mapping version change that never comes, and fails with a timeout instead.
            String message = "On retry, this indexing request resulted in another noop mapping update. "
                + "Failing the indexing operation to prevent an infinite retry loop.";
            assert false : message;
            throw new IllegalStateException(message);
        }
        resetForExecutionRetry();
        staleMappingUpdateRetryForMappings = mappingsKey;
    }

    /** resets the current item state, prepare for a new execution */
    private void resetForExecutionRetry() {
        currentItemState = ItemProcessingState.INITIAL;
        if (requestToExecute != null) {
            pressureExpansionTracker.removeExpandedBytes(expansionDeltaBytes(getCurrent(), requestToExecute));
        }
        requestToExecute = null;
        executionResult = null;
        staleMappingUpdateRetryForMappings = null;
        assert assertInvariants(ItemProcessingState.INITIAL);
    }

    /** completes the operation without doing anything on the primary */
    public void markOperationAsNoOp(DocWriteResponse response) {
        assert assertInvariants(ItemProcessingState.INITIAL);
        executionResult = BulkItemResponse.success(getCurrentItem().id(), getCurrentItem().request().opType(), response);
        currentItemState = ItemProcessingState.EXECUTED;
        assert assertInvariants(ItemProcessingState.EXECUTED);
    }

    /** indicates that the operation needs to be failed as the required mapping didn't arrive in time */
    public void failOnMappingUpdate(Exception cause) {
        assert assertInvariants(ItemProcessingState.WAIT_FOR_MAPPING_UPDATE);
        currentItemState = ItemProcessingState.EXECUTED;
        final DocWriteRequest<?> docWriteRequest = getCurrentItem().request();
        executionResult = BulkItemResponse.failure(
            getCurrentItem().id(),
            docWriteRequest.opType(),
            // Make sure to use getCurrentItem().index() here, if you use docWriteRequest.index() it will use the
            // concrete index instead of an alias if used!
            new BulkItemResponse.Failure(getCurrentItem().index(), docWriteRequest.id(), cause)
        );
        markAsCompleted(executionResult);
    }

    /**
     * The current operation has been executed on the primary as part of a batch. Behaves like
     * {@link #markOperationAsExecuted(Engine.Result)} except that the translog location is folded with
     * {@link TransportWriteAction#locationToSync(Translog.Location, Translog.Location, boolean)} since
     * all operations in a batch share one translog location.
     */
    public void markBatchOperationAsExecuted(Engine.Result result) {
        markOperationAsExecuted(result, true);
    }

    /** the current operation has been executed on the primary with the specified result */
    public void markOperationAsExecuted(Engine.Result result) {
        markOperationAsExecuted(result, false);
    }

    private void markOperationAsExecuted(Engine.Result result, boolean isBatch) {
        assert assertInvariants(ItemProcessingState.TRANSLATED);
        final BulkItemRequest current = getCurrentItem();
        DocWriteRequest<?> docWriteRequest = getRequestToExecute();
        switch (result.getResultType()) {
            case SUCCESS -> {
                final DocWriteResponse response;
                if (result.getOperationType() == Engine.Operation.TYPE.INDEX) {
                    Engine.IndexResult indexResult = (Engine.IndexResult) result;
                    List<String> executedPipelines;
                    if (docWriteRequest instanceof IndexRequest indexRequest) {
                        executedPipelines = indexRequest.getExecutedPipelines();
                    } else {
                        executedPipelines = null;
                    }
                    response = new IndexResponse(
                        primary.shardId(),
                        indexResult.getId(),
                        result.getSeqNo(),
                        result.getTerm(),
                        indexResult.getVersion(),
                        indexResult.isCreated(),
                        executedPipelines
                    );
                } else if (result.getOperationType() == Engine.Operation.TYPE.DELETE) {
                    Engine.DeleteResult deleteResult = (Engine.DeleteResult) result;
                    response = new DeleteResponse(
                        primary.shardId(),
                        requestToExecute.id(),
                        deleteResult.getSeqNo(),
                        result.getTerm(),
                        deleteResult.getVersion(),
                        deleteResult.isFound()
                    );

                } else if (result.getOperationType() == Engine.Operation.TYPE.DOC_VALUES_UPDATE) {
                    Engine.DocValuesUpdateResult dvResult = (Engine.DocValuesUpdateResult) result;
                    // Reported as updated (not created); onComplete builds the UpdateResponse. The response carries the operation's
                    // seq_no and primary term, used for replication.
                    response = new IndexResponse(
                        primary.shardId(),
                        dvResult.getId(),
                        result.getSeqNo(),
                        result.getTerm(),
                        dvResult.getVersion(),
                        false,
                        null
                    );
                } else {
                    throw new AssertionError("unknown result type :" + result.getResultType());
                }
                executionResult = BulkItemResponse.success(current.id(), current.request().opType(), response);
                // set a blank ShardInfo so we can safely send it to the replicas. We won't use it in the real response though.
                executionResult.getResponse().setShardInfo(ReplicationResponse.ShardInfo.EMPTY);
                locationToSync = TransportWriteAction.locationToSync(locationToSync, result.getTranslogLocation(), isBatch);
            }
            case FAILURE -> {
                /*
                 * Make sure to use request.index() here, if you
                 * use docWriteRequest.index() it will use the
                 * concrete index instead of an alias if used!
                 */
                String index = request.index();
                executionResult = BulkItemResponse.failure(
                    current.id(),
                    docWriteRequest.opType(),
                    new BulkItemResponse.Failure(index, result.getId(), result.getFailure(), result.getSeqNo(), result.getTerm())
                );
                // A FAILURE result can still carry a translog location when InternalEngine converts it into a no-op.
                if (result.getTranslogLocation() != null) {
                    locationToSync = TransportWriteAction.locationToSync(locationToSync, result.getTranslogLocation(), isBatch);
                }
            }
            default -> throw new AssertionError("unknown result type for " + getCurrentItem() + ": " + result.getResultType());
        }
        currentItemState = ItemProcessingState.EXECUTED;
    }

    /** finishes the execution of the current request, with the response that should be returned to the user */
    public void markAsCompleted(BulkItemResponse translatedResponse) {
        assert assertInvariants(ItemProcessingState.EXECUTED);
        assert executionResult != null && translatedResponse.getItemId() == executionResult.getItemId();
        assert translatedResponse.getItemId() == getCurrentItem().id();

        // If the primary is not searchable we know that we are in serverless and that we do not need to hold the request into memory
        // anymore.
        if (primary.routingEntry().isSearchable() == false) {
            if (requestToExecute != null) {
                // In the failure path (i.e. after a memory pressure rejection) getCurrent() == requestToExecute
                // and thus the expansionDeltaBytes == 0 and this will be a no-op
                pressureExpansionTracker.removeExpandedBytes(expansionDeltaBytes(getCurrent(), requestToExecute));
            }
            requestToExecute = null;
        }

        if (translatedResponse.isFailed() == false && requestToExecute != null && requestToExecute != getCurrent()) {
            request.items()[currentIndex] = new BulkItemRequest(request.items()[currentIndex].id(), requestToExecute);
        }
        getCurrentItem().setPrimaryResponse(translatedResponse);
        currentItemState = ItemProcessingState.COMPLETED;
        advance();
    }

    /** builds the bulk shard response to return to the user */
    public BulkShardResponse buildShardResponse() {
        assert hasMoreOperationsToExecute() == false;
        final BulkItemRequest[] requests = request.items();
        final BulkItemResponse[] responses = new BulkItemResponse[requests.length];
        for (int i = 0; i < responses.length; i++) {
            responses[i] = requests[i].getPrimaryResponse();
        }
        return new BulkShardResponse(request.shardId(), responses);
    }

    private boolean assertInvariants(ItemProcessingState... expectedCurrentState) {
        assert Arrays.asList(expectedCurrentState).contains(currentItemState)
            : "expected current state [" + currentItemState + "] to be one of " + Arrays.toString(expectedCurrentState);
        assert currentIndex >= 0 : currentIndex;
        assert updateRetryCounter >= 0 : updateRetryCounter;
        switch (currentItemState) {
            case INITIAL:
                assert requestToExecute == null : requestToExecute;
                assert executionResult == null : executionResult;
                break;
            case TRANSLATED:
                assert requestToExecute != null;
                assert executionResult == null : executionResult;
                break;
            case WAIT_FOR_MAPPING_UPDATE:
                assert requestToExecute == null;
                assert executionResult == null : executionResult;
                break;
            case EXECUTED:
                // requestToExecute can be null if the update ended up as NOOP
                assert executionResult != null;
                break;
            case COMPLETED:
                // requestToExecute can be null if the primary is not searchable (serverless)
                assert executionResult != null;
                assert getCurrentItem().getPrimaryResponse() != null;
                break;
        }
        return true;
    }

    private static boolean assertPreResolvedSlotsMatchUpdateItems(BulkShardRequest request, PreResolvedUpdates preResolvedUpdates) {
        assert preResolvedUpdates.size() == request.items().length
            : "expected [" + request.items().length + "] pre-resolved update slots but found [" + preResolvedUpdates.size() + "]";
        for (int i = 0; i < request.items().length; i++) {
            UpdateHelper.PreResolvedUpdate preResolved = preResolvedUpdates.get(i);
            if (preResolved != null) {
                DocWriteRequest<?> item = request.items()[i].request();
                assert item != null && item.opType() == DocWriteRequest.OpType.UPDATE
                    : "pre-resolved slot [" + i + "] does not correspond to an update request but to [" + item + "]";
                assert preResolved.id().equals(item.id()) && Objects.equals(preResolved.routing(), item.routing())
                    : "pre-resolved slot [" + i + "] resolved [" + preResolved.id() + "] but the item targets [" + item.id() + "]";
            }
        }
        return true;
    }
}
