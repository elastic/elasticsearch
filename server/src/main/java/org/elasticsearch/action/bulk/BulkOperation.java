/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.RoutingMissingException;
import org.elasticsearch.action.admin.indices.rollover.LazyRolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamFailureStoreSettings;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndexClosedException;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import static org.elasticsearch.action.bulk.TransportBulkAction.LAZY_ROLLOVER_ORIGIN;
import static org.elasticsearch.cluster.metadata.IndexNameExpressionResolver.EXCLUDED_DATA_STREAMS_KEY;

/**
 * retries on retryable cluster blocks, resolves item requests,
 * constructs shard bulk requests and delegates execution to shard bulk action
 */
final class BulkOperation extends ActionRunnable<BulkResponse> {

    private static final Logger logger = LogManager.getLogger(BulkOperation.class);

    private final Task task;
    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private BulkRequest bulkRequest; // set to null once all requests are completed
    private final ActionListener<BulkResponse> listener;
    private final AtomicArray<BulkItemResponse> responses;
    private final ConcurrentLinkedQueue<BulkItemRequest> failureStoreRedirects = new ConcurrentLinkedQueue<>();
    private final long startTimeNanos;
    private final ClusterStateObserver observer;
    private final Executor executor;
    private final LongSupplier relativeTimeProvider;
    private final FailureStoreDocumentConverter failureStoreDocumentConverter;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final ProjectResolver projectResolver;
    private final NodeClient client;
    private final OriginSettingClient rolloverClient;
    private final Set<String> failureStoresToBeRolledOver = ConcurrentCollections.newConcurrentSet();
    private final Set<Integer> failedRolloverRequests = ConcurrentCollections.newConcurrentSet();
    private final Map<ShardId, Exception> shortCircuitShardFailures = ConcurrentCollections.newConcurrentMap();
    private final FailureStoreMetrics failureStoreMetrics;
    private final TimeSeriesRoutingMetrics timeSeriesRoutingMetrics;
    private final DataStreamFailureStoreSettings dataStreamFailureStoreSettings;
    private final boolean clusterHasFailureStoreFeature;
    @Nullable
    private final BatchRouterSet router;
    private final IndexingPressure indexingPressure;

    BulkOperation(
        Task task,
        ThreadPool threadPool,
        Executor executor,
        ClusterService clusterService,
        BulkRequest bulkRequest,
        NodeClient client,
        AtomicArray<BulkItemResponse> responses,
        IndexNameExpressionResolver indexNameExpressionResolver,
        ProjectResolver projectResolver,
        LongSupplier relativeTimeProvider,
        long startTimeNanos,
        ActionListener<BulkResponse> listener,
        FailureStoreMetrics failureStoreMetrics,
        TimeSeriesRoutingMetrics timeSeriesRoutingMetrics,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        boolean clusterHasFailureStoreFeature,
        BatchIndexingEnabled batchIndexingEnabled,
        Recycler<BytesRef> recycler,
        IndexingPressure indexingPressure
    ) {
        this(
            task,
            threadPool,
            executor,
            clusterService,
            bulkRequest,
            client,
            responses,
            indexNameExpressionResolver,
            projectResolver,
            relativeTimeProvider,
            startTimeNanos,
            listener,
            new ClusterStateObserver(clusterService, bulkRequest.timeout(), logger, threadPool.getThreadContext()),
            new FailureStoreDocumentConverter(),
            failureStoreMetrics,
            timeSeriesRoutingMetrics,
            dataStreamFailureStoreSettings,
            clusterHasFailureStoreFeature,
            batchIndexingEnabled,
            recycler,
            indexingPressure
        );
    }

    BulkOperation(
        Task task,
        ThreadPool threadPool,
        Executor executor,
        ClusterService clusterService,
        BulkRequest bulkRequest,
        NodeClient client,
        AtomicArray<BulkItemResponse> responses,
        IndexNameExpressionResolver indexNameExpressionResolver,
        ProjectResolver projectResolver,
        LongSupplier relativeTimeProvider,
        long startTimeNanos,
        ActionListener<BulkResponse> listener,
        ClusterStateObserver observer,
        FailureStoreDocumentConverter failureStoreDocumentConverter,
        FailureStoreMetrics failureStoreMetrics,
        TimeSeriesRoutingMetrics timeSeriesRoutingMetrics,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        boolean clusterHasFailureStoreFeature,
        BatchIndexingEnabled batchIndexingEnabled,
        Recycler<BytesRef> recycler,
        IndexingPressure indexingPressure
    ) {
        super(listener);
        this.task = task;
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.responses = responses;
        this.bulkRequest = bulkRequest;
        this.listener = listener;
        this.startTimeNanos = startTimeNanos;
        this.executor = executor;
        this.relativeTimeProvider = relativeTimeProvider;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.projectResolver = projectResolver;
        this.client = client;
        this.observer = observer;
        this.failureStoreDocumentConverter = failureStoreDocumentConverter;
        this.rolloverClient = new OriginSettingClient(client, LAZY_ROLLOVER_ORIGIN);
        this.shortCircuitShardFailures.putAll(bulkRequest.incrementalState().shardLevelFailures());
        this.failureStoreMetrics = failureStoreMetrics;
        this.timeSeriesRoutingMetrics = timeSeriesRoutingMetrics;
        this.dataStreamFailureStoreSettings = dataStreamFailureStoreSettings;
        this.clusterHasFailureStoreFeature = clusterHasFailureStoreFeature;
        this.indexingPressure = indexingPressure;
        this.router = BatchRouterSet.create(
            bulkRequest,
            batchIndexingSupported(bulkRequest, batchIndexingEnabled, clusterService),
            BulkBatchEncoders.supportsFloatArrayColumns(clusterService.state()),
            recycler
        );
    }

    /**
     * Whether {@link BatchRouterSet#create} may use batch indexing for this bulk.
     *
     * <p>Batch indexing has an on/off cluster setting, {@code indices.batch_indexing}, that an operator can change at any time, for
     * example to stop using batches while troubleshooting. A bulk can reach this point holding batches that were built while the
     * setting was on, by a producer such as the OTLP endpoint or an ES|QL writer that checked the setting before it built them.
     * If the setting is turned off in between, failing the bulk would turn a change meant to get people out of trouble into
     * rejected writes. So for such a bulk the setting is not consulted again: the batches already exist, and the shards index
     * the rows of a batch one document at a time when the setting is off on their node, reading them in place.
     *
     * <p>What can still prevent a bulk with batches from being routed is a cluster in which a node is too old to receive a batch
     * (see {@link ShardBatchIndexer#clusterSupportsBatches}), as the batch cannot be sent to it.
     *
     * <p>The {@code batch_indexing} feature flag is not consulted for such a bulk either. A batch is held in memory by the node
     * that built it and is never sent to another coordinating node, and the producers that build them check the flag first, so a
     * node with the flag off is never handed one.
     *
     * <p>A bulk without batches is different: the setting decides whether its items are converted into batches here, so it is
     * checked, along with the node versions.
     */
    private static boolean batchIndexingSupported(
        BulkRequest bulkRequest,
        BatchIndexingEnabled batchIndexingEnabled,
        ClusterService clusterService
    ) {
        if (bulkRequest.hasPreBuiltBatches()) {
            return ShardBatchIndexer.clusterSupportsBatches(clusterService);
        }
        return ShardBatchIndexer.isBatchIndexingSupported(batchIndexingEnabled, clusterService);
    }

    @Override
    protected void doRun() {
        assert bulkRequest != null;
        final ClusterState clusterState = observer.setAndGetObservedState();
        if (handleBlockExceptions(clusterState, BulkOperation.this, this::onFailure)) {
            return;
        }
        Map<ShardId, List<BulkItemRequest>> requestsByShard = groupBulkRequestsByShards(clusterState);
        Map<ShardId, SourceBatch> shardBatches = takeShardBatches();
        executeBulkRequestsByShard(requestsByShard, shardBatches, clusterState, this::redirectFailuresOrCompleteBulkOperation);
    }

    /** Releases the router, then fails the bulk. */
    @Override
    public void onFailure(Exception e) {
        try {
            Releasables.close(router);
        } finally {
            super.onFailure(e);
        }
    }

    /** Takes the per-shard batches out of the router and releases it. The caller owns the returned batches. */
    private Map<ShardId, SourceBatch> takeShardBatches() {
        if (router == null) {
            return Map.of();
        }
        // Build per-shard source batches. For the inline-encoder path, batches are finalized here
        // (rows were accumulated during routing). For provided-batch mode the source is scattered here.
        try (router) {
            return router.shardBatches();
        }
    }

    private void doRedirectFailures() {
        assert failureStoreRedirects.isEmpty() != true : "Attempting to redirect failures, but none were present in the queue";
        final ClusterState clusterState = observer.setAndGetObservedState();
        // If the cluster is blocked at this point, discard the failure store redirects and complete the response with the original failures
        if (handleBlockExceptions(
            clusterState,
            ActionRunnable.wrap(listener, (l) -> this.doRedirectFailures()),
            this::discardRedirectsAndFinish
        )) {
            return;
        }
        Runnable executeRedirectRequests = () -> {
            // Get new cluster state that includes any potential failure store rollovers.
            var rolledOverState = observer.setAndGetObservedState();
            Map<ShardId, List<BulkItemRequest>> requestsByShard = drainAndGroupRedirectsByShards(rolledOverState);
            executeBulkRequestsByShard(requestsByShard, Map.of(), rolledOverState, this::completeBulkOperation);
        };
        rollOverFailureStores(executeRedirectRequests);
    }

    /**
     * Send rollover requests for all failure stores that need it. After all requests have completed, we execute the given runnable.
     * Any failures while rolling over will be added to the {@link BulkItemResponse} entries of the index requests that were redirected to
     * the failure store that failed to roll over.
     */
    private void rollOverFailureStores(Runnable runnable) {
        // Skip allocation of some objects if we don't need to roll over anything.
        if (failureStoresToBeRolledOver.isEmpty()) {
            runnable.run();
            return;
        }
        try (RefCountingRunnable refs = new RefCountingRunnable(runnable)) {
            for (String dataStream : failureStoresToBeRolledOver) {
                RolloverRequest rolloverRequest = new RolloverRequest(
                    IndexNameExpressionResolver.combineSelector(dataStream, IndexComponentSelector.FAILURES),
                    null
                );
                // We are executing a lazy rollover because it is an action specialised for this situation, when we want an
                // unconditional and performant rollover.
                rolloverClient.execute(LazyRolloverAction.INSTANCE, rolloverRequest, ActionListener.releaseAfter(new ActionListener<>() {

                    @Override
                    public void onResponse(RolloverResponse result) {
                        logger.debug(
                            "Data stream failure store {} has {} over, the latest index is {}",
                            dataStream,
                            result.isRolledOver() ? "been successfully rolled" : "skipped rolling",
                            result.getNewIndex()
                        );
                    }

                    @Override
                    public void onFailure(Exception e) {
                        for (BulkItemRequest failureStoreRedirect : failureStoreRedirects) {
                            // Both these values are the name of the _data stream_ that the failure store belongs to.
                            if (failureStoreRedirect.index().equals(dataStream) == false) {
                                continue;
                            }
                            addFailure(
                                failureStoreRedirect.request(),
                                failureStoreRedirect.id(),
                                failureStoreRedirect.index(),
                                e,
                                IndexDocFailureStoreStatus.FAILED
                            );
                            failedRolloverRequests.add(failureStoreRedirect.id());
                        }
                    }

                }, refs.acquire()));
            }
        }
    }

    private long buildTookInMillis(long startTimeNanos) {
        return TimeUnit.NANOSECONDS.toMillis(relativeTimeProvider.getAsLong() - startTimeNanos);
    }

    private Map<ShardId, List<BulkItemRequest>> groupBulkRequestsByShards(ClusterState clusterState) {
        return groupRequestsByShards(
            clusterState,
            Iterators.enumerate(bulkRequest.requests.iterator(), BulkItemRequest::new),
            BulkOperation::validateWriteIndex,
            router
        );
    }

    private Map<ShardId, List<BulkItemRequest>> drainAndGroupRedirectsByShards(ClusterState clusterState) {
        return groupRequestsByShards(
            clusterState,
            Iterators.fromSupplier(failureStoreRedirects::poll),
            (ia, ignore) -> validateRedirectIndex(ia),
            null   // failure-store redirects always carry inline source
        );
    }

    private Map<ShardId, List<BulkItemRequest>> groupRequestsByShards(
        ClusterState clusterState,
        Iterator<BulkItemRequest> it,
        BiConsumer<IndexAbstraction, DocWriteRequest<?>> indexOperationValidator,
        @Nullable BatchRouterSet batchRouter
    ) {
        ProjectMetadata project = projectResolver.getProjectMetadata(clusterState);
        final ConcreteIndices concreteIndices = new ConcreteIndices(project, indexNameExpressionResolver);
        // Both modes fill the same map: x-content fills it incrementally in route(); provided-batch
        // fills it in buildGrouping() after the deferred columnar routing pass completes.
        Map<ShardId, List<BulkItemRequest>> requestsByShard = new HashMap<>();

        // For provided-batch TSDB data streams: resolve @timestamp from the ESCF columns and cache it
        // on each IndexRequest before the per-item loop, so DataStream#getWriteIndex can select the
        // correct backing index.
        if (batchRouter != null) {
            batchRouter.preResolveTimestamps(project, bulkRequest.requests());
        }

        while (it.hasNext()) {
            BulkItemRequest bulkItemRequest = it.next();
            DocWriteRequest<?> docWriteRequest = bulkItemRequest.request();

            // the request can only be null because we set it to null in the previous step, so it gets ignored
            if (docWriteRequest == null) {
                continue;
            }
            if (addFailureIfRequiresAliasAndAliasIsMissing(docWriteRequest, bulkItemRequest.id(), project)) {
                continue;
            }
            if (addFailureIfRequiresDataStreamAndNoParentDataStream(docWriteRequest, bulkItemRequest.id(), project)) {
                continue;
            }
            if (failedRolloverRequests.contains(bulkItemRequest.id())) {
                continue;
            }
            IndexAbstraction ia = null;
            try {
                ia = concreteIndices.resolveIfAbsent(docWriteRequest);
                indexOperationValidator.accept(ia, docWriteRequest);
                TransportBulkAction.requireSliceRoutingWhenEnabled(docWriteRequest, ia, project::index);

                TransportBulkAction.prohibitCustomRoutingOnDataStream(docWriteRequest, ia);
                TransportBulkAction.prohibitAppendWritesInBackingIndices(docWriteRequest, ia, project::index, clusterService.getSettings());
                docWriteRequest.routing(project.resolveWriteIndexRouting(docWriteRequest.routing(), docWriteRequest.index()));

                final Index concreteIndex = docWriteRequest.getConcreteWriteIndex(ia, project);
                if (addFailureIfIndexIsClosed(docWriteRequest, concreteIndex, bulkItemRequest.id(), project)) {
                    continue;
                }
                IndexRouting indexRouting = concreteIndices.routing(concreteIndex);
                if (batchRouter != null) {
                    batchRouter.route(bulkItemRequest, docWriteRequest, ia, concreteIndex, indexRouting, project, requestsByShard);
                } else {
                    docWriteRequest.preRoutingProcess(indexRouting);
                    int shardId = docWriteRequest.route(indexRouting);
                    docWriteRequest.postRoutingProcess(indexRouting);
                    requestsByShard.computeIfAbsent(new ShardId(concreteIndex, shardId), shard -> new ArrayList<>()).add(bulkItemRequest);
                }
            } catch (DataStream.TimestampError timestampError) {
                // DataStream#getWriteIndex also serves simulate bulk. Record the metric here to count only actual writes
                // and classify the timestamp using the coordinating node's clock.
                DataStream.TimestampOutOfBounds outOfBounds = timestampError.outOfBounds();
                if (outOfBounds != null) {
                    timeSeriesRoutingMetrics.recordTimestampOutOfBounds(outOfBounds, threadPool.absoluteTimeInMillis());
                }
                String name = ia != null ? ia.getName() : docWriteRequest.index();
                BulkItemResponse.Failure failure = new BulkItemResponse.Failure(name, docWriteRequest.id(), timestampError);
                IndexDocFailureStoreStatus failureStoreStatus = processFailure(bulkItemRequest, project, failure);
                if (IndexDocFailureStoreStatus.USED.equals(failureStoreStatus) == false) {
                    failure.setFailureStoreStatus(failureStoreStatus);
                    addFailure(BulkItemResponse.failure(bulkItemRequest.id(), docWriteRequest.opType(), failure));
                    // make sure the request is never processed again
                    bulkRequest.requests.set(bulkItemRequest.id(), null);
                }
            } catch (ElasticsearchParseException | IllegalArgumentException | RoutingMissingException | ResourceNotFoundException e) {
                String name = ia != null ? ia.getName() : docWriteRequest.index();
                var failureStoreStatus = isFailureStoreRequest(docWriteRequest)
                    ? IndexDocFailureStoreStatus.FAILED
                    : IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN;
                addFailureAndDiscardRequest(docWriteRequest, bulkItemRequest.id(), name, e, failureStoreStatus);
            } catch (ElasticsearchException e) {
                if (isFailureStoreRequest(docWriteRequest) == false) {
                    throw e;
                }
                // The failure store could not be resolved (e.g. it has no indices). Fail the item rather than leaving the bulk incomplete.
                String name = ia != null ? ia.getName() : docWriteRequest.index();
                addFailureAndDiscardRequest(docWriteRequest, bulkItemRequest.id(), name, e, IndexDocFailureStoreStatus.FAILED);
            }
        }
        return batchRouter != null ? batchRouter.buildGrouping(requestsByShard, this::onBatchRoutingFailure) : requestsByShard;
    }

    /**
     * Validates that an index abstraction is capable of receiving the provided write request
     */
    private static void validateWriteIndex(IndexAbstraction ia, DocWriteRequest<?> docWriteRequest) {
        boolean includeDataStreams = docWriteRequest.opType() == DocWriteRequest.OpType.CREATE;
        if (ia.isDataStreamRelated() && includeDataStreams == false) {
            throw new IllegalArgumentException("only write ops with an op_type of create are allowed in data streams");
        }
        // The ConcreteIndices#resolveIfAbsent(...) method validates via IndexNameExpressionResolver whether
        // an operation is allowed in index into a data stream, but this isn't done when resolve call is cached, so
        // the validation needs to be performed here too.
        if (ia.getParentDataStream() != null &&
        // avoid valid cases when directly indexing into a backing index
        // (for example when directly indexing into .ds-logs-foobar-000001)
            ia.getName().equals(docWriteRequest.index()) == false && docWriteRequest.opType() != DocWriteRequest.OpType.CREATE) {
            throw new IllegalArgumentException("only write ops with an op_type of create are allowed in data streams");
        }
    }

    /**
     * Validates that an index abstraction is capable of receiving a failure store redirect
     */
    private static void validateRedirectIndex(IndexAbstraction ia) {
        if (ia.isDataStreamRelated() == false) {
            // We should only be dealing with traffic targeting concrete data streams.
            throw new IllegalArgumentException("only write ops to data streams with enabled failure stores can be redirected on failure.");
        }
    }

    /**
     * Sends one shard request per entry of {@code requestsByShard}. Takes ownership of {@code shardBatches}: each batch is released
     * when its shard request completes, or before returning if it is never dispatched. Each batch counts as coordinating bytes until
     * it is released.
     */
    private void executeBulkRequestsByShard(
        Map<ShardId, List<BulkItemRequest>> requestsByShard,
        Map<ShardId, SourceBatch> shardBatches,
        ClusterState clusterState,
        Runnable onRequestsCompleted
    ) {
        if (requestsByShard.isEmpty()) {
            assert shardBatches.isEmpty() : "no shard requests but " + shardBatches.size() + " shard batches";
            onRequestsCompleted.run();
            return;
        }

        Map<ShardId, Releasable> undispatchedBatches = new HashMap<>(shardBatches.size());
        shardBatches.forEach((shardId, batch) -> {
            IndexingPressure.Coordinating batchPressure = indexingPressure.createCoordinatingOperation(true);
            batchPressure.addBytes(batch.ramBytesUsed());
            undispatchedBatches.put(shardId, Releasables.wrap(batch, batchPressure));
        });
        try {
            BatchModeRouter.validateBatchAlignment(requestsByShard, shardBatches);

            String nodeId = clusterService.localNode().getId();
            ProjectMetadata project = projectResolver.getProjectMetadata(clusterState);
            try (RefCountingRunnable bulkItemRequestCompleteRefCount = new RefCountingRunnable(onRequestsCompleted)) {
                for (Map.Entry<ShardId, List<BulkItemRequest>> entry : requestsByShard.entrySet()) {
                    final ShardId shardId = entry.getKey();
                    final List<BulkItemRequest> requests = entry.getValue();
                    var indexMetadata = project.getIndexSafe(shardId.getIndex());
                    BulkShardRequest bulkShardRequest = createBulkShardRequest(shardId, requests, indexMetadata, clusterState, nodeId);

                    SourceBatch shardBatch = shardBatches.get(shardId);
                    if (shardBatch != null) {
                        bulkShardRequest.setBulkShardBatch(new BulkShardBatch(shardBatch));
                    }

                    boolean redactSeqNo = indexMetadata.sequenceNumbersDisabled(clusterService.getSettings());
                    Releasable heldBatch = undispatchedBatches.remove(shardId);
                    Releasable ref = bulkItemRequestCompleteRefCount.acquire();
                    Releasable releaseOnFinish = () -> Releasables.closeExpectNoException(heldBatch, ref);
                    executeBulkShardRequest(bulkShardRequest, project.id(), releaseOnFinish, redactSeqNo);
                }
            }
        } finally {
            Releasables.close(undispatchedBatches.values());
        }
    }

    /**
     * Builds the request for one shard, carrying over the settings of the enclosing bulk request. The shard's batch, if any, is
     * attached by the caller.
     */
    private BulkShardRequest createBulkShardRequest(
        ShardId shardId,
        List<BulkItemRequest> requests,
        IndexMetadata indexMetadata,
        ClusterState clusterState,
        String nodeId
    ) {
        // Get effective shardCount for shardId and pass it on as parameter to new BulkShardRequest
        SplitShardCountSummary splitShardCountSummary = SplitShardCountSummary.forIndexing(indexMetadata, shardId.getId());

        BulkShardRequest bulkShardRequest = new BulkShardRequest(
            shardId,
            splitShardCountSummary,
            bulkRequest.getRefreshPolicy(),
            requests.toArray(new BulkItemRequest[0]),
            bulkRequest.isSimulated()
        );
        if (indexMetadata.getInferenceFields().isEmpty() == false) {
            bulkShardRequest.setInferenceFieldMap(indexMetadata.getInferenceFields());
        }
        bulkShardRequest.waitForActiveShards(bulkRequest.waitForActiveShards());
        bulkShardRequest.timeout(bulkRequest.timeout());
        bulkShardRequest.routedBasedOnClusterVersion(clusterState.version());
        if (task != null) {
            bulkShardRequest.setParentTask(nodeId, task.getId());
        }
        return bulkShardRequest;
    }

    private void redirectFailuresOrCompleteBulkOperation() {
        if (failureStoreRedirects.isEmpty() == false) {
            doRedirectFailures();
        } else {
            completeBulkOperation();
        }
    }

    private void completeBulkOperation() {
        BulkItemResponse[] bulkItemResponses = responses.toArray(new BulkItemResponse[responses.length()]);
        listener.onResponse(
            new BulkResponse(
                bulkItemResponses,
                buildTookInMillis(startTimeNanos),
                BulkResponse.NO_INGEST_TOOK,
                new BulkRequest.IncrementalState(shortCircuitShardFailures, bulkRequest.incrementalState().indexingPressureAccounted())
            )
        );
        // Allow memory for bulk shard request items to be reclaimed before all items have been completed
        bulkRequest = null;
    }

    /**
     * Discards all failure store redirections and completes the bulk request.
     * @param exception any documents that could have been redirected will have this exception recorded as their failure store failure,
     *                  see {@link #addFailureStoreFailure}.
     */
    private void discardRedirectsAndFinish(Exception exception) {
        assert failureStoreRedirects.isEmpty() != true : "Attempting to discard redirects, but there were none to discard";
        Iterator<BulkItemRequest> redirectedBulkItemIterator = Iterators.fromSupplier(failureStoreRedirects::poll);
        while (redirectedBulkItemIterator.hasNext()) {
            BulkItemRequest cancelledRedirectBulkItem = redirectedBulkItemIterator.next();
            int slot = cancelledRedirectBulkItem.id();
            BulkItemResponse originalFailure = responses.get(slot);
            if (originalFailure.isFailed()) {
                addFailureStoreFailure(originalFailure.getFailure(), exception, IndexDocFailureStoreStatus.FAILED);
            }
            // Always replace the item in the responses for thread visibility of any mutations
            responses.set(slot, originalFailure);
        }
        completeBulkOperation();
    }

    /**
     * Item failures are processed before {@code releaseOnFinish} runs, so a failure-store redirect can still materialize its row from
     * the shard batch.
     */
    private void executeBulkShardRequest(
        BulkShardRequest bulkShardRequest,
        ProjectId projectId,
        Releasable releaseOnFinish,
        boolean redactSeqNo
    ) {
        ShardId shardId = bulkShardRequest.shardId();

        // Short circuit the shard level request with the existing shard failure.
        if (shortCircuitShardFailures.containsKey(shardId)) {
            handleShardFailure(
                bulkShardRequest,
                clusterService.state().metadata().getProject(projectId),
                shortCircuitShardFailures.get(shardId)
            );
            releaseOnFinish.close();
        } else {
            client.execute(TransportShardBulkAction.TYPE, bulkShardRequest, new ActionListener<>() {
                // Lazily get the project metadata to avoid keeping it around longer than it is needed
                private ProjectMetadata projectMetadata = null;

                private ProjectMetadata getProjectMetadata() {
                    if (projectMetadata == null) {
                        projectMetadata = clusterService.state().metadata().getProject(projectId);
                    }
                    return projectMetadata;
                }

                private BulkItemResponse maybeRedactSequenceNumber(BulkItemResponse in) {
                    if (redactSeqNo == false || in == null || in.isFailed()) {
                        return in;
                    }
                    return BulkItemResponse.success(in.getItemId(), in.getOpType(), in.getResponse().withoutSequenceNumber());
                }

                @Override
                public void onResponse(BulkShardResponse bulkShardResponse) {
                    for (int idx = 0; idx < bulkShardResponse.getResponses().length; idx++) {
                        // We zip the requests and responses together so that we can identify failed documents and potentially store them
                        BulkItemResponse bulkItemResponse = bulkShardResponse.getResponses()[idx];
                        BulkItemRequest bulkItemRequest = bulkShardRequest.items()[idx];

                        if (bulkItemResponse.isFailed()) {
                            assert bulkItemRequest.id() == bulkItemResponse.getItemId() : "Bulk items were returned out of order";
                            IndexDocFailureStoreStatus failureStoreStatus = processFailure(
                                bulkItemRequest,
                                getProjectMetadata(),
                                bulkItemResponse.getFailure()
                            );
                            bulkItemResponse.getFailure().setFailureStoreStatus(failureStoreStatus);
                            addFailure(bulkItemResponse);
                        } else {
                            bulkItemResponse.getResponse().setShardInfo(bulkShardResponse.getShardInfo());
                            if (isFailureStoreRequest(bulkItemRequest.request())
                                && bulkItemResponse.getResponse() instanceof IndexResponse ir) {
                                ir.setFailureStoreStatus(IndexDocFailureStoreStatus.USED);
                            }
                            responses.set(bulkItemResponse.getItemId(), maybeRedactSequenceNumber(bulkItemResponse));
                        }
                    }
                    completeShardOperation();
                }

                @Override
                public void onFailure(Exception e) {
                    assert shortCircuitShardFailures.containsKey(shardId) == false;
                    shortCircuitShardFailures.put(shardId, e);

                    // create failures for all relevant requests
                    handleShardFailure(bulkShardRequest, getProjectMetadata(), e);
                    completeShardOperation();
                }

                private void completeShardOperation() {
                    // Clear our handle on the project metadata to allow it to be cleaned up
                    projectMetadata = null;
                    releaseOnFinish.close();
                }
            });
        }
    }

    private void handleShardFailure(BulkShardRequest bulkShardRequest, ProjectMetadata projectMetadata, Exception e) {
        // create failures for all relevant requests
        for (BulkItemRequest request : bulkShardRequest.items()) {
            DocWriteRequest<?> docWriteRequest = request.request();
            BulkItemResponse.Failure failure = new BulkItemResponse.Failure(request.index(), docWriteRequest.id(), e);
            IndexDocFailureStoreStatus failureStoreStatus = processFailure(request, projectMetadata, failure);
            failure.setFailureStoreStatus(failureStoreStatus);
            addFailure(BulkItemResponse.failure(request.id(), docWriteRequest.opType(), failure));
        }
    }

    /**
     * This method checks the eligibility of the failed document to be redirected to the failure store and updates the metrics.
     * If the document is eligible it will call {@link BulkOperation#addDocumentToRedirectRequests}. Otherwise, it will return
     * the appropriate failure store status and count this document as rejected.
     * @return the status:
     * - NOT_ENABLED, if the data stream didn't have the data store enabled and
     * - FAILED if something went wrong in the preparation of the failure store request.
     * - USED if the document was successfully redirected to the failure store.
     */
    private IndexDocFailureStoreStatus processFailure(
        BulkItemRequest bulkItemRequest,
        ProjectMetadata projectMetadata,
        BulkItemResponse.Failure failure
    ) {
        var error = ExceptionsHelper.unwrapCause(failure.getCause());
        var errorType = ElasticsearchException.getExceptionName(error);
        DocWriteRequest<?> docWriteRequest = bulkItemRequest.request();
        DataStream failureStoreCandidate = getRedirectTargetCandidate(docWriteRequest, projectMetadata);
        // If the candidate is not null, the BulkItemRequest targets a data stream, but we'll still have to check if
        // it has the failure store enabled.
        if (failureStoreCandidate != null && clusterHasFailureStoreFeature) {
            // Do not redirect documents to a failure store that were already headed to one.
            var isFailureStoreRequest = isFailureStoreRequest(docWriteRequest);
            if (shouldRedirectRequestToFailureStore(isFailureStoreRequest, failureStoreCandidate, error)) {
                // Prepare the data stream failure store if necessary
                maybeMarkFailureStoreForRollover(failureStoreCandidate);

                // Enqueue the redirect to failure store.
                boolean added = addDocumentToRedirectRequests(bulkItemRequest, failure, failureStoreCandidate.getName());
                if (added) {
                    failureStoreMetrics.incrementFailureStore(bulkItemRequest.index(), errorType, FailureStoreMetrics.ErrorLocation.SHARD);
                    return IndexDocFailureStoreStatus.USED;
                } else {
                    failureStoreMetrics.incrementRejected(
                        bulkItemRequest.index(),
                        errorType,
                        FailureStoreMetrics.ErrorLocation.SHARD,
                        isFailureStoreRequest
                    );
                    return IndexDocFailureStoreStatus.FAILED;
                }
            } else {
                // If we can't redirect to a failure store (because either the data stream doesn't have the failure store enabled
                // or this request was already targeting a failure store), or this was an error that is not eligible for the failure store
                // such as a version conflict or a load rejection we increment the rejected counter.
                failureStoreMetrics.incrementRejected(
                    bulkItemRequest.index(),
                    errorType,
                    FailureStoreMetrics.ErrorLocation.SHARD,
                    isFailureStoreRequest
                );
                if (isFailureStoreRequest) {
                    return IndexDocFailureStoreStatus.FAILED;
                }
                if (isFailureStoreUsable(failureStoreCandidate) == false) {
                    return IndexDocFailureStoreStatus.NOT_ENABLED;
                }
            }
        }
        return IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN;
    }

    /**
     * A failure store can receive redirected documents only if it is effectively enabled and the data stream is writable locally. Failure
     * stores are not replicated by cross-cluster replication, so a follower data stream never has failure indices to redirect to, even
     * when the failure store is enabled by a cluster setting.
     */
    private boolean isFailureStoreUsable(DataStream dataStream) {
        return dataStream.isReplicated() == false && dataStream.isFailureStoreEffectivelyEnabled(dataStreamFailureStoreSettings);
    }

    /**
     * Inspects a request and a shard-level failure to determine if the document should be redirected to the failure store.
     * @param isFailureStoreRequest <code>true</code> if the request being checked was already going to the failure store,
     *                              <code>false</code> if it is a normal doc. Requests already going to the failure store will not be
     *                              redirected a second time.
     * @param failureStoreCandidate the data stream the original request was being written to, or null if no data stream was involved.
     *                              Requests are only routed to a failure store if they are headed to a data stream with an active failure
     *                              store.
     * @param error the shard-level error the request encountered. Version conflicts and exceptions related to backpressure are not
     *              redirected. A cluster block exception is treated as backpressure only if every one of its blocks is retryable or every
     *              one has a 429 status (for example the flood-stage disk block). Otherwise at least one block, such as an index write
     *              block, describes a permanent condition of the target index, so retrying cannot succeed and the document is redirected.
     * @return true if the request and error should be redirected to the provided data stream's failure store, false if it should not
     */
    private boolean shouldRedirectRequestToFailureStore(boolean isFailureStoreRequest, DataStream failureStoreCandidate, Throwable error) {
        if (isFailureStoreRequest || isFailureStoreUsable(failureStoreCandidate) == false) {
            return false;
        }
        return switch (error) {
            case VersionConflictEngineException err -> false;
            case EsRejectedExecutionException err -> false;
            case CircuitBreakingException err -> false;
            case ClusterBlockException err -> err.retryable() == false && err.status() != RestStatus.TOO_MANY_REQUESTS;
            case ElasticsearchException err -> err.status().getStatus() != 429;
            default -> true;
        };
    }

    /**
     * Tries to find a <i>candidate</i> redirect target for this write request. A candidate redirect target is a data stream that may or
     * may not have the failure store enabled.
     *
     * @param docWriteRequest the write request to check
     * @param project project metadata for resolving index abstractions
     * @return a data stream if the write request points to a data stream, or {@code null} if it does not
     */
    private static DataStream getRedirectTargetCandidate(DocWriteRequest<?> docWriteRequest, ProjectMetadata project) {
        // If there is no index abstraction, then the request is using a pattern of some sort, which data streams do not support
        IndexAbstraction ia = project.getIndicesLookup().get(docWriteRequest.index());
        return DataStream.resolveDataStream(ia, project);
    }

    /**
     * Marks a failed bulk item for redirection. At the end of the first round of shard requests, any documents in the
     * redirect list are processed to their final destinations.
     *
     * @param request The bulk item request that failed
     * @param failure The failure that this request experienced
     * @param failureStoreReference The data stream that contains the failure store for this item
     * @return true, if adding the request to the queue was successful, false otherwise.
     */
    private boolean addDocumentToRedirectRequests(BulkItemRequest request, BulkItemResponse.Failure failure, String failureStoreReference) {
        // Convert the document into a failure document
        IndexRequest failureStoreRequest;
        try {
            // If the original request carries only a row reference (no inline bytes), materialize
            // the source now so that transformFailedRequest can read the document content.
            IndexRequest writeRequest = TransportBulkAction.getIndexWriteRequest(request.request());
            if (writeRequest != null && writeRequest.indexSource().hasSourceRow()) {
                writeRequest.indexSource().ensureInlineSource();
            }
            failureStoreRequest = failureStoreDocumentConverter.transformFailedRequest(
                writeRequest,
                failure.getCause(),
                failureStoreReference,
                threadPool::absoluteTimeInMillis
            );
        } catch (Exception exception) {
            logger.debug(
                () -> "Could not transform failed bulk request item into failure store document. Attempted for ["
                    + request.request().opType()
                    + ": index="
                    + request.index()
                    + "; id="
                    + request.request().id()
                    + "; bulk_slot="
                    + request.id()
                    + "] Proceeding with failing the original.",
                exception
            );
            // Record and do not redirect
            addFailureStoreFailure(failure, exception, IndexDocFailureStoreStatus.FAILED);
            return false;
        }

        // Store for second phase
        BulkItemRequest redirected = new BulkItemRequest(request.id(), failureStoreRequest);
        return failureStoreRedirects.add(redirected);
    }

    /**
     * Check whether the failure store of the given data stream is marked for lazy rollover.
     * If so, we'll need to roll it over before we index the failed documents into the failure store.
     */
    private void maybeMarkFailureStoreForRollover(DataStream dataStream) {
        if (dataStream.getFailureComponent().isRolloverOnWrite() == false) {
            return;
        }
        failureStoresToBeRolledOver.add(dataStream.getName());
    }

    /**
     * Examine the cluster state for blocks before continuing. If any block exists in the cluster state, this function will return
     * {@code true}. If the block is retryable, the {@code retryOperation} runnable will be called asynchronously if the cluster ever
     * becomes unblocked. If a non retryable block exists, or if we encounter a timeout before the blocks could be cleared, the
     * {@code onClusterBlocked} consumer will be invoked with the cluster block exception.
     *
     * @param state The current state to check for blocks
     * @param retryOperation If retryable blocks exist, the runnable to execute after they have cleared.
     * @param onClusterBlocked Consumes the block exception if the cluster has a non retryable block or if we encounter a timeout while
     *                         waiting for a block to clear.
     * @return {@code true} if the cluster is currently blocked at all, {@code false} if the cluster has no blocks.
     */
    private boolean handleBlockExceptions(ClusterState state, Runnable retryOperation, Consumer<Exception> onClusterBlocked) {
        ClusterBlockException blockException = state.blocks()
            .globalBlockedException(projectResolver.getProjectId(), ClusterBlockLevel.WRITE);
        if (blockException != null) {
            if (blockException.retryable()) {
                logger.trace("cluster is blocked, scheduling a retry", blockException);
                retry(blockException, retryOperation, onClusterBlocked);
            } else {
                onClusterBlocked.accept(blockException);
            }
            return true;
        }
        return false;
    }

    void retry(Exception failure, final Runnable operation, final Consumer<Exception> onClusterBlocked) {
        assert failure != null;
        if (observer.isTimedOut()) {
            // we are running as a last attempt after a timeout has happened. don't retry
            onClusterBlocked.accept(failure);
            return;
        }
        observer.waitForNextChange(new ClusterStateObserver.Listener() {
            @Override
            public void onNewClusterState(ClusterState state) {
                /*
                 * This is called on the cluster state update thread pool
                 * but we'd prefer to coordinate the bulk request on the
                 * write thread pool just to make sure the cluster state
                 * update thread doesn't get clogged up.
                 */
                dispatchRetry();
            }

            @Override
            public void onClusterServiceClose() {
                // There is very little we can do about this, and our time in this JVM is likely short.
                // Let's just try to get out of here ASAP.
                onFailure(new NodeClosedException(clusterService.localNode()));
            }

            @Override
            public void onTimeout(TimeValue timeout) {
                /*
                 * Try one more time.... This is called on the generic
                 * thread pool but out of an abundance of caution we
                 * switch over to the write thread pool that we expect
                 * to coordinate the bulk request.
                 */
                dispatchRetry();
            }

            private void dispatchRetry() {
                executor.execute(operation);
            }
        });
    }

    private boolean addFailureIfRequiresAliasAndAliasIsMissing(DocWriteRequest<?> request, int idx, ProjectMetadata project) {
        if (request.isRequireAlias() && (project.hasAlias(request.index()) == false)) {
            Exception exception = new IndexNotFoundException(
                "[" + DocWriteRequest.REQUIRE_ALIAS + "] request flag is [true] and [" + request.index() + "] is not an alias",
                request.index()
            );
            addFailureAndDiscardRequest(request, idx, request.index(), exception, IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN);
            return true;
        }
        return false;
    }

    private boolean addFailureIfRequiresDataStreamAndNoParentDataStream(DocWriteRequest<?> request, int idx, ProjectMetadata project) {
        if (request.isRequireDataStream() && (project.indexIsADataStream(request.index()) == false)) {
            Exception exception = new ResourceNotFoundException(
                "[" + DocWriteRequest.REQUIRE_DATA_STREAM + "] request flag is [true] and [" + request.index() + "] is not a data stream",
                request.index()
            );
            addFailureAndDiscardRequest(request, idx, request.index(), exception, IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN);
            return true;
        }
        return false;
    }

    private boolean addFailureIfIndexIsClosed(DocWriteRequest<?> request, Index concreteIndex, int idx, ProjectMetadata project) {
        IndexMetadata indexMetadata = project.getIndexSafe(concreteIndex);
        if (indexMetadata.getState() == IndexMetadata.State.CLOSE) {
            var failureStoreStatus = isFailureStoreRequest(request)
                ? IndexDocFailureStoreStatus.FAILED
                : IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN;
            addFailureAndDiscardRequest(request, idx, request.index(), new IndexClosedException(concreteIndex), failureStoreStatus);
            return true;
        }
        return false;
    }

    private static boolean isFailureStoreRequest(DocWriteRequest<?> request) {
        return request instanceof IndexRequest ir && ir.isWriteToFailureStore();
    }

    /**
     * Per-item failure handler passed to {@link BatchRouterSet#buildGrouping} for the columnar routing
     * path. Mirrors the {@code catch (IllegalArgumentException | ...)} block in
     * {@link #groupRequestsByShards}: marks the item failed and discards it from the working request
     * list. All items of a batch whose rows could not be routed receive the same exception because the
     * columnar routing trio ({@link org.elasticsearch.cluster.routing.IndexRouting#indexShard}) does not
     * expose which row caused the failure; the items of the other batches of the bulk are not affected.
     */
    private void onBatchRoutingFailure(BulkItemRequest item, Exception e) {
        DocWriteRequest<?> request = item.request();
        var failureStoreStatus = isFailureStoreRequest(request)
            ? IndexDocFailureStoreStatus.FAILED
            : IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN;
        addFailureAndDiscardRequest(request, item.id(), request.index(), e, failureStoreStatus);
    }

    /**
     * Like {@link BulkOperation#addFailure(DocWriteRequest, int, String, Exception, IndexDocFailureStoreStatus)} but this method will
     * remove the corresponding entry from the working bulk request so that it never gets processed again during this operation.
     */
    private void addFailureAndDiscardRequest(
        DocWriteRequest<?> request,
        int idx,
        String index,
        Exception exception,
        IndexDocFailureStoreStatus failureStoreStatus
    ) {
        addFailure(request, idx, index, exception, failureStoreStatus);
        // make sure the request gets never processed again
        bulkRequest.requests.set(idx, null);
    }

    /**
     * Checks if a bulk item response exists for this entry. If none exists, a failure response is created and set in the response array.
     * If a response exists already, the failure information provided to this call will be recorded on the existing failure as its failure
     * store failure, see {@link #addFailureStoreFailure}.
     *
     * @param request The document write request that should be failed
     * @param idx The slot of the bulk entry this request corresponds to
     * @param index The resource that this entry was being written to when it failed
     * @param exception The exception encountered for this entry
     * @param failureStoreStatus The failure status as it was identified by this entry
     * @see BulkOperation#addFailure(BulkItemResponse) BulkOperation.addFailure if you have a bulk item response object already
     */
    private void addFailure(
        DocWriteRequest<?> request,
        int idx,
        String index,
        Exception exception,
        IndexDocFailureStoreStatus failureStoreStatus
    ) {
        BulkItemResponse bulkItemResponse = responses.get(idx);
        if (bulkItemResponse == null) {
            BulkItemResponse.Failure failure = new BulkItemResponse.Failure(index, request.id(), exception, failureStoreStatus);
            bulkItemResponse = BulkItemResponse.failure(idx, request.opType(), failure);
        } else {
            // Response already recorded. We should only be here if the existing response is a failure and
            // we are encountering a new failure while redirecting.
            assert bulkItemResponse.isFailed() : "Attempting to overwrite successful bulk item result with a failure";
            addFailureStoreFailure(bulkItemResponse.getFailure(), exception, failureStoreStatus);
        }
        // Always replace the item in the responses for thread visibility of any mutations
        responses.set(idx, bulkItemResponse);
    }

    /**
     * Checks if a bulk item response exists for this entry. If none exists, the failure is set in the response array. If a response exists
     * already, the failure information provided to this call will be recorded on the existing failure as its failure store failure, see
     * {@link #addFailureStoreFailure}.
     *
     * @param bulkItemResponse the item response to add to the overall result array
     * @see BulkOperation#addFailure(DocWriteRequest, int, String, Exception, IndexDocFailureStoreStatus) BulkOperation.addFailure which
     * conditionally creates the failure response only when one does not exist already
     */
    private void addFailure(BulkItemResponse bulkItemResponse) {
        assert bulkItemResponse.isFailed() : "Attempting to add a successful bulk item response via the addFailure method";
        BulkItemResponse existingBulkItemResponse = responses.get(bulkItemResponse.getItemId());
        if (existingBulkItemResponse != null) {
            // Response already recorded. We should only be here if the existing response is a failure and
            // we are encountering a new failure while redirecting.
            assert existingBulkItemResponse.isFailed() : "Attempting to overwrite successful bulk item result with a failure";
            addFailureStoreFailure(
                existingBulkItemResponse.getFailure(),
                bulkItemResponse.getFailure().getCause(),
                bulkItemResponse.getFailure().getFailureStoreStatus()
            );
            bulkItemResponse = existingBulkItemResponse;
        }
        // Always replace the item in the responses for thread visibility of any mutations
        responses.set(bulkItemResponse.getItemId(), bulkItemResponse);
    }

    /**
     * Records that handling an already failed document with the failure store also failed. The cause of the original failure may be
     * shared by every item of a failed shard bulk, so adding to it once per item grows the response quadratically (see #157859). Older
     * nodes receive it as a suppressed exception of the cause, see {@link BulkItemResponse.Failure#writeTo}.
     */
    private void addFailureStoreFailure(
        BulkItemResponse.Failure failure,
        Exception failureStoreException,
        IndexDocFailureStoreStatus failureStoreStatus
    ) {
        assert failure.getFailureStoreCause() == null : "Document already has a failure store failure recorded";
        if (failure.getFailureStoreCause() == null) {
            failure.setFailureStoreCause(failureStoreException);
            failure.setFailureStoreStatus(failureStoreStatus);
        }
    }

    /**
     * Resolves and caches index and routing abstractions to more efficiently group write requests into shards.
     */
    private static class ConcreteIndices {
        private final ProjectMetadata project;
        private final IndexNameExpressionResolver indexNameExpressionResolver;
        private final Map<String, IndexAbstraction> indexAbstractions = new HashMap<>();
        private final Map<Index, IndexRouting> routings = new HashMap<>();

        ConcreteIndices(ProjectMetadata project, IndexNameExpressionResolver indexNameExpressionResolver) {
            this.project = project;
            this.indexNameExpressionResolver = indexNameExpressionResolver;
        }

        /**
         * Resolves the index abstraction that the write request is targeting, potentially obtaining it from a cache. This instance isn't
         * fully resolved, meaning that {@link IndexAbstraction#getWriteIndex()} should be invoked in order to get concrete write index.
         *
         * @param request a write request
         * @return the index abstraction that the write request is targeting
         */
        IndexAbstraction resolveIfAbsent(DocWriteRequest<?> request) {
            try {
                IndexAbstraction indexAbstraction = indexAbstractions.get(request.index());
                if (indexAbstraction == null) {
                    indexAbstraction = indexNameExpressionResolver.resolveWriteIndexAbstraction(project, request);
                    indexAbstractions.put(request.index(), indexAbstraction);
                }
                return indexAbstraction;
            } catch (IndexNotFoundException e) {
                if (e.getMetadataKeys().contains(EXCLUDED_DATA_STREAMS_KEY)) {
                    throw new IllegalArgumentException("only write ops with an op_type of create are allowed in data streams", e);
                } else {
                    throw e;
                }
            }
        }

        /**
         * Determines which routing strategy to use for a document being written to the provided index, potentially obtaining the result
         * from a cache.
         * @param index the index to determine routing strategy for
         * @return an {@link IndexRouting} object to use for assigning a write request to a shard
         */
        IndexRouting routing(Index index) {
            IndexRouting routing = routings.get(index);
            if (routing == null) {
                routing = IndexRouting.fromIndexMetadata(project.getIndexSafe(index));
                routings.put(index, routing);
            }
            return routing;
        }
    }
}
