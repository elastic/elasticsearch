/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.index.IndexSource;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.replication.PostWriteRefresh;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.action.support.replication.TransportWriteAction;
import org.elasticsearch.action.update.UpdateHelper;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.action.index.MappingUpdatedAction;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.mapper.BytesSource;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DynamicMappingUpdateMerger;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.RowSource;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.ExecutorSelector;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;
import java.util.function.ObjLongConsumer;

import static org.elasticsearch.core.Strings.format;

/** Performs shard-level bulk (index, delete or update) operations */
public class TransportShardBulkAction extends TransportWriteAction<BulkShardRequest, BulkShardRequest, BulkShardResponse> {

    public static final String ACTION_NAME = TransportBulkAction.NAME + "[s]";
    public static final ActionType<BulkShardResponse> TYPE = new ActionType<>(ACTION_NAME);

    private static final Logger logger = LogManager.getLogger(TransportShardBulkAction.class);

    // Represents the maximum memory overhead factor for an operation when processed for indexing.
    // This accounts for potential increases in memory usage due to document expansion, including:
    // 1. If the document source is not stored in a contiguous byte array, it will be copied to ensure contiguity.
    // 2. If the document contains strings, Jackson uses char arrays (2 bytes per character) to parse string fields, doubling memory usage.
    // 3. Parsed string fields create new copies of their data, further increasing memory consumption.
    private static final int MAX_EXPANDED_OPERATION_MEMORY_OVERHEAD_FACTOR = 4;

    // Include inference fields so that partial updates can still retrieve embeddings for fields that weren't updated.
    private static final FetchSourceContext UPDATE_FETCH_SOURCE_CONTEXT = FetchSourceContext.FETCH_ALL_SOURCE;

    private final UpdateHelper updateHelper;
    private final MappingUpdatedAction mappingUpdatedAction;
    private final boolean preResolveBulkUpdates;
    private final ShardBatchIndexer shardBatchIndexer;

    private final DocumentParsingProvider documentParsingProvider;

    @Inject
    public TransportShardBulkAction(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        IndicesService indicesService,
        ThreadPool threadPool,
        ShardStateAction shardStateAction,
        MappingUpdatedAction mappingUpdatedAction,
        UpdateHelper updateHelper,
        ActionFilters actionFilters,
        IndexingPressure indexingPressure,
        SystemIndices systemIndices,
        ProjectResolver projectResolver,
        DocumentParsingProvider documentParsingProvider,
        BigArrays bigArrays
    ) {
        super(
            settings,
            ACTION_NAME,
            transportService,
            clusterService,
            indicesService,
            threadPool,
            shardStateAction,
            actionFilters,
            BulkShardRequest::new,
            BulkShardRequest::new,
            ExecutorSelector.getWriteExecutorForShard(threadPool),
            PrimaryActionExecution.RejectOnOverload,
            indexingPressure,
            systemIndices,
            projectResolver,
            ReplicaActionExecution.SubjectToCircuitBreaker
        );
        this.updateHelper = updateHelper;
        this.mappingUpdatedAction = mappingUpdatedAction;
        this.shardBatchIndexer = new ShardBatchIndexer(
            new BatchIndexingEnabled(clusterService.getClusterSettings()),
            bigArrays.bytesRefRecycler(),
            documentParsingProvider
        );
        this.preResolveBulkUpdates = PreResolvedUpdates.PRE_RESOLVE_BULK_UPDATES.get(settings);
        this.documentParsingProvider = documentParsingProvider;
    }

    private static final TransportRequestOptions TRANSPORT_REQUEST_OPTIONS = TransportRequestOptions.of(
        null,
        TransportRequestOptions.Type.BULK
    );

    @Override
    protected TransportRequestOptions transportOptions() {
        return TRANSPORT_REQUEST_OPTIONS;
    }

    @Override
    protected BulkShardResponse newResponseInstance(StreamInput in) throws IOException {
        return new BulkShardResponse(in);
    }

    @Override
    protected void shardOperationOnPrimary(
        BulkShardRequest request,
        IndexShard primary,
        ActionListener<PrimaryResult<BulkShardRequest, BulkShardResponse>> listener
    ) {
        primary.ensureMutable(listener.delegateFailure((l, ignored) -> {
            try {
                doExecuteShardOperationOnPrimary(request, primary, l);
            } catch (Exception e) {
                l.onFailure(e);
            }
        }), true, executor(primary));
    }

    @Override
    protected Map<ShardId, BulkShardRequest> splitRequestOnPrimary(BulkShardRequest request, ProjectMetadata project) throws IOException {
        return ShardBulkSplitHelper.splitRequests(request, project);
    }

    @Override
    protected Tuple<BulkShardResponse, Exception> combineSplitResponses(
        BulkShardRequest originalRequest,
        Map<ShardId, BulkShardRequest> splitRequests,
        Map<ShardId, Tuple<BulkShardResponse, Exception>> responses
    ) {
        return ShardBulkSplitHelper.combineResponses(originalRequest, splitRequests, responses);
    }

    private void doExecuteShardOperationOnPrimary(
        BulkShardRequest request,
        IndexShard primary,
        ActionListener<PrimaryResult<BulkShardRequest, BulkShardResponse>> outerListener
    ) {
        assert ThreadPool.assertCurrentThreadPool(
            ThreadPool.Names.WRITE,
            ThreadPool.Names.SYSTEM_WRITE,
            ThreadPool.Names.SYSTEM_CRITICAL_WRITE
        );
        var pressureExpansionTracker = indexingPressure.trackPrimaryOperationExpansion(
            primaryOperationCount(request),
            getMaxOperationMemoryOverhead(request),
            force(request)
        );
        final var mappingLookup = primary.mapperService().mappingLookup();
        // Only realize updates as in-place doc-values updates when every node understands the operation; otherwise fall back to
        // read-modify-reindex so a mixed-version cluster never sends an operation an older node cannot deserialize or apply.
        final boolean inPlaceDocValuesUpdatesSupported = clusterService.state()
            .getMinTransportVersion()
            .supports(DocValuesUpdateRequest.DOC_VALUES_UPDATE);
        // Pre-resolution prefetches stored fields; skip it when source is rebuilt from doc values instead
        final PreResolvedUpdates preResolvedUpdates = preResolveBulkUpdates
            && mappingLookup.isSourceSynthetic() == false
            && mappingLookup.isSourceColumnarStored() == false
                ? PreResolvedUpdates.resolve(
                    request,
                    primary,
                    updateHelper,
                    threadPool::absoluteTimeInMillis,
                    UPDATE_FETCH_SOURCE_CONTEXT,
                    inPlaceDocValuesUpdatesSupported
                )
                : PreResolvedUpdates.EMPTY;
        var listener = ActionListener.releaseBefore(
            preResolvedUpdates,
            ActionListener.releaseBefore(pressureExpansionTracker, outerListener)
        );
        final BulkPrimaryExecutionContext context = new BulkPrimaryExecutionContext(
            request,
            primary,
            pressureExpansionTracker,
            preResolvedUpdates,
            inPlaceDocValuesUpdatesSupported
        );
        long startBatchTime = System.nanoTime();
        if (shardBatchIndexer.canUseBatchIndexing(request, primary.indexSettings())) {
            shardBatchIndexer.performBatchIndexOnPrimary(
                request.items(),
                request.getBulkShardBatch().getBatch(),
                context,
                listener.delegateFailure((delegate, ctx) -> {
                    if (context.hasMoreOperationsToExecute() == false) {
                        primary.getBulkOperationListener().afterBulk(request.totalSizeInBytes(), System.nanoTime() - startBatchTime);
                        delegate.onResponse(
                            new WritePrimaryResult<>(
                                request,
                                context.buildShardResponse(),
                                context.getLocationToSync(),
                                primary,
                                logger,
                                postWriteRefresh
                            )
                        );
                    } else {
                        // Fall through to the sequential path for the remaining items. Their sources stay batch rows and
                        // are parsed in place by executeBulkItemRequest, see sourceToParse(IndexRequest, ...).
                        performSequentialOnPrimary(request, delegate, context, startBatchTime);
                    }
                })
            );
        } else {
            performSequentialOnPrimary(request, listener, context, startBatchTime);
        }
    }

    private void performSequentialOnPrimary(
        final BulkShardRequest request,
        final ActionListener<PrimaryResult<BulkShardRequest, BulkShardResponse>> listener,
        final BulkPrimaryExecutionContext batchContext,
        long startBatchTime
    ) {
        final IndexShard primary = batchContext.getPrimary();
        final ClusterStateObserver observer = new ClusterStateObserver(
            clusterService,
            request.timeout(),
            logger,
            threadPool.getThreadContext()
        );
        performOnPrimary(request, primary, updateHelper, threadPool::absoluteTimeInMillis, (update, shardId, mappingListener) -> {
            assert update != null;
            assert shardId != null;
            mappingUpdatedAction.updateMappingOnMaster(shardId.getIndex(), update, mappingListener);
        }, (mappingUpdateListener, initialMappingVersion) -> observer.waitForNextChange(new ClusterStateObserver.Listener() {
            @Override
            public void onNewClusterState(ClusterState state) {
                mappingUpdateListener.onResponse(null);
            }

            @Override
            public void onClusterServiceClose() {
                mappingUpdateListener.onFailure(new NodeClosedException(clusterService.localNode()));
            }

            @Override
            public void onTimeout(TimeValue timeout) {
                mappingUpdateListener.onFailure(new MappingUpdateTimeoutException());
            }
        }, clusterState -> {
            var index = primary.shardId().getIndex();
            var indexMetadata = clusterState.metadata().lookupProject(index).map(p -> p.index(index)).orElse(null);
            return indexMetadata == null || (indexMetadata.mapping() != null && indexMetadata.getMappingVersion() != initialMappingVersion);
        }), listener, executor(primary), postWriteRefresh, documentParsingProvider, batchContext, startBatchTime);
    }

    @Override
    protected long primaryOperationSize(BulkShardRequest request) {
        return request.ramBytesUsed();
    }

    @Override
    protected int primaryOperationCount(BulkShardRequest request) {
        return request.items().length;
    }

    @Override
    protected long primaryLargestOperationSize(BulkShardRequest request) {
        return request.largestOperationSize();
    }

    @Override
    protected boolean primaryAllowsOperationsBeyondSizeLimit(BulkShardRequest request) {
        return false;
    }

    public static void performOnPrimary(
        BulkShardRequest request,
        IndexShard primary,
        UpdateHelper updateHelper,
        LongSupplier nowInMillisSupplier,
        MappingUpdatePerformer mappingUpdater,
        ObjLongConsumer<ActionListener<Void>> waitForMappingUpdate,
        ActionListener<PrimaryResult<BulkShardRequest, BulkShardResponse>> listener,
        Executor executor
    ) {
        performOnPrimary(
            request,
            primary,
            updateHelper,
            nowInMillisSupplier,
            mappingUpdater,
            waitForMappingUpdate,
            listener,
            executor,
            null,
            DocumentParsingProvider.EMPTY_INSTANCE
        );
    }

    public static void performOnPrimary(
        BulkShardRequest request,
        IndexShard primary,
        UpdateHelper updateHelper,
        LongSupplier nowInMillisSupplier,
        MappingUpdatePerformer mappingUpdater,
        ObjLongConsumer<ActionListener<Void>> waitForMappingUpdate,
        ActionListener<PrimaryResult<BulkShardRequest, BulkShardResponse>> listener,
        Executor executor,
        @Nullable PostWriteRefresh postWriteRefresh,
        DocumentParsingProvider documentParsingProvider
    ) {
        performOnPrimary(
            request,
            primary,
            updateHelper,
            nowInMillisSupplier,
            mappingUpdater,
            waitForMappingUpdate,
            listener,
            executor,
            postWriteRefresh,
            documentParsingProvider,
            new BulkPrimaryExecutionContext(request, primary),
            System.nanoTime()
        );
    }

    private static void performOnPrimary(
        BulkShardRequest request,
        IndexShard primary,
        UpdateHelper updateHelper,
        LongSupplier nowInMillisSupplier,
        MappingUpdatePerformer mappingUpdater,
        ObjLongConsumer<ActionListener<Void>> waitForMappingUpdate,
        ActionListener<PrimaryResult<BulkShardRequest, BulkShardResponse>> listener,
        Executor executor,
        @Nullable PostWriteRefresh postWriteRefresh,
        DocumentParsingProvider documentParsingProvider,
        BulkPrimaryExecutionContext context,
        long startBulkTime
    ) {
        new ActionRunnable<>(listener) {

            private final ActionListener<Void> onMappingUpdateDone = ActionListener.wrap(v -> executor.execute(this), this::onRejection);

            @Override
            protected void doRun() throws Exception {
                while (context.hasMoreOperationsToExecute()) {
                    if (executeBulkItemRequest(
                        context,
                        updateHelper,
                        nowInMillisSupplier,
                        mappingUpdater,
                        waitForMappingUpdate,
                        onMappingUpdateDone,
                        documentParsingProvider,
                        executor
                    ) == false) {
                        // We are waiting for a mapping update on another thread, that will invoke this action again once its done
                        // so we just break out here.
                        return;
                    }
                    assert context.isInitial(); // either completed and moved to next or reset
                }
                primary.getBulkOperationListener().afterBulk(request.totalSizeInBytes(), System.nanoTime() - startBulkTime);
                // We're done, there's no more operations to execute so we resolve the wrapped listener
                finishRequest();
            }

            @Override
            public void onRejection(Exception e) {
                // We must finish the outstanding request. Finishing the outstanding request can include
                // refreshing and fsyncing. Therefore, we must force execution on the WRITE thread.
                executor.execute(new ActionRunnable<>(listener) {

                    @Override
                    protected void doRun() {
                        // Fail all operations after a bulk rejection hit an action that waited for a mapping update and finish the request
                        while (context.hasMoreOperationsToExecute()) {
                            context.setRequestToExecute(context.getCurrent());
                            final DocWriteRequest<?> docWriteRequest = context.getRequestToExecute();
                            onComplete(
                                exceptionToResult(
                                    e,
                                    primary,
                                    docWriteRequest.opType() == DocWriteRequest.OpType.DELETE,
                                    docWriteRequest.version(),
                                    docWriteRequest.id()
                                ),
                                context,
                                null
                            );
                        }
                        finishRequest();
                    }

                    @Override
                    public boolean isForceExecution() {
                        return true;
                    }
                });
            }

            private void finishRequest() {
                ActionListener.completeWith(
                    listener,
                    () -> new WritePrimaryResult<>(
                        context.getBulkShardRequest(),
                        context.buildShardResponse(),
                        context.getLocationToSync(),
                        context.getPrimary(),
                        logger,
                        postWriteRefresh
                    )
                );
            }
        }.run();
    }

    /**
     * Executes bulk item requests and handles request execution exceptions.
     * @return {@code true} if request completed on this thread and the listener was invoked, {@code false} if the request triggered
     *                      a mapping update that will finish and invoke the listener on a different thread
     */
    static boolean executeBulkItemRequest(
        BulkPrimaryExecutionContext context,
        UpdateHelper updateHelper,
        LongSupplier nowInMillisSupplier,
        MappingUpdatePerformer mappingUpdater,
        ObjLongConsumer<ActionListener<Void>> waitForMappingUpdate,
        ActionListener<Void> itemDoneListener,
        DocumentParsingProvider documentParsingProvider,
        Executor executor
    ) throws Exception {
        final DocWriteRequest.OpType opType = context.getCurrent().opType();

        // Translate update requests into index or delete requests which can be executed directly
        final UpdateHelper.Result updateResult;
        if (opType == DocWriteRequest.OpType.UPDATE) {
            final UpdateRequest updateRequest = (UpdateRequest) context.getCurrent();
            try {
                final UpdateHelper.PreResolvedUpdate preResolvedUpdate = context.takePreResolvedUpdate();
                if (preResolvedUpdate != null) {
                    // releases the acquired searcher if complete() throws before consuming the get; a no-op otherwise
                    try (preResolvedUpdate) {
                        updateResult = preResolvedUpdate.complete();
                    }
                } else {
                    updateResult = updateHelper.prepare(
                        updateRequest,
                        context.getPrimary(),
                        nowInMillisSupplier,
                        UPDATE_FETCH_SOURCE_CONTEXT,
                        context.getBulkShardRequest().splitShardCountSummary(),
                        context.inPlaceDocValuesUpdatesSupported()
                    );
                }
                if (updateResult.getResponseResult() != DocWriteResponse.Result.NOOP) {
                    context.trackMemoryConsumptionForTranslatedUpdateRequest(updateResult.action());
                }
            } catch (Exception failure) {
                // we may fail translating a update to index or delete operation
                // we use index result to communicate failure while translating update request
                final Engine.Result result = new Engine.IndexResult(failure, updateRequest.version(), updateRequest.id());
                context.setRequestToExecute(updateRequest);
                context.markOperationAsExecuted(result);
                context.markAsCompleted(context.getExecutionResult());
                return true;
            }
            if (updateResult.getResponseResult() == DocWriteResponse.Result.NOOP) {
                context.markOperationAsNoOp(updateResult.action());
                context.markAsCompleted(context.getExecutionResult());
                context.getPrimary().noopUpdate();
                return true;
            }
            context.setRequestToExecute(updateResult.action());
        } else {
            context.setRequestToExecute(context.getCurrent());
            updateResult = null;
        }

        assert context.getRequestToExecute() != null; // also checks that we're in TRANSLATED state

        final IndexShard primary = context.getPrimary();
        final long version = context.getRequestToExecute().version();
        final boolean isDelete = context.getRequestToExecute().opType() == DocWriteRequest.OpType.DELETE;
        final Engine.Result result;
        if (context.getRequestToExecute() instanceof DocValuesUpdateRequest docValuesUpdate) {
            result = primary.applyDocValuesUpdateOnPrimary(
                docValuesUpdate.documentVersion(),
                docValuesUpdate.id(),
                docValuesUpdate.updates(),
                docValuesUpdate.ifSeqNo(),
                docValuesUpdate.ifPrimaryTerm()
            );
            if (result.getResultType() == Engine.Result.Type.SUCCESS) {
                // An in-place update advances the document's effective seq_no/term. Record them on the request (before it is replicated)
                // so the replica applies the delta at the same identity the primary assigned.
                docValuesUpdate.operationSeqNo(result.getSeqNo(), result.getTerm());
            }
        } else if (isDelete) {
            final DeleteRequest request = context.getRequestToExecute();
            result = primary.applyDeleteOperationOnPrimary(
                version,
                request.id(),
                request.routing(),
                request.versionType(),
                request.ifSeqNo(),
                request.ifPrimaryTerm()
            );
        } else {
            final IndexRequest request = context.getRequestToExecute();

            XContentMeteringParserDecorator meteringParserDecorator = documentParsingProvider.newMeteringParserDecorator();
            final SourceToParse sourceToParse = sourceToParse(
                request,
                context.getBulkShardRequest().getBulkShardBatch(),
                request.getDynamicTemplates(),
                request.getDynamicTemplateParams(),
                request.getIncludeSourceOnError(),
                meteringParserDecorator
            );
            result = primary.applyIndexOperationOnPrimary(
                version,
                request.versionType(),
                sourceToParse,
                request.ifSeqNo(),
                request.ifPrimaryTerm(),
                request.getAutoGeneratedTimestamp(),
                request.isRetry()
            );
            if (result.getResultType() == Engine.Result.Type.MAPPING_UPDATE_REQUIRED) {
                return handleMappingUpdateRequired(
                    context,
                    mappingUpdater,
                    waitForMappingUpdate,
                    itemDoneListener,
                    executor,
                    primary,
                    result,
                    version,
                    updateResult
                );
            }
        }
        onComplete(result, context, updateResult);
        return true;
    }

    private static boolean handleMappingUpdateRequired(
        BulkPrimaryExecutionContext context,
        MappingUpdatePerformer mappingUpdater,
        ObjLongConsumer<ActionListener<Void>> waitForMappingUpdate,
        ActionListener<Void> itemDoneListener,
        Executor writeExecutor,
        IndexShard primary,
        Engine.Result result,
        long version,
        UpdateHelper.Result updateResult
    ) {
        final var mapperService = primary.mapperService();
        final long initialMappingVersion = mapperService.mappingVersion();
        final String resultId = result.getId();
        try {
            // every decision about the update is made from the same snapshot of the mappings
            final DocumentMapper existing = mapperService.documentMapper();
            final MappingLookup mappings = existing == null ? MappingLookup.EMPTY : existing.mappers();
            if (result.getRequiredDynamicMappingUpdate().isStaleUpdate(mappings)) {
                context.resetForNoopMappingUpdateRetry(mappings);
                return true;
            }
            if (existing != null && mapperService.validateDynamicMappingUpdate(existing, result.getRequiredMappingUpdate())) {
                context.resetForNoopMappingUpdateRetry(mappings);
                return true;
            }
        } catch (Exception e) {
            logger.info(() -> format("%s mapping update rejected by primary", primary.shardId()), e);
            assert resultId != null;
            onComplete(exceptionToResult(e, primary, false, version, resultId), context, updateResult);
            return true;
        }

        final CompressedXContent ownMappingUpdate = result.getRequiredMappingUpdate();
        final CompressedXContent mappingUpdate = context.shouldLookAheadForMappingUpdates()
            ? withFollowingMappingUpdates(context, mapperService, ownMappingUpdate)
            : ownMappingUpdate;
        final ActionListener<Void> mappingUpdateListener = new ActionListener<>() {
            @Override
            public void onResponse(Void v) {
                mapperService.onDynamicMappingUpdateAccepted();
                context.markAsRequiringMappingUpdate();
                waitForMappingUpdate.accept(ActionListener.runAfter(new ActionListener<>() {
                    @Override
                    public void onResponse(Void v) {
                        assert context.requiresWaitingForMappingUpdate();
                        context.resetForMappingUpdateRetry();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        if (e instanceof MappingUpdateTimeoutException) {
                            // The master accepted the update without the mapping version changing. It is
                            // possible that this is due to the DocumentParser incorrectly sending an update
                            // when it should have marked it as a no-op, so we log it for later inspection.
                            logger.warn(
                                () -> format(
                                    "%s timed out waiting for the mapping version to change after the master accepted "
                                        + "a dynamic mapping update: %s",
                                    primary.shardId(),
                                    mappingUpdate
                                )
                            );
                            // The item fails with a plain MapperException, as it always has: a subclass that is
                            // not registered for the transport is sent as a NotSerializableExceptionWrapper.
                            e = new MapperException(e.getMessage());
                        }
                        context.failOnMappingUpdate(e);
                    }
                }, () -> itemDoneListener.onResponse(null)), initialMappingVersion);
            }

            @Override
            public void onFailure(Exception e) {
                if (isRejectedMappingUpdate(e)) {
                    mapperService.onDynamicMappingUpdateRejected();
                }
                onComplete(exceptionToResult(e, primary, false, version, resultId), context, updateResult);
                // Requesting mapping update failed, so we don't have to wait for a cluster state update
                assert context.isInitial();
                itemDoneListener.onResponse(null);
            }
        };
        if (mappingUpdate == ownMappingUpdate) {
            mappingUpdater.updateMappings(ownMappingUpdate, primary.shardId(), mappingUpdateListener);
        } else {
            // the operation only fails because of the fields of the other operations if its own update fails too
            mappingUpdater.updateMappings(mappingUpdate, primary.shardId(), mappingUpdateListener.delegateResponse((l, e) -> {
                if (isRejectedMappingUpdate(e)) {
                    // Here, we are on the thread that handles the response of the master, which releases the
                    // inflight mapping-update permits, so updating the mapping here that acquires an inflight mapping-update permit
                    // can deadlock. Because of this, we send the update from the write pool instead.
                    writeExecutor.execute(
                        ActionRunnable.wrap(
                            l,
                            retryListener -> mappingUpdater.updateMappings(ownMappingUpdate, primary.shardId(), retryListener)
                        )
                    );
                } else {
                    l.onFailure(e);
                }
            }));
        }
        return false;
    }

    /**
     * Marks the failure of the wait for a mapping update that the master has accepted. It only
     * tells the primary that it timed out, so that it can say so in its log. It is never sent
     * anywhere: the item that fails because of it gets a plain {@link MapperException}.
     * <p>
     * It is deliberately not an {@code ElasticsearchException}. Those have to be registered for the
     * transport, and this one never leaves the primary.
     */
    static final class MappingUpdateTimeoutException extends RuntimeException {
        MappingUpdateTimeoutException() {
            super("timed out while waiting for a dynamic mapping update");
        }
    }

    /**
     * Returns true if a mapping update failed because the mappings can't take it, as opposed to a failure to reach the master or to
     * publish the update.
     */
    private static boolean isRejectedMappingUpdate(Exception e) {
        final Throwable cause = ExceptionsHelper.unwrapCause(e);
        return cause instanceof IllegalArgumentException || cause instanceof MapperException;
    }

    /**
     * Combines the dynamic mapping update of the current operation with the ones of the index operations that follow it. These
     * are parsed to find their update and are indexed when their turn comes.
     * <p>
     * The look-ahead stops at the first operation that is not an index operation, that fails to parse, or whose update can't be
     * combined with the previous ones, so that mappings are updated in the order of the operations.
     * <p>
     * Returns the update of the current operation alone if the combined update can't be applied to the mappings, or if one of the
     * combined operations can't be indexed with the resulting mappings.
     */
    static CompressedXContent withFollowingMappingUpdates(
        BulkPrimaryExecutionContext context,
        MapperService mapperService,
        CompressedXContent mappingUpdate
    ) {
        final DocumentMapper documentMapper = mapperService.documentMapper();
        if (documentMapper == null) {
            return mappingUpdate;
        }
        try {
            final DynamicMappingUpdateMerger merger = mapperService.dynamicMappingUpdateMerger(mappingUpdate);
            final List<IndexRequest> combined = new ArrayList<>();
            context.lookAheadForMappingUpdates(request -> {
                if (merger.hasCapacity() == false) {
                    return false;
                }
                final CompressedXContent followingUpdate;
                try {
                    followingUpdate = parseForMappingUpdate(context, documentMapper, request);
                } catch (Exception e) {
                    return false;
                }
                if (followingUpdate == null) {
                    return true;
                }
                if (merger.add(followingUpdate)) {
                    combined.add(request);
                    return true;
                }
                return false;
            });
            if (combined.isEmpty()) {
                return mappingUpdate;
            }
            final CompressedXContent combinedUpdate = merger.merged();
            final DocumentMapper updatedDocumentMapper = mapperService.previewDynamicMappingUpdate(combinedUpdate);
            for (IndexRequest request : combined) {
                if (parseForMappingUpdate(context, updatedDocumentMapper, request) != null) {
                    return mappingUpdate;
                }
            }
            return combinedUpdate;
        } catch (Exception e) {
            logger.debug(() -> format("%s failed to combine the mapping updates of several operations", context.getPrimary().shardId()), e);
            return mappingUpdate;
        }
    }

    /**
     * Parses the document of an index request without indexing it, and returns the dynamic mapping update that it requires.
     */
    private static CompressedXContent parseForMappingUpdate(
        BulkPrimaryExecutionContext context,
        DocumentMapper documentMapper,
        IndexRequest request
    ) {
        final SourceToParse source = sourceToParse(
            request,
            context.getBulkShardRequest().getBulkShardBatch(),
            request.getDynamicTemplates(),
            request.getDynamicTemplateParams(),
            request.getIncludeSourceOnError(),
            // documents are metered when they are indexed
            XContentMeteringParserDecorator.NOOP
        );
        final CompressedXContent update = documentMapper.parse(source).dynamicMappingsUpdate();
        // a document whose content type can't be detected is rejected when its turn comes, so its fields must not be mapped ahead of it
        IndexShard.ensureSourceContentTypeIsDetectable(source.source());
        return update;
    }

    private static Engine.Result exceptionToResult(Exception e, IndexShard primary, boolean isDelete, long version, String id) {
        assert id != null;
        return isDelete ? primary.getFailedDeleteResult(e, version, id) : primary.getFailedIndexResult(e, version, id);
    }

    private static void onComplete(Engine.Result r, BulkPrimaryExecutionContext context, UpdateHelper.Result updateResult) {

        context.markOperationAsExecuted(r);
        final DocWriteRequest<?> docWriteRequest = context.getCurrent();
        final DocWriteRequest.OpType opType = docWriteRequest.opType();
        final boolean isUpdate = opType == DocWriteRequest.OpType.UPDATE;
        final BulkItemResponse executionResult = context.getExecutionResult();
        final boolean isFailed = executionResult.isFailed();
        if (isUpdate
            && isFailed
            && isConflictException(executionResult.getFailure().getCause())
            && context.getUpdateRetryCounter() < ((UpdateRequest) docWriteRequest).retryOnConflict()) {
            context.resetForUpdateRetry();
            return;
        }
        final BulkItemResponse response;
        if (isUpdate) {
            assert context.getPrimary().mapperService() != null;
            final MappingLookup mappingLookup = context.getPrimary().mapperService().mappingLookup();
            assert mappingLookup != null;

            response = processUpdateResponse(
                (UpdateRequest) docWriteRequest,
                context.getConcreteIndex(),
                mappingLookup,
                executionResult,
                updateResult
            );
        } else {
            if (isFailed) {
                final Exception failure = executionResult.getFailure().getCause();
                Level level;
                if (TransportShardBulkAction.isConflictException(failure)) {
                    level = Level.TRACE;
                } else {
                    level = Level.DEBUG;
                }
                logger.log(
                    level,
                    () -> Strings.format(
                        "%s failed to execute bulk item (%s) %s",
                        context.getPrimary().shardId(),
                        opType.getLowercase(),
                        docWriteRequest
                    ),
                    failure
                );

            }
            response = executionResult;
        }

        context.markAsCompleted(response);
        assert context.isInitial();
    }

    private static boolean isConflictException(final Exception e) {
        return ExceptionsHelper.unwrapCause(e) instanceof VersionConflictEngineException;
    }

    /**
     * Creates a new bulk item result from the given requests and result of performing the update operation on the shard.
     */
    private static BulkItemResponse processUpdateResponse(
        final UpdateRequest updateRequest,
        final String concreteIndex,
        final MappingLookup mappingLookup,
        BulkItemResponse operationResponse,
        final UpdateHelper.Result translate
    ) {
        final BulkItemResponse response;
        if (operationResponse.isFailed()) {
            response = BulkItemResponse.failure(
                operationResponse.getItemId(),
                DocWriteRequest.OpType.UPDATE,
                operationResponse.getFailure()
            );
        } else {
            final DocWriteResponse.Result translatedResult = translate.getResponseResult();
            final UpdateResponse updateResponse;
            if (translatedResult == DocWriteResponse.Result.CREATED || translatedResult == DocWriteResponse.Result.UPDATED) {
                // The realized action is an IndexRequest for a normal update or upsert, or a DocValuesUpdateRequest for an in-place
                // doc-values update.
                final IndexResponse indexResponse = operationResponse.getResponse();
                // For an in-place doc-values update the IndexResponse carries the operation's advanced seq_no and primary term and the
                // document's unchanged version, which together are its identity after the update. Report them directly so a follow-up
                // if_seq_no matches the current document.
                updateResponse = new UpdateResponse(
                    indexResponse.getShardInfo(),
                    indexResponse.getShardId(),
                    indexResponse.getId(),
                    indexResponse.getSeqNo(),
                    indexResponse.getPrimaryTerm(),
                    indexResponse.getVersion(),
                    indexResponse.getResult()
                );

                if (updateRequest.fetchSource() != null && updateRequest.fetchSource().fetchSource()) {
                    final Map<String, Object> sourceAsMap;
                    final XContentType sourceContentType;
                    final BytesReference sourceAsBytes;
                    if (translate.action() instanceof DocValuesUpdateRequest) {
                        // An in-place doc-values update has no IndexRequest source to read back; the merged source is on the translate
                        // result.
                        sourceAsMap = translate.updatedSourceAsMap();
                        sourceContentType = translate.updateSourceContentType();
                        sourceAsBytes = null;
                    } else {
                        // A normal update or upsert realizes as an IndexRequest whose source is the document to return.
                        final IndexRequest updateIndexRequest = translate.action();
                        sourceAsBytes = updateIndexRequest.source();
                        final Tuple<XContentType, Map<String, Object>> sourceAndContent = XContentHelper.convertToMap(
                            sourceAsBytes,
                            true,
                            updateIndexRequest.getContentType()
                        );
                        sourceAsMap = sourceAndContent.v2();
                        sourceContentType = sourceAndContent.v1();
                    }
                    updateResponse.setGetResult(
                        UpdateHelper.extractGetResult(
                            updateRequest,
                            concreteIndex,
                            mappingLookup,
                            indexResponse.getSeqNo(),
                            indexResponse.getPrimaryTerm(),
                            indexResponse.getVersion(),
                            sourceAsMap,
                            sourceContentType,
                            sourceAsBytes
                        )
                    );
                }
            } else if (translatedResult == DocWriteResponse.Result.DELETED) {
                final DeleteResponse deleteResponse = operationResponse.getResponse();
                updateResponse = new UpdateResponse(
                    deleteResponse.getShardInfo(),
                    deleteResponse.getShardId(),
                    deleteResponse.getId(),
                    deleteResponse.getSeqNo(),
                    deleteResponse.getPrimaryTerm(),
                    deleteResponse.getVersion(),
                    deleteResponse.getResult()
                );

                final GetResult getResult = UpdateHelper.extractGetResult(
                    updateRequest,
                    concreteIndex,
                    mappingLookup,
                    deleteResponse.getSeqNo(),
                    deleteResponse.getPrimaryTerm(),
                    deleteResponse.getVersion(),
                    translate.updatedSourceAsMap(),
                    translate.updateSourceContentType(),
                    null
                );

                updateResponse.setGetResult(getResult);
            } else {
                throw new IllegalArgumentException("unknown operation type: " + translatedResult);
            }
            response = BulkItemResponse.success(operationResponse.getItemId(), DocWriteRequest.OpType.UPDATE, updateResponse);
        }
        return response;
    }

    @Override
    protected void shardOperationOnReplica(BulkShardRequest request, IndexShard replica, ActionListener<ReplicaResult> outerListener) {
        var listener = ActionListener.releaseBefore(
            indexingPressure.trackReplicaOperationExpansion(getMaxOperationMemoryOverhead(request), force(request)),
            outerListener
        );
        ActionListener.completeWith(listener, () -> {
            final long startBulkTime = System.nanoTime();
            final Translog.Location location;
            if (shardBatchIndexer.canUseBatchIndexing(request, replica.indexSettings())) {
                ShardBatchIndexer.ReplicaBatchResult batchResult = shardBatchIndexer.performBatchIndexOnReplica(
                    request.items(),
                    request.getBulkShardBatch().getBatch(),
                    replica
                );
                if (batchResult.processedItems() < request.items().length) {
                    // Fall through to the sequential path for the remaining items. Their sources stay batch rows and
                    // are parsed in place by performOpOnReplica, see sourceToParse(IndexRequest, ...).
                    location = performOnReplica(request, replica, batchResult.processedItems(), batchResult.location());
                } else {
                    location = batchResult.location();
                }
            } else {
                location = performOnReplica(request, replica);
            }
            replica.getBulkOperationListener().afterBulk(request.totalSizeInBytes(), System.nanoTime() - startBulkTime);
            return new WriteReplicaResult<>(request, location, null, replica, logger);
        });
    }

    // visible for testing
    public static long getMaxOperationMemoryOverhead(BulkShardRequest request) {
        return request.maxOperationSizeInBytes() * MAX_EXPANDED_OPERATION_MEMORY_OVERHEAD_FACTOR;
    }

    @Override
    protected long replicaOperationSize(BulkShardRequest request) {
        return request.ramBytesUsed();
    }

    @Override
    protected int replicaOperationCount(BulkShardRequest request) {
        return request.items().length;
    }

    public static Translog.Location performOnReplica(BulkShardRequest request, IndexShard replica) throws Exception {
        return performOnReplica(request, replica, 0, null);
    }

    static Translog.Location performOnReplica(
        BulkShardRequest request,
        IndexShard replica,
        int startIndex,
        @Nullable Translog.Location existingLocation
    ) throws Exception {
        Translog.Location location = existingLocation;
        for (int i = startIndex; i < request.items().length; i++) {
            final BulkItemRequest item = request.items()[i];
            final BulkItemResponse response = item.getPrimaryResponse();
            final Engine.Result operationResult;
            if (item.getPrimaryResponse().isFailed()) {
                if (response.getFailure().getSeqNo() == SequenceNumbers.UNASSIGNED_SEQ_NO) {
                    continue; // ignore replication as we didn't generate a sequence number for this request.
                }

                final long primaryTerm;
                if (response.getFailure().getTerm() == SequenceNumbers.UNASSIGNED_PRIMARY_TERM) {
                    // primary is on older version, just take the current primary term
                    primaryTerm = replica.getOperationPrimaryTerm();
                } else {
                    primaryTerm = response.getFailure().getTerm();
                }
                operationResult = replica.markSeqNoAsNoop(
                    response.getFailure().getSeqNo(),
                    primaryTerm,
                    response.getFailure().getMessage()
                );
            } else {
                if (response.getResponse().getResult() == DocWriteResponse.Result.NOOP) {
                    continue; // ignore replication as it's a noop
                }
                assert response.getResponse().getSeqNo() != SequenceNumbers.UNASSIGNED_SEQ_NO;
                operationResult = performOpOnReplica(response.getResponse(), item.request(), request.getBulkShardBatch(), replica);
            }
            assert operationResult != null : "operation result must never be null when primary response has no failure";
            location = syncOperationResultOrThrow(operationResult, location);
        }
        return location;
    }

    private static Engine.Result performOpOnReplica(
        DocWriteResponse primaryResponse,
        DocWriteRequest<?> docWriteRequest,
        @Nullable BulkShardBatch shardBatch,
        IndexShard replica
    ) throws Exception {
        final Engine.Result result;
        // A DocValuesUpdateRequest reports OpType.INDEX but must be replayed through the in-place doc-values path, so it is dispatched by
        // type here rather than through the op-type switch.
        if (docWriteRequest instanceof DocValuesUpdateRequest docValuesUpdate) {
            // Replay at the operation's own seq_no/term (carried on the request): an in-place update applies at the advanced identity the
            // primary assigned, not a freshly generated one.
            return replica.applyDocValuesUpdateOnReplica(
                docValuesUpdate.operationSeqNo(),
                docValuesUpdate.operationPrimaryTerm(),
                primaryResponse.getVersion(),
                docValuesUpdate.id(),
                docValuesUpdate.updates(),
                docValuesUpdate.ifSeqNo(),
                docValuesUpdate.ifPrimaryTerm()
            );
        }
        switch (docWriteRequest.opType()) {
            case CREATE, INDEX -> {
                final IndexRequest indexRequest = (IndexRequest) docWriteRequest;
                final SourceToParse sourceToParse = replicaSourceToParse(indexRequest, shardBatch);
                result = replica.applyIndexOperationOnReplica(
                    primaryResponse.getSeqNo(),
                    primaryResponse.getPrimaryTerm(),
                    primaryResponse.getVersion(),
                    indexRequest.getAutoGeneratedTimestamp(),
                    indexRequest.isRetry(),
                    sourceToParse
                );
            }
            case DELETE -> {
                DeleteRequest deleteRequest = (DeleteRequest) docWriteRequest;
                result = replica.applyDeleteOperationOnReplica(
                    primaryResponse.getSeqNo(),
                    primaryResponse.getPrimaryTerm(),
                    primaryResponse.getVersion(),
                    deleteRequest.id(),
                    deleteRequest.routing()
                );
            }
            default -> {
                assert false : "Unexpected request operation type on replica: " + docWriteRequest + ";primary result: " + primaryResponse;
                throw new IllegalStateException("Unexpected request operation type on replica: " + docWriteRequest.opType().getLowercase());
            }
        }
        if (result.getResultType() == Engine.Result.Type.MAPPING_UPDATE_REQUIRED) {
            // Even though the primary waits on all nodes to ack the mapping changes to the master
            // (see MappingUpdatedAction.updateMappingOnMaster) we still need to protect against missing mappings
            // and wait for them. The reason is concurrent requests. Request r1 which has new field f triggers a
            // mapping update. Assume that that update is first applied on the primary, and only later on the replica
            // (it’s happening concurrently). Request r2, which now arrives on the primary and which also has the new
            // field f might see the updated mapping (on the primary), and will therefore proceed to be replicated
            // to the replica. When it arrives on the replica, there’s no guarantee that the replica has already
            // applied the new mapping, so there is no other option than to wait.
            throw new TransportReplicationAction.RetryOnReplicaException(
                replica.shardId(),
                "Mappings are not available on the replica yet, triggered update: " + result.getRequiredMappingUpdate()
            );
        }
        return result;
    }

    static SourceToParse replicaSourceToParse(IndexRequest indexRequest, @Nullable BulkShardBatch shardBatch) {
        return sourceToParse(indexRequest, shardBatch, Map.of(), Map.of(), true, XContentMeteringParserDecorator.NOOP);
    }

    /**
     * Builds the {@link SourceToParse} for an index request on the sequential (per-document) path.
     * Rows are parsed in place instead of being re-serialized to x-content first.
     */
    static SourceToParse sourceToParse(
        IndexRequest request,
        @Nullable BulkShardBatch shardBatch,
        Map<String, String> dynamicTemplates,
        Map<String, Map<String, String>> dynamicTemplateParams,
        boolean includeSourceOnError,
        XContentMeteringParserDecorator meteringParserDecorator
    ) {
        final IndexSource indexSource = request.indexSource();
        if (indexSource.hasSourceRow()) {
            assert shardBatch != null : "item refers to batch row [" + indexSource.rowIndex() + "] but the request has no batch";
            return new SourceToParse(
                request.id(),
                new RowSource(shardBatch.schemaTree(), shardBatch.getBatch().row(indexSource.rowIndex()), request.getContentType()),
                request.routing(),
                dynamicTemplates,
                dynamicTemplateParams,
                meteringParserDecorator,
                request.tsid()
            );
        }
        // If the source is inline bytes rather than batch row, parse as before
        return new SourceToParse(
            request.id(),
            new BytesSource(request.source(), request.getContentType(), includeSourceOnError),
            request.routing(),
            dynamicTemplates,
            dynamicTemplateParams,
            meteringParserDecorator,
            request.tsid()
        );
    }
}
