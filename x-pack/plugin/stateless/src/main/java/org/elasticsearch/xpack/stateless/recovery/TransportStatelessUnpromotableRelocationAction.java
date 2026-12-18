/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexCommit;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionResponse.Empty;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.engine.Engine.Searcher;
import org.elasticsearch.index.engine.Engine.SearcherSupplier;
import org.elasticsearch.index.engine.NoOpEngine;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.PeerRecoveryTargetService;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.internal.PitReaderContext;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.stateless.StatelessComponents;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.stream.Collectors.toUnmodifiableMap;
import static org.elasticsearch.common.Strings.format;
import static org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction.TYPE;
import static org.elasticsearch.search.SearchService.PIT_RELOCATION_ENABLED;

public class TransportStatelessUnpromotableRelocationAction extends TransportAction<
    StatelessUnpromotableRelocationAction.Request,
    ActionResponse.Empty> {

    static final String START_HANDOFF_ACTION_NAME = TYPE.name() + "/start_handoff";
    public static final Setting<TimeValue> START_HANDOFF_CLUSTER_STATE_CONVERGENCE_TIMEOUT_SETTING = Setting.timeSetting(
        "stateless.cluster.unpromotable_relocation.start_handoff_cluster_state_convergence_timeout",
        TimeValue.timeValueSeconds(30),
        Setting.Property.NodeScope
    );
    public static final Setting<TimeValue> START_HANDOFF_REQUEST_TIMEOUT_SETTING = Setting.timeSetting(
        "stateless.cluster.unpromotable_relocation.start_handoff_request_timeout",
        TimeValue.timeValueSeconds(30),
        Setting.Property.NodeScope
    );
    private static final RelocationHandoffResponse EMPTY_RESPONSE = new RelocationHandoffResponse(
        new PITHandoffResponse(Collections.emptyList())
    );

    private final TransportService transportService;
    private final ClusterService clusterService;
    private final IndicesService indicesService;
    private final PeerRecoveryTargetService peerRecoveryTargetService;
    private final Executor recoveryExecutor;
    private final ThreadContext threadContext;
    private final ProjectResolver projectResolver;
    private final TimeValue clusterStateConvergenceTimeout;
    private final TimeValue startHandoffRequestTimeout;
    private final SearchService searchService;
    private final PITRelocationService pitRelocationService;
    private final ObjectStoreService objectStoreService;
    private final PitRelocationMetrics pitRelocationMetrics;
    private final SharedBlobCacheWarmingService warmingService;

    private static final Logger logger = LogManager.getLogger(TransportStatelessUnpromotableRelocationAction.class);

    @Inject
    public TransportStatelessUnpromotableRelocationAction(
        TransportService transportService,
        ClusterService clusterService,
        ActionFilters actionFilters,
        IndicesService indicesService,
        PeerRecoveryTargetService peerRecoveryTargetService,
        ProjectResolver projectResolver,
        SearchService searchService,
        PITRelocationService pitRelocationService,
        StatelessComponents statelessComponents,
        PitRelocationMetrics pitRelocationMetrics,
        SharedBlobCacheWarmingService warmingService
    ) {
        super(TYPE.name(), actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.transportService = transportService;
        this.clusterService = clusterService;
        this.indicesService = indicesService;
        this.searchService = searchService;
        this.pitRelocationService = pitRelocationService;
        this.peerRecoveryTargetService = peerRecoveryTargetService;
        this.objectStoreService = statelessComponents.getObjectStoreService();
        this.pitRelocationMetrics = pitRelocationMetrics;
        this.warmingService = warmingService;
        var threadPool = transportService.getThreadPool();
        this.recoveryExecutor = threadPool.generic();
        this.threadContext = threadPool.getThreadContext();
        this.projectResolver = projectResolver;
        var settings = clusterService.getSettings();
        this.clusterStateConvergenceTimeout = START_HANDOFF_CLUSTER_STATE_CONVERGENCE_TIMEOUT_SETTING.get(settings);
        this.startHandoffRequestTimeout = START_HANDOFF_REQUEST_TIMEOUT_SETTING.get(settings);

        transportService.registerRequestHandler(
            START_HANDOFF_ACTION_NAME,
            recoveryExecutor,
            false,
            false,
            StartHandoffRequest::new,
            (request, channel, task) -> handleStartHandoff(request, new ChannelActionListener<>(channel))
        );
        this.pitRelocationService.setActiveReaderContextProvider(searchService::getActivePITContexts);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(
                PIT_RELOCATION_ENABLED,
                pitRelocationEnabled -> this.pitRelocationService.setPitRelocationEnabled(pitRelocationEnabled)
            );
    }

    @Override
    protected void doExecute(
        Task task,
        StatelessUnpromotableRelocationAction.Request request,
        ActionListener<ActionResponse.Empty> listener
    ) {
        try (var recoveryRef = peerRecoveryTargetService.getRecoveryRef(request.getRecoveryId(), request.getShardId())) {
            final var indexService = indicesService.indexServiceSafe(request.getShardId().getIndex());
            final var indexShard = indexService.getShard(request.getShardId().id());
            final var recoveryTarget = recoveryRef.target();
            final var recoveryState = recoveryTarget.state();

            assert indexShard.indexSettings().getIndexMetadata().isSearchableSnapshot() == false;

            SubscribableListener.<Void>newForked(l -> {
                indexShard.ensureRecoveryNotCancelled();
                indexShard.preRecovery(l);
            }).andThenApply(unused -> {
                logger.trace("{} preparing unpromotable shard for recovery", recoveryTarget.shardId());
                // Must stay after preRecovery, which waits on warming: once the wait ends because the recovery was cancelled,
                // SearchBlobByteRangeWarmer and ShardWarmer stop warming early, so without this check the shard would go on to start with
                // a partially warmed cache.
                indexShard.ensureRecoveryNotCancelled();
                indexShard.prepareForIndexRecovery();
                // Skip unnecessary intermediate stages
                recoveryState.setStage(RecoveryState.Stage.VERIFY_INDEX);
                recoveryState.setStage(RecoveryState.Stage.TRANSLOG);
                // By design, if opening the engine or another step here fails before awaitSearchRecoveryOfflineWarming, we do not
                // explicitly abort offline warming: recovery failure closes the shard which is detected by the warmer.
                indexShard.openEngineAndSkipTranslogRecovery();
                recoveryState.getIndex().setFileDetailsComplete();
                recoveryState.setStage(RecoveryState.Stage.FINALIZE);
                if (warmingService.isOpenEngineDuringWarmingEnabled()) {
                    // Notify the listeners early. The call is idempotent, so no need to coordinate with other downstream callers.
                    indexShard.notifyEngineOpenedForUnpromotableRecovery();
                    logger.info(
                        "{} opened search engine early during offline warming (openEngineDuringWarming=[true])",
                        indexShard.shardId()
                    );
                }
                return null;
            }).<Void>andThen(l -> warmingService.awaitSearchRecoveryOfflineWarming(indexShard, l)).andThenApply(unused -> {
                // Must stay after awaiting offline warming (same reason as after preRecovery above).
                indexShard.ensureRecoveryNotCancelled();
                // Keep this after the initial cache warming, so we are more likely to hit warm data.
                enableReshardReaderWarming(indexShard);
                return null;
            })
                .<RelocationHandoffResponse>andThen(l -> maybeSendStartHandoffRequest(indexShard, task, request, l))
                .<Void>andThen((l, response) -> handlePitHandoffResponse(indexShard, response.pitHandoffResponse, l))
                .andThenApply(unused -> Empty.INSTANCE)
                .addListener(listener);
        }
    }

    private static void enableReshardReaderWarming(IndexShard indexShard) {
        indexShard.withEngine(engine -> {
            switch (engine) {
                case SearchEngine searchEngine -> searchEngine.enableReshardReaderWarming();
                case NoOpEngine ignored -> {
                }
                default -> throw new AssertionError("unexpected engine type: " + engine);
            }
            return null;
        });
    }

    private void maybeSendStartHandoffRequest(
        IndexShard indexShard,
        Task task,
        StatelessUnpromotableRelocationAction.Request request,
        ActionListener<RelocationHandoffResponse> listener
    ) {
        final var relocatingNodeId = indexShard.routingEntry().relocatingNodeId();
        final var nodes = clusterService.state().nodes();
        if (relocatingNodeId != null && nodes.nodeExists(relocatingNodeId)) {
            var relocatingNode = nodes.get(relocatingNodeId);
            sendStartHandoffRequest(task, request, relocatingNode, listener.delegateResponse((l, e) -> {
                // Ensure recovery process continues even if handoff fails
                logger.warn(format("%s failed to send start handoff request", request.getShardId()), e);
                listener.onResponse(EMPTY_RESPONSE);
            }));
        } else {
            // no shard relocation in progress, just return empty response
            listener.onResponse(EMPTY_RESPONSE);
        }
    }

    private void sendStartHandoffRequest(
        Task task,
        StatelessUnpromotableRelocationAction.Request request,
        DiscoveryNode relocatingNode,
        ActionListener<RelocationHandoffResponse> listener
    ) {
        logger.debug("sending start handoff request from [{}]", clusterService.localNode().getName());
        transportService.sendChildRequest(
            relocatingNode,
            START_HANDOFF_ACTION_NAME,
            new StartHandoffRequest(request.getShardId(), request.getTargetAllocationId(), request.getClusterStateVersion()),
            task,
            TransportRequestOptions.timeout(startHandoffRequestTimeout),
            new ActionListenerResponseHandler<>(listener, RelocationHandoffResponse::new, recoveryExecutor)
        );
    }

    private void handlePitHandoffResponse(IndexShard indexShard, PITHandoffResponse response, ActionListener<Void> listener) {
        if (searchService.isPitRelocationEnabled() == false) {
            listener.onResponse(null);
            return;
        }
        pitRelocationMetrics.recordTargetResponseReceived();
        if (response.getOpenPITContextInfos().isEmpty()) {
            logger.debug("handling empty PITHandoffResponse for shard {}", indexShard.shardId());
            listener.onResponse(null);
            return;
        } else {
            logger.debug(
                "handling PITHandoffResponse for shard {}. {} open PIT infos: {}",
                indexShard.shardId(),
                response.getOpenPITContextInfos().size(),
                response.getOpenPITContextInfos()
            );
        }
        try (var refs = new RefCountingListener(listener)) {
            for (OpenPITContextInfo pitContextInfo : response.getOpenPITContextInfos()) {
                pitRelocationMetrics.recordTargetContextHandled();
                openPitAsync(indexShard, pitContextInfo, refs.acquire());
            }
        }
    }

    private void openPitAsync(IndexShard indexShard, OpenPITContextInfo pitContextInfo, ActionListener<Void> listener) {
        ShardId shardId = indexShard.shardId();
        try {
            final IndexService indexService = indicesService.indexServiceSafe(shardId.getIndex());
            final IndexShard shard = indexService.getShard(shardId.id());
            shard.withEngine(engine -> {
                if (engine instanceof SearchEngine == false) {
                    throw new IllegalStateException("Expected SearchEngine but got: " + engine.getClass());
                }
                final String segmentsFileName = pitContextInfo.segmentsFileName;
                Map<String, BlobFileRanges> metadata = pitContextInfo.metadata();

                // we need to acquire the searcher for the exact commit point that the PIT was opened against
                // the engine does this asynchronously because we need to synchronize with ongoing commit updates
                ((SearchEngine) engine).acquireSearcherForCommit(
                    segmentsFileName,
                    metadata,
                    indexShard::wrapSearcher,
                    // pitContextInfo.reshardingState() can't be null, see serialization logic.
                    pitContextInfo.reshardingState().indexReshardingMetadata,
                    pitContextInfo.reshardingState().splitShardCountSummary,
                    new ActionListener<>() {
                        @Override
                        public void onResponse(SearcherSupplier searcherSupplier) {
                            IndexShardState shardState = shard.state();
                            Runnable readerContextCreation = () -> {
                                ReaderContext newReaderContext = searchService.createAndPutRelocatedPitContext(
                                    pitContextInfo.contextId.getSearchContextId(),
                                    indexService,
                                    indexShard,
                                    searcherSupplier,
                                    pitContextInfo.keepAlive(),
                                    pitContextInfo.reshardingState.indexReshardingMetadata(),
                                    pitContextInfo.reshardingState.splitShardCountSummary
                                );
                                assert newReaderContext != null;
                                logger.debug("adding relocated ReaderContext with id: [{}]", newReaderContext.id());
                                pitRelocationMetrics.recordTargetReaderContextCreated();
                            };
                            assert (shardState.equals(IndexShardState.STARTED) == false
                                && shardState.equals(IndexShardState.POST_RECOVERY) == false)
                                : "relocating pit but shard is already in shard state: " + shardState;
                            logger.debug("delaying ReaderContext creation because shard [{}] state is [{}]:", shardId, shardState);
                            // If the shard is already closed, we don't need to create a new reader context.
                            // The SearchEngine would take care of closing the reader.
                            if (shardState.equals(IndexShardState.CLOSED) == false) {
                                pitRelocationService.addRelocatingContext(shardId, readerContextCreation);
                            }
                            listener.onResponse(null);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            // Not recreating the reader context after a PIT relocation handoff is not fatal: the recovery still
                            // succeeds and the PIT is reconstructed lazily on a later search. When the failure is only due to the
                            // shard being closed/relocated away concurrently (an expected race) log at DEBUG to avoid noise;
                            // anything else is unexpected and stays at WARN.
                            if (TransportActions.isShardNotAvailableException(e)) {
                                logger.debug("Failed to create new readerContext after PIT transfer for shard " + shardId, e);
                            } else {
                                logger.warn("Failed to create new readerContext after PIT transfer for shard " + shardId, e);
                            }
                            // we don't want to fail the whole recovery because of a PIT context relocation issue
                            listener.onResponse(null);
                        }
                    }
                );
                return null;
            });
        } catch (Exception e) {
            if (TransportActions.isShardNotAvailableException(e)) {
                logger.debug("Exception while acquiring searcher after PIT transfer for shard " + shardId, e);
            } else {
                logger.warn("Unexpected exception while acquiring searcher after PIT transfer for shard " + shardId, e);
            }
            // we don't want to fail the whole recovery because of a PIT context relocation issue
            listener.onResponse(null);
        }
    }

    private void handleStartHandoff(StartHandoffRequest request, ActionListener<RelocationHandoffResponse> listener) {
        var state = clusterService.state();
        var observer = new ClusterStateObserver(state, clusterService, clusterStateConvergenceTimeout, logger, threadContext);
        if (state.version() < request.getClusterStateVersion()) {
            observer.waitForNextChange(new ClusterStateObserver.Listener() {
                @Override
                public void onNewClusterState(ClusterState state) {
                    doHandleStartHandoff(request, listener);
                }

                @Override
                public void onClusterServiceClose() {
                    listener.onFailure(new NodeClosedException(clusterService.localNode()));
                }

                @Override
                public void onTimeout(TimeValue timeout) {
                    listener.onFailure(new ElasticsearchException("Cluster state convergence timed out"));
                }
            }, clusterState -> clusterState.version() >= request.getClusterStateVersion());
        } else {
            doHandleStartHandoff(request, listener);
        }
    }

    private void doHandleStartHandoff(StartHandoffRequest request, ActionListener<RelocationHandoffResponse> listener) {
        logger.debug("handling start handoff request for shard [{}]", request.getShardId());
        pitRelocationMetrics.recordSourceHandoff();
        try {
            ShardId shardId = request.getShardId();
            final var indexService = indicesService.indexServiceSafe(shardId.getIndex());
            final var indexShard = indexService.getShard(shardId.id());
            final var shardRouting = indexShard.routingEntry();

            assert shardRouting.isPromotableToPrimary() == false;

            final var targetShardRouting = clusterService.state()
                .routingTable(projectResolver.getProjectId())
                .shardRoutingTable(request.getShardId())
                .getByAllocationId(request.getTargetAllocationId());

            if (targetShardRouting == null || shardRouting.isRelocationSourceOf(targetShardRouting) == false) {
                throw new IllegalStateException(
                    "Invalid relocation state: expected [" + shardRouting + "] to be relocation source of [" + targetShardRouting + "]"
                );
            }

            if (searchService.isPitRelocationEnabled() == false) {
                listener.onResponse(EMPTY_RESPONSE);
                return;
            }

            getOpenPITContextInfos(shardId, listener.map(RelocationHandoffResponse::new));
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    private void getOpenPITContextInfos(ShardId shardId, ActionListener<PITHandoffResponse> listener) {
        List<PitReaderContext> activeContexts = searchService.getActivePITContexts(shardId);
        logger.debug("getting pit context infos for shard {}. Active contexts: {}", shardId, activeContexts.size());
        List<OpenPITContextInfo> pitContextInfos = Collections.synchronizedList(new ArrayList<>(activeContexts.size()));
        AtomicLong warningCounter = new AtomicLong();

        try (var listeners = new RefCountingListener(listener.map(r -> {
            logger.debug("returning {} context infos for shard {}. Warnings: {}", pitContextInfos.size(), shardId, warningCounter.get());
            return new PITHandoffResponse(pitContextInfos);
        }))) {
            for (PitReaderContext context : activeContexts) {
                fetchOpenPitContextInfo(shardId, context, listeners.acquire(r -> r.ifPresent(info -> {
                    pitContextInfos.add(info);
                    pitRelocationMetrics.recordSourceContextCreated();
                })), warningCounter);
            }
        }
    }

    private void fetchOpenPitContextInfo(
        ShardId shardId,
        PitReaderContext context,
        ActionListener<Optional<OpenPITContextInfo>> listener,
        AtomicLong warningCounter
    ) {
        // In case of a failure we want just to ignore this PIT and continue with the relocation process
        listener = listener.delegateResponse((l, e) -> {
            logger.warn(
                "Unexpected exception while fetching Open PIT context info for shard " + shardId + ", context id " + context.id(),
                e
            );
            warningCounter.incrementAndGet();
            l.onResponse(Optional.empty());
        });

        try (Searcher searcher = context.acquireSearcher("pit_handoff")) {
            final DirectoryReader reader = searcher.getDirectoryReader();
            final IndexCommit indexCommit = reader.getIndexCommit();
            final SearchDirectory searchDirectory = SearchDirectory.unwrapDirectory(reader.directory());

            final var luceneCommitPointMetadata = searchDirectory.getBlobFileRangesForFile(indexCommit.getSegmentsFileName());
            assert luceneCommitPointMetadata != null : "commit point [" + indexCommit + "] not found in search directory";
            final var bccTermAndGen = luceneCommitPointMetadata.getBatchedCompoundCommitTermAndGeneration();
            final var bccBlobName = BccBlob.blobNameFromGeneration(bccTermAndGen.generation());
            final var metadataFromSearchDirectory = searchDirectory.getBlobFileRangesForFiles(indexCommit.getFileNames());

            recoveryExecutor.execute(ActionRunnable.wrap(listener, (innerListener) -> {
                final Map<String, BlobFileRanges> metadata;
                if (searchDirectory.isBccUploaded(bccTermAndGen)) {
                    // Fetch the CC header from the object store to get the canonical blob locations.
                    // This is preferred over SearchDirectory#metadata because generational files
                    // are pinned to the first BCC blob that contains them, meaning generational files
                    // from a commit might point towards different BCCs in the SearchDirectory.
                    final var bccIterator = objectStoreService.readBatchedCompoundCommitFromStoreIncrementally(
                        shardId,
                        bccTermAndGen,
                        new BlobMetadata(bccBlobName, luceneCommitPointMetadata.fileOffset())
                    );
                    Map<String, BlobFileRanges> metadataFromStore = null;
                    while (bccIterator.hasNext()) {
                        var statelessCompoundCommit = bccIterator.next();
                        if (statelessCompoundCommit.generation() == indexCommit.getGeneration()) {
                            assert statelessCompoundCommit.commitFiles().keySet().equals(Set.copyOf(indexCommit.getFileNames()))
                                : format(
                                    "CC generation [%d] file set %s does not match index commit file set %s",
                                    statelessCompoundCommit.generation(),
                                    statelessCompoundCommit.commitFiles().keySet(),
                                    indexCommit.getFileNames()
                                );
                            metadataFromStore = overrideBlobFileRangesTimestamp(metadataFromSearchDirectory, statelessCompoundCommit);
                            break;
                        }
                    }
                    if (metadataFromStore == null) {
                        throw new IllegalStateException("commit [" + indexCommit + "] not found in object store");
                    }
                    metadata = metadataFromStore;
                } else {
                    // The BCC has not been uploaded to the object store yet (e.g. the commit was
                    // created by a flush-by-refresh). Fall back to the SearchDirectory's file metadata.
                    logger.debug(
                        () -> format("BCC blob [%s] not yet uploaded for shard [%s], using SearchDirectory metadata", bccBlobName, shardId)
                    );
                    metadata = metadataFromSearchDirectory;
                }
                innerListener.onResponse(
                    Optional.of(
                        new OpenPITContextInfo(
                            shardId,
                            indexCommit.getSegmentsFileName(),
                            context.keepAlive(),
                            new SearchContextIdForNode(null, clusterService.localNode().getId(), context.id()),
                            metadata,
                            new OpenPITReshardingState(context.reshardingMetadata(), context.shardCountSummary())
                        )
                    )
                );
            }));
        } catch (Exception e) {
            logger.warn(
                "Unexpected exception while fetching Open PIT context info for shard " + shardId + ", context id " + context.id(),
                e
            );
            warningCounter.incrementAndGet();
            listener.onResponse(Optional.empty());
        }
    }

    /// Builds the [BlobFileRanges] map for all files in a compound commit, to be handed off to the target node during PIT relocation.
    ///
    /// For each file the method prefers the [BlobFileRanges] already held by the local [SearchDirectory] when its recorded
    /// [BlobLocation] matches the canonical location in the CC. That entry may carry replicated byte ranges that allow the target node
    /// to warm the header and footer of a segment from the first region of the blob, avoiding an extra seek. When the SearchDirectory entry
    /// points to a different location (e.g. a generational file written by an earlier CC in the same BCC), the canonical
    /// location from the CC is used directly, stamped with the CC's own timestamp so the target node can make informed cache-eviction
    /// decisions.
    private static Map<String, BlobFileRanges> overrideBlobFileRangesTimestamp(
        final Map<String, BlobFileRanges> metadataFromSearchDirectory,
        final StatelessCompoundCommit statelessCompoundCommit
    ) {
        final var ccTimestamp = statelessCompoundCommit.getTimestampFieldValueRange();
        return statelessCompoundCommit.commitFiles().entrySet().stream().collect(toUnmodifiableMap(Map.Entry::getKey, e -> {
            final String fileName = e.getKey();
            final BlobLocation fileLocation = e.getValue();
            final BlobFileRanges fileRanges = metadataFromSearchDirectory.get(fileName);
            assert fileRanges != null : "search directory does not track '" + fileName + "' file";
            if (fileRanges.blobLocation().equals(fileLocation)) {
                return fileRanges; // originating CC, preserved in SearchDirectory
            }
            assert StatelessCompoundCommit.isGenerationalFile(fileName)
                : "non-generational file '" + fileName + "' has a different blob location in the SearchDirectory vs the CC";
            return new BlobFileRanges(fileLocation, ccTimestamp);
        }));
    }

    static class RelocationHandoffResponse extends ActionResponse {

        private final PITHandoffResponse pitHandoffResponse;

        RelocationHandoffResponse(PITHandoffResponse pitHandoffResponse) {
            this.pitHandoffResponse = pitHandoffResponse;
        }

        RelocationHandoffResponse(StreamInput in) throws IOException {
            this.pitHandoffResponse = new PITHandoffResponse(in);
        }

        // visible for testing
        List<OpenPITContextInfo> getOpenPITContextInfos() {
            return pitHandoffResponse.getOpenPITContextInfos();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            pitHandoffResponse.writeTo(out);
        }
    }

    static class PITHandoffResponse implements Writeable {

        private final List<OpenPITContextInfo> openPITContextInfos;

        PITHandoffResponse(List<OpenPITContextInfo> infos) {
            this.openPITContextInfos = infos;
        }

        PITHandoffResponse(StreamInput in) throws IOException {
            this.openPITContextInfos = in.readCollectionAsList(OpenPITContextInfo::new);
        }

        public List<OpenPITContextInfo> getOpenPITContextInfos() {
            return openPITContextInfos;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(openPITContextInfos);
        }
    }

    private static final TransportVersion RESHARDING_METADATA_IN_PIT_RELOCATION = TransportVersion.fromName(
        "resharding_metadata_in_pit_relocation"
    );

    private static final TransportVersion BLOB_FILE_RANGES_IN_PIT_RELOCATION = TransportVersion.fromName(
        "blob_file_ranges_in_pit_relocation"
    );

    static class OpenPITContextInfo implements Writeable {
        private final ShardId shardId;
        private final String segmentsFileName;
        private final long keepAlive;
        private final SearchContextIdForNode contextId;
        private final Map<String, BlobFileRanges> metadata;
        private final OpenPITReshardingState reshardingState;

        OpenPITContextInfo(StreamInput in) throws IOException {
            shardId = new ShardId(in);
            segmentsFileName = in.readString();
            keepAlive = in.readVLong();
            contextId = new SearchContextIdForNode(in);
            if (in.getTransportVersion().supports(BLOB_FILE_RANGES_IN_PIT_RELOCATION)) {
                metadata = in.readMap(StreamInput::readString, BlobFileRanges::new);
            } else {
                metadata = in.readMap(StreamInput::readString, si -> new BlobFileRanges(BlobLocation.readFromTransport(si)));
            }
            if (in.getTransportVersion().supports(RESHARDING_METADATA_IN_PIT_RELOCATION)) {
                reshardingState = new OpenPITReshardingState(in);
            } else {
                reshardingState = OpenPITReshardingState.notPresent();
            }
        }

        OpenPITContextInfo(
            ShardId shardId,
            String segmentsFileName,
            long keepAlive,
            SearchContextIdForNode contextId,
            Map<String, BlobFileRanges> metadata,
            OpenPITReshardingState reshardingState
        ) {
            this.shardId = shardId;
            this.segmentsFileName = segmentsFileName;
            this.keepAlive = keepAlive;
            this.contextId = contextId;
            this.metadata = metadata;
            this.reshardingState = reshardingState;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            shardId.writeTo(out);
            out.writeString(segmentsFileName);
            out.writeVLong(keepAlive);
            contextId.writeTo(out);
            if (out.getTransportVersion().supports(BLOB_FILE_RANGES_IN_PIT_RELOCATION)) {
                out.writeMap(metadata, StreamOutput::writeString, StreamOutput::writeWriteable);
            } else {
                out.writeMap(metadata, StreamOutput::writeString, (o, ranges) -> ranges.blobLocation().writeTo(o));
            }
            if (out.getTransportVersion().supports(RESHARDING_METADATA_IN_PIT_RELOCATION)) {
                reshardingState.writeTo(out);
            }
        }

        @Override
        public String toString() {
            return "OpenPITContextInfo{"
                + "shardId="
                + shardId
                + ", segmentsFileName='"
                + segmentsFileName
                + '\''
                + ", keepAlive="
                + keepAlive
                + '\''
                + ", contextId="
                + contextId
                + ", metadata="
                + metadata
                + '}';
        }

        public ShardId shardId() {
            return shardId;
        }

        public String segmentsFileName() {
            return segmentsFileName;
        }

        public long keepAlive() {
            return keepAlive;
        }

        public SearchContextIdForNode contextId() {
            return contextId;
        }

        public Map<String, BlobFileRanges> metadata() {
            return metadata;
        }

        public OpenPITReshardingState reshardingState() {
            return reshardingState;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;
            OpenPITContextInfo that = (OpenPITContextInfo) o;
            return keepAlive == that.keepAlive
                && Objects.equals(shardId, that.shardId)
                && Objects.equals(segmentsFileName, that.segmentsFileName)
                && Objects.equals(contextId, that.contextId)
                && Objects.equals(metadata, that.metadata)
                && Objects.equals(reshardingState, that.reshardingState);
        }

        @Override
        public int hashCode() {
            return Objects.hash(shardId, segmentsFileName, keepAlive, contextId, metadata, reshardingState);
        }
    }

    /// Contains all resharding-related metadata of an open PIT.
    /// This is needed to apply special logic related to resharding when opening a new reader in scope of PIT relocation.
    record OpenPITReshardingState(@Nullable IndexReshardingMetadata indexReshardingMetadata, SplitShardCountSummary splitShardCountSummary)
        implements
            Writeable {
        OpenPITReshardingState(StreamInput in) throws IOException {
            this(in.readOptional(IndexReshardingMetadata::new), new SplitShardCountSummary(in));
        }

        // Placeholder value used when caller didn't provide this data.
        static OpenPITReshardingState notPresent() {
            return new OpenPITReshardingState(null, SplitShardCountSummary.UNSET);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalWriteable(indexReshardingMetadata);
            splitShardCountSummary.writeTo(out);
        }
    }

    static class StartHandoffRequest extends ActionRequest {
        private final ShardId shardId;
        private final String targetAllocationId;
        private final long clusterStateVersion;

        StartHandoffRequest(ShardId shardId, String targetAllocationId, long clusterStateVersion) {
            this.shardId = shardId;
            this.targetAllocationId = targetAllocationId;
            this.clusterStateVersion = clusterStateVersion;
        }

        StartHandoffRequest(StreamInput in) throws IOException {
            super(in);
            this.shardId = new ShardId(in);
            this.targetAllocationId = in.readString();
            this.clusterStateVersion = in.readVLong();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            shardId.writeTo(out);
            out.writeString(targetAllocationId);
            out.writeVLong(clusterStateVersion);
        }

        @Override
        public ActionRequestValidationException validate() {
            return null;
        }

        public ShardId getShardId() {
            return shardId;
        }

        public String getTargetAllocationId() {
            return targetAllocationId;
        }

        public long getClusterStateVersion() {
            return clusterStateVersion;
        }
    }
}
