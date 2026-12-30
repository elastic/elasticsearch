/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.reshard;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.admin.cluster.state.AwaitClusterStateVersionAppliedRequest;
import org.elasticsearch.action.admin.cluster.state.TransportAwaitClusterStateVersionAppliedAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardNotStartedException;
import org.elasticsearch.index.shard.IndexShardRelocatedException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.core.Strings.format;

public class SplitSourceService {
    private static final Logger logger = LogManager.getLogger(SplitSourceService.class);

    /// This is a grace period to drain queued requests before deleting unowned data and completing the split.
    /// It is needed for both search and indexing.
    ///
    /// In search logic we rely on refresh blocks to ensure consistency of search results. Since a refresh can not
    /// be performed while target search shards are being set up, it is correct to return pre-split results
    /// using only the source shard. In other words we don't "resplit" searches. So any stale requests
    /// that f.e. got queued on the coordinators or in the network buffers somewhere will be served
    /// by the source shard only, and it's not a problem from correctness perspective.
    /// This means however that we can't delete unowned data on the source shard as soon as possible because in that case
    /// stale requests described above will see a big chunk of the documents being missing - the now-unowned documents.
    /// We can allow search results for such requests to be stale, but we can't allow such a major discrepancy.
    /// Once we know that unowned documents are about to be deleted after the grace period we will reject such stale search requests.
    ///
    /// In indexing logic we currently read resharding metadata in order to figure out the corresponding target shard
    /// for the source shard when we forward broadcast requests like flush.
    /// We would lose that ability if we were to immediately delete unowned data and complete the split
    /// (thus removing resharding metadata).
    /// Note that using the resharding metadata is not strictly necessary to do that (you can work it out using shard count summary)
    /// so this may change.
    public static final Setting<TimeValue> RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD = Setting.positiveTimeSetting(
        "reshard.split.delete_unowned_grace_period",
        TimeValue.timeValueMinutes(5),
        Setting.Property.NodeScope
    );

    /// The maximum percentage of a split's target shards that may be in HANDOFF at the same time (always at least one shard)
    public static final Setting<Double> RESHARD_SPLIT_MAX_CONCURRENT_HANDOFF_PERCENTAGE = Setting.doubleSetting(
        "reshard.split.max_concurrent_handoff_percentage",
        12.5,
        0.0,
        100.0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /// We want to prevent the state machine from spinning in a hot loop.
    /// This setting defines how long to wait between the retries.
    /// This is not an actual registered setting and is only used in tests.
    public static final Setting<TimeValue> STATE_MACHINE_RETRY_DELAY = Setting.positiveTimeSetting(
        "reshard.split.source_shard_state_machine_retry_delay",
        TimeValue.timeValueSeconds(10),
        Setting.Property.NodeScope
    );

    private final Client client;
    private final ClusterService clusterService;
    private final IndicesService indicesService;
    private final StatelessCommitService commitService;
    private final ObjectStoreService objectStoreService;
    private final ReshardIndexService reshardIndexService;
    private final TaskManager taskManager;

    private final TimeValue deleteUnownedDelay;
    private volatile double maxConcurrentHandoffPercentage;

    // State machine of each source shard that has a split in progress
    private final ConcurrentHashMap<IndexShard, SourceShardStateMachine> activeSourceShards = new ConcurrentHashMap<>();

    // ES-12460 for testing purposes, until pre-handoff logic (flush etc) is built out
    @Nullable
    private Runnable preHandoffHook;

    /**
     * Returns true if the given shard is about to enter handoff.
     * Used by ShouldSkipMerges to abort merges during this window so they don't block indexing while they upload.
     */
    public boolean isPreparingForHandoff(ShardId shardId) {
        final var indexShard = indicesService.getShardOrNull(shardId);
        if (indexShard == null) {
            return false;
        }
        final var stateMachine = activeSourceShards.get(indexShard);
        if (stateMachine == null) {
            return false;
        }
        return stateMachine.isPreparingForHandoff();
    }

    public SplitSourceService(
        Client client,
        ClusterService clusterService,
        IndicesService indicesService,
        StatelessCommitService commitService,
        ObjectStoreService objectStoreService,
        ReshardIndexService reshardIndexService,
        TaskManager taskManager,
        Settings settings
    ) {
        this.client = client;
        this.clusterService = clusterService;
        this.indicesService = indicesService;
        this.commitService = commitService;
        this.objectStoreService = objectStoreService;
        this.reshardIndexService = reshardIndexService;
        this.taskManager = taskManager;

        this.deleteUnownedDelay = RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD.get(settings);
        clusterService.getClusterSettings()
            .initializeAndWatch(RESHARD_SPLIT_MAX_CONCURRENT_HANDOFF_PERCENTAGE, value -> this.maxConcurrentHandoffPercentage = value);
    }

    /**
     * Start populating a target shard that has been newly created by a resharding operation
     * <p>
     * A newly created shard starts in CLONE state and has no backing lucene index. This operation
     * sets up a lucene index on the target shard by copying the source shard's lucene index to the target
     * directory on the blob store, and arranging for any new commits to also be copied to the target until the
     * target shard enters handoff state. Once the source has finished copying all the existing commits, it prepares for
     * handoff by acquiring indexing permits, flushing, and stopping the copying of new commits, and then calls
     * the listener with a handle on the permits that are held if it succeeds, so that the listener can perform
     * the actual handoff with the target shard.
     * <p>
     * This function also registers a cluster state observer to trigger cleaning up the local shard when all
     * targets have advanced to split, if one isn't already registered.
     * @param task the task associated with the split request
     * @param targetShardId the id of the target shard to populate
     * @param sourcePrimaryTerm the primary term of the source shard seen by the target when it requested population
     * @param targetPrimaryTerm the primary term of the target shard when it requested population
     *     These are used to ensure that the copy operation hasn't become stale due to advances on either side.
     * @param listener called when the target shard is ready for handoff, with the source shard ID and a handle on the indexing permits
     *     that must be released when handoff completes. This function may throw so the caller should wrap the listener to catch exceptions
     *     and inject them into the listener's failure handler.
     */
    public void setupTargetShard(
        CancellableTask task,
        ShardId targetShardId,
        long sourcePrimaryTerm,
        long targetPrimaryTerm,
        ActionListener<HandoffPreparation> listener
    ) {
        assert commitService != null : "commit service must be initialized for index nodes";
        Index index = targetShardId.getIndex();

        var indexMetadata = clusterService.state().metadata().projectFor(index).getIndexSafe(index);
        var reshardingMetadata = indexMetadata.getReshardingMetadata();
        if (reshardingMetadata == null || reshardingMetadata.isSplit() == false) {
            // A start split request can arrive after the split has completed and the resharding metadata was removed from cluster
            // state, for example when a target shard whose node was isolated mid-split retries the request after rejoining.
            String message = String.format(Locale.ROOT, "Split target [%s]. No split is in progress. Failing the request.", targetShardId);
            logger.info(message);

            throw new StaleSplitRequestException(message);
        }
        int sourceShardIndex = reshardingMetadata.getSplit().sourceShard(targetShardId.getId());
        var sourceShardId = new ShardId(index, sourceShardIndex);

        if (reshardingMetadata.getSplit().getSourceShardState(sourceShardIndex) != IndexReshardingState.Split.SourceShardState.SOURCE) {
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Source shard state should be SOURCE but it is [%s]. Failing the request.",
                sourceShardId,
                targetShardId,
                reshardingMetadata.getSplit().getSourceShardState(sourceShardIndex)
            );
            logger.error(message);

            throw new IllegalStateException(message);
        }

        if (reshardingMetadata.getSplit().getTargetShardState(targetShardId.getId()) != IndexReshardingState.Split.TargetShardState.CLONE) {
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Target shard state should be CLONE but it is [%s]. Failing the request.",
                sourceShardId,
                targetShardId,
                reshardingMetadata.getSplit().getTargetShardState(targetShardId.getId())
            );
            logger.error(message);

            throw new IllegalStateException(message);
        }

        var sourceShard = indicesService.indexServiceSafe(index).getShard(sourceShardIndex);

        long currentSourcePrimaryTerm = sourceShard.getOperationPrimaryTerm();
        long currentTargetPrimaryTerm = indexMetadata.primaryTerm(targetShardId.getId());

        if (currentTargetPrimaryTerm > targetPrimaryTerm) {
            // This request is stale, we will handle it when target recovers with new primary term. Fail the target recovery process.
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Target primary term advanced [%s -> %s] before start split request was handled. Failing the request.",
                sourceShardId,
                targetShardId,
                targetPrimaryTerm,
                currentTargetPrimaryTerm
            );
            logger.info(message);

            throw new StaleSplitRequestException(message);
        }
        if (currentSourcePrimaryTerm > sourcePrimaryTerm) {
            // This request is stale, fail the target recovery process.
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Source primary term advanced [%s -> %s] before start split request was handled. Failing the request.",
                sourceShardId,
                targetShardId,
                sourcePrimaryTerm,
                currentSourcePrimaryTerm
            );
            logger.info(message);

            // This is retryable - the target shard can resolve the new primary term and retry.
            // As such we return a retryable error (as determined by `TransportActions#isShardNotAvailableException`).
            throw new NoShardAvailableActionException(sourceShardId, message);
        }

        // We keep the invariant that targetPrimaryTerm >= sourcePrimaryTerm because this is required for data copying to work.
        // That is because commits are stored using a key that contains primary term.
        // If that invariant is not upheld, target shard will miss some of the source shard data.
        // See IndexMetadataUpdater#splitPrimaryTerm.
        if (currentSourcePrimaryTerm > targetPrimaryTerm) {
            // Source shard recovered in between target shard being allocated and target shard sending a start split request.
            // This request is invalid as per above.
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Primary term of the target shard [%s] < primary term [%s] of the source shard. Failing the request.",
                sourceShardId,
                targetShardId,
                targetPrimaryTerm,
                sourcePrimaryTerm
            );
            logger.info(message);

            throw new StaleSplitRequestException(message);
        }

        // Defensive check so that some other process (like recovery) won't interfere with resharding.
        var sourceShardState = sourceShard.state();
        if (sourceShardState != IndexShardState.STARTED) {
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Source shard is not started when processing start split request. Failing the request.",
                sourceShardId,
                targetShardId
            );
            logger.info(message);

            throw new IndexShardNotStartedException(sourceShardId, sourceShardState);
        }

        if (sourceShard.isRelocatedPrimary()) {
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. Source shard has been relocated when processing start split request. Failing the request.",
                sourceShardId,
                targetShardId
            );
            logger.info(message);

            throw new IndexShardRelocatedException(sourceShardId, message);
        }

        // If this is the first time a target shard contacted this source shard to start a split,
        // we need to start tracking this split to be able to eventually properly finish it.
        // If we have already seen this split before, we are all set already.
        final var stateMachine = setupSourceShardStateMachine(sourceShard, new SourceShardStateMachine.State.Idle());
        if (stateMachine == null) {
            throw new AlreadyClosedException("Split source shard " + sourceShardId + " is closed");
        }

        final var request = new SplitRequestState(targetPrimaryTerm, task, targetShardId, listener);
        var currentSplit = stateMachine.startRequest(request);
        if (currentSplit != null) {
            // The source shard is currently handling a split request. This can occur if the target shard failed and is recovering or was
            // relocated. The new target shard instance will repeatedly fail recovery until the current split request completes.
            if (targetPrimaryTerm >= currentSplit.targetPrimaryTerm) {
                // Cancel current split request as it is likely stale.
                stateMachine.cancelRequest(currentSplit, "stale split request");
            }
            String message = String.format(
                Locale.ROOT,
                "Split [%s -> %s]. There is a split in progress already (possibly being cancelled).",
                sourceShardId,
                targetShardId
            );
            logger.error(message);

            // This is retryable so we need an exception that would be retried by the target.
            // We don't want to introduce a new exception type just for this case and `NoShardAvailableActionException` is fairly generic.
            throw new NoShardAvailableActionException(sourceShardId, message);
        }
    }

    /**
     * @param historyUuid the history UUID of the index that the source shard belongs to. It is taken from the metadata the shard was
     *                    created with, not from the cluster state, so that a restore that has already been applied there is noticed.
     * @param onHandoffSucceeded notifies the state machine that the target reached HANDOFF.
     */
    record HandoffPreparation(ShardId sourceShardId, String historyUuid, Releasable permits, Runnable onHandoffSucceeded) {}

    private static String historyUuid(IndexMetadata indexMetadata) {
        return indexMetadata.getSettings().get(IndexMetadata.SETTING_HISTORY_UUID, IndexMetadata.INDEX_UUID_NA_VALUE);
    }

    public void setPreHandoffHook(Runnable preHandoffHook) {
        assert this.preHandoffHook == null;
        this.preHandoffHook = preHandoffHook;
    }

    /**
     * Throttles handoff for offline warming of the search shards, only allow {@link #RESHARD_SPLIT_MAX_CONCURRENT_HANDOFF_PERCENTAGE} of
     * the split's target shards to be in or preparing for state HANDOFF. Only targets that are active or initializing for the first time
     * are considered. This is best-effort and can be exceeded, since shards waiting on the same cluster state all proceed, a shard stops
     * counting as preparing after its second flush before its target reaches HANDOFF, and only shards preparing on this node are counted.
     * Proceeds after a 1 hour timeout and fails if the task is cancelled.
     */
    void awaitHandoffSlot(CancellableTask task, ActionListener<Void> listener, ShardId targetShardId) {
        final var threadPool = clusterService.threadPool();
        final var waitDurationHistogram = reshardIndexService.getReshardMetrics().targetHandoffThrottleWaitDurationHistogram();
        final long startMillis = threadPool.relativeTimeInMillis();
        // Task cancellation, the cluster state observer and its timeout can each complete this
        final var beginHandoff = ActionListener.notifyOnce(ActionListener.<Void>wrap(ignored -> {
            waitDurationHistogram.record((threadPool.relativeTimeInMillis() - startMillis) / 1000.0);
            listener.onResponse(null);
        }, listener::onFailure));

        task.addListener(() -> threadPool.generic().execute(() -> beginHandoff.onFailure(task.getTaskCancelledException())));

        ClusterStateObserver.waitForState(clusterService, threadPool.getThreadContext(), new ClusterStateObserver.Listener() {
            @Override
            public void onNewClusterState(ClusterState state) {
                threadPool.generic().execute(() -> beginHandoff.onResponse(null));
            }

            @Override
            public void onTimeout(TimeValue timeout) {
                logger.debug("timed out waiting for handoff slot for {}, proceeding anyway", targetShardId);
                threadPool.generic().execute(() -> beginHandoff.onResponse(null));
            }

            @Override
            public void onClusterServiceClose() {
                beginHandoff.onFailure(new NodeClosedException(clusterService.localNode()));
            }
        }, state -> {
            var indexMetadataOpt = state.metadata().findIndex(targetShardId.getIndex());
            if (indexMetadataOpt.isEmpty()) {
                return true;
            }
            var reshardingMetadata = indexMetadataOpt.get().getReshardingMetadata();
            if (reshardingMetadata == null || reshardingMetadata.isSplit() == false) {
                return true;
            }
            var split = reshardingMetadata.getSplit();
            long totalTargetShards = split.targetStates().count();
            long preHandoffCount = activeSourceShards.entrySet()
                .stream()
                .filter(entry -> entry.getKey().shardId().getIndex().equals(targetShardId.getIndex()))
                .filter(entry -> entry.getValue().isPreparingForHandoff())
                .count();
            // A target in HANDOFF that is recovering again (e.g. after a failure) must not hold a slot since it may be queued behind a
            // recovery waiting for a slot. Only count targets that are active or initializing for the first time after HANDOFF, which keep
            // the original recovery priority.
            var indexRoutingTable = state.routingTable(state.metadata().projectFor(targetShardId.getIndex()).id())
                .index(targetShardId.getIndex());
            if (indexRoutingTable == null) {
                return true;
            }
            long handoffCount = IntStream.range(split.shardCountBefore(), split.shardCountAfter())
                .filter(shardId -> split.getTargetShardState(shardId) == IndexReshardingState.Split.TargetShardState.HANDOFF)
                .filter(shardId -> {
                    var shardRoutingTable = indexRoutingTable.shard(shardId);
                    if (shardRoutingTable == null) {
                        return false;
                    }
                    var primary = shardRoutingTable.primaryShard();
                    return primary.active()
                        || (primary.initializing() && primary.recoveryPriority() == RecoveryPriority.UNASSIGNED_RESHARD_SPLIT_TARGET);
                })
                .count();
            long maxConcurrentHandoffs = Math.max(1, (long) (totalTargetShards * maxConcurrentHandoffPercentage / 100.0));
            return preHandoffCount + handoffCount < maxConcurrentHandoffs;
        }, TimeValue.timeValueHours(1), logger);
    }

    public void stopCopyingNewCommits(ShardId targetShardId) {
        assert commitService != null : "commit service must be initialized for index nodes";
        commitService.markSplitEnding(getSplitSource(targetShardId), targetShardId, false);
    }

    public void splitSourceShardStarted(IndexShard indexShard, IndexReshardingMetadata reshardingMetadata) {
        IndexReshardingState.Split split = reshardingMetadata.getSplit();

        if (split.getSourceShardState(indexShard.shardId().getId()) == IndexReshardingState.Split.SourceShardState.DONE) {
            // Nothing to do.
            return;
        }

        /// It is possible that the shard is already STARTED at this point,
        /// see [org.elasticsearch.indices.cluster.IndicesClusterStateService#updateShard].
        /// As such it is possible that we are already accepting requests to start split from the target.
        /// If an earlier request already set up cleanup infrastructure we don't need to do anything here.
        setupSourceShardStateMachine(indexShard, initialState(split, indexShard.shardId().getId()));
    }

    private static SourceShardStateMachine.State initialState(IndexReshardingState.Split split, int sourceShardNum) {
        return split.allTargetStatesAtLeast(sourceShardNum, IndexReshardingState.Split.TargetShardState.HANDOFF)
            ? new SourceShardStateMachine.State.MonitoringTargetShards()
            : new SourceShardStateMachine.State.Idle();
    }

    private SourceShardStateMachine setupSourceShardStateMachine(IndexShard sourceShard, SourceShardStateMachine.State initialState) {
        return activeSourceShards.compute(sourceShard, (shard, stateMachine) -> {
            if (stateMachine != null) {
                // This state machine is past handoff and is stale, cancel and reinstall a new one so it can restart from copy.
                if (initialState instanceof SourceShardStateMachine.State.Idle && stateMachine.isPastHandoff()) {
                    stateMachine.cancel();
                } else {
                    return stateMachine;
                }
            }

            /// We get here if there is no state machine yet, or it was replaced above. There is none in two cases:
            /// 1. Source shard is STARTED and hasn't recovered since the beginning of the split.
            ///    This is the first time a target shard contacts the source shard.
            /// 2. Source shard did some work previously but now is closed and [#cancelSplits(IndexShard)] removed
            ///    the entry already.
            /// We should specifically handle the latter case to not create a state machine for an already closed shard.
            /// To do that we perform the state check below.
            /// If this function runs first and observes `CLOSED`, `cancelSplits` may or may not have been called.
            /// So we are handling the case when it already executed.
            /// If we don't observe `CLOSED`, we can rely on `cancelSplits` to be executed.
            if (shard.state() == IndexShardState.CLOSED) {
                return null;
            }

            var newMachine = new SourceShardStateMachine(shard, initialState);
            newMachine.run();
            return newMachine;
        });
    }

    private final class HandoffConvergenceObserver {

        private enum Outcome {
            HANDOFF_SUCCESS,
            SOURCE_PRIMARY_ADVANCED,
            TARGET_PRIMARY_ADVANCED,
            INDEX_DELETED,
            SPLIT_ABANDONED
        }

        private static final class Decision {
            private Outcome outcome;
            private long currentSourcePrimaryTerm;
            private long currentTargetPrimaryTerm;
        }

        private final ShardId targetShardId;
        private final ShardId sourceShardId;
        private final long expectedTargetPrimaryTerm;
        private final long expectedSourcePrimaryTerm;
        private final String expectedHistoryUuid;
        private final AtomicBoolean shouldRetry;
        private final Releasable permits;
        private final Runnable onHandoffSucceeded;
        private final ActionListener<ActionResponse> listener;
        private final Decision decision = new Decision();

        HandoffConvergenceObserver(
            ShardId targetShardId,
            ShardId sourceShardId,
            long expectedTargetPrimaryTerm,
            long expectedSourcePrimaryTerm,
            String expectedHistoryUuid,
            AtomicBoolean shouldRetry,
            Releasable permits,
            Runnable onHandoffSucceeded,
            ActionListener<ActionResponse> listener
        ) {
            this.targetShardId = targetShardId;
            this.sourceShardId = sourceShardId;
            this.expectedTargetPrimaryTerm = expectedTargetPrimaryTerm;
            this.expectedSourcePrimaryTerm = expectedSourcePrimaryTerm;
            this.expectedHistoryUuid = expectedHistoryUuid;
            this.shouldRetry = shouldRetry;
            this.permits = permits;
            this.onHandoffSucceeded = onHandoffSucceeded;
            this.listener = listener;
        }

        void start() {
            ClusterStateObserver.waitForState(
                clusterService,
                clusterService.threadPool().getThreadContext(),
                new ClusterStateObserver.Listener() {

                    @Override
                    public void onNewClusterState(ClusterState state) {
                        assert decision.outcome != null : "Predicate returned true without setting outcome";

                        shouldRetry.set(false);
                        permits.close();

                        switch (decision.outcome) {
                            case HANDOFF_SUCCESS -> {
                                logger.debug("Target observed in HANDOFF state by source shard {}", sourceShardId);
                                onHandoffSucceeded.run();
                                listener.onResponse(null);
                            }
                            case SOURCE_PRIMARY_ADVANCED -> {
                                String message = format(
                                    "%s source primary term advanced [%s>%s], handoff failed",
                                    sourceShardId,
                                    decision.currentSourcePrimaryTerm,
                                    expectedSourcePrimaryTerm
                                );
                                logger.debug(message);
                                listener.onFailure(new StaleSplitRequestException(message));
                            }
                            case TARGET_PRIMARY_ADVANCED -> {
                                String message = format(
                                    "%s target primary term advanced [%s>%s], handoff failed",
                                    targetShardId,
                                    decision.currentTargetPrimaryTerm,
                                    expectedTargetPrimaryTerm
                                );
                                logger.debug(message);
                                listener.onFailure(new StaleSplitRequestException(message));
                            }
                            case INDEX_DELETED -> {
                                logger.debug("Index [{}] was deleted while waiting for handoff", targetShardId.getIndex());
                                listener.onFailure(new IndexNotFoundException(targetShardId.getIndex()));
                            }
                            case SPLIT_ABANDONED -> {
                                String message = format("%s split is no longer in progress, handoff abandoned", targetShardId);
                                logger.debug(message);
                                listener.onFailure(new StaleSplitRequestException(message));
                            }
                        }
                    }

                    @Override
                    public void onTimeout(TimeValue timeout) {
                        logger.error("{} Ignoring timeout for HANDOFF wait", sourceShardId);
                    }

                    @Override
                    public void onClusterServiceClose() {
                        // TODO: Should we release permits here ? Does it matter ?
                        permits.close();
                        listener.onFailure(new NodeClosedException(clusterService.localNode()));
                    }
                },
                this::hasConverged,
                null,
                logger
            );
        }

        private boolean hasConverged(ClusterState clusterState) {
            Index index = targetShardId.getIndex();
            Optional<IndexMetadata> indexMetadataOpt = clusterState.metadata().findIndex(index);
            if (indexMetadataOpt.isEmpty()) {
                decision.outcome = Outcome.INDEX_DELETED;
                return true;
            }
            IndexMetadata indexMetadata = indexMetadataOpt.get();

            IndexReshardingMetadata reshardingMetadata = indexMetadata.getReshardingMetadata();

            // A restore over the index gives it a new history UUID and recreates its shards, so the split this handoff belongs to is
            // gone. Its shards may no longer exist, in which case their primary terms can't be looked up, and they could never advance.
            if (historyUuid(indexMetadata).equals(expectedHistoryUuid) == false) {
                decision.outcome = Outcome.SPLIT_ABANDONED;
                return true;
            }

            long currentTargetPrimary = indexMetadata.primaryTerm(targetShardId.getId());
            long currentSourcePrimary = indexMetadata.primaryTerm(sourceShardId.getId());

            if (reshardingMetadata != null
                && reshardingMetadata.getSplit()
                    .targetStateAtLeast(targetShardId.id(), IndexReshardingState.Split.TargetShardState.HANDOFF)) {
                decision.outcome = Outcome.HANDOFF_SUCCESS;
                return true;
            }

            if (currentSourcePrimary > expectedSourcePrimaryTerm) {
                decision.outcome = Outcome.SOURCE_PRIMARY_ADVANCED;
                decision.currentSourcePrimaryTerm = currentSourcePrimary;
                return true;
            }

            if (currentTargetPrimary > expectedTargetPrimaryTerm) {
                decision.outcome = Outcome.TARGET_PRIMARY_ADVANCED;
                decision.currentTargetPrimaryTerm = currentTargetPrimary;
                return true;
            }
            return false;
        }
    }

    /**
     * This cluster state observer waits for cluster state to converge to one of 5 states
     * - target shard in HANDOFF state  (indicates a successful handoff)
     * - source primary term advanced   (indicates handoff unsuccessful)
     * - target primary term advanced   (indicates handoff unsuccessful)
     * - index deleted                  (indicates handoff unsuccessful)
     * - index history UUID changed     (indicates the index was restored over, handoff unsuccessful)
     * - split no longer in progress    (indicates handoff unsuccessful, e.g. a restore over the index discarded the split)
     * @param targetShardId       target shard id
     * @param sourceShardId       source shard id
     * @param targetPrimaryTerm   target shard primary term
     * @param sourcePrimaryTerm   source shard primary term
     * @param historyUuid         history UUID of the index the source shard was created for; a different one in the cluster state
     *                            means the index was restored over and the handoff is abandoned
     * @param shouldRetry         set to false once cluster state converges
     * @param permits             indexing permits that were acquired before initiating handoff,
     *                            should be release once cluster state has converged
     * @param onHandoffSucceeded  called once the target is observed in HANDOFF, before the listener completes
     * @param listener            listener to complete once cluster state has converged
     */
    public void waitForHandoffSuccessOrFailure(
        ShardId targetShardId,
        ShardId sourceShardId,
        long targetPrimaryTerm,
        long sourcePrimaryTerm,
        String historyUuid,
        AtomicBoolean shouldRetry,
        Releasable permits,
        Runnable onHandoffSucceeded,
        ActionListener<ActionResponse> listener
    ) {
        new HandoffConvergenceObserver(
            targetShardId,
            sourceShardId,
            targetPrimaryTerm,
            sourcePrimaryTerm,
            historyUuid,
            shouldRetry,
            permits,
            onHandoffSucceeded,
            listener
        ).start();
    }

    private ShardId getSplitSource(ShardId targetShardId) {
        Index index = targetShardId.getIndex();

        var indexMetadata = clusterService.state().metadata().projectFor(index).getIndexSafe(index);
        var reshardingMetadata = indexMetadata.getReshardingMetadata();
        if (reshardingMetadata == null || reshardingMetadata.isSplit() == false) {
            // The split was discarded while the source was preparing for handoff, e.g. by a restore over the index. Callers fail the
            // handoff, which releases their permits.
            throw new StaleSplitRequestException("%s split is no longer in progress", targetShardId);
        }
        int sourceShardIndex = reshardingMetadata.getSplit().sourceShard(targetShardId.getId());

        return new ShardId(index, sourceShardIndex);
    }

    // visible for testing
    static class RefCountedAcquirer {
        AtomicInteger refCount = new AtomicInteger();
        Consumer<ActionListener<Releasable>> acquirer;
        LongSupplier nowInMillis;
        LongConsumer onReleased;
        @Nullable
        Releasable releasable;
        @Nullable
        SubscribableListener<Releasable> onAcquired;
        long blockedStartMillis;

        RefCountedAcquirer(Consumer<ActionListener<Releasable>> acquirer, LongSupplier nowInMillis, LongConsumer onReleased) {
            this.acquirer = acquirer;
            this.nowInMillis = nowInMillis;
            this.onReleased = onReleased;
        }

        /**
         * Notify a listener when the underlying resource is held.
         * If it is already held, its reference count will be incremented and the listener will be notified immediately.
         * If resource acquisition fails, the listener will be notified of that failure.
         * @param onAcquired a listener that will be notified when the resource managed by this acquirer has been acquired.
         *     The listener is provided a releasable on success, which it must release when it is done with the resource
         *         (which may be after the listener has been notified).
         *     The listener's onResponse handler must not throw, because it would be unclear who should release the resource
         *     in that case -- the listener might already have released it, or created a task that will before throwing.
         */
        public void acquire(ActionListener<Releasable> onAcquired) {
            synchronized (this) {
                if (refCount.incrementAndGet() == 1) {
                    // create a listener that will first acquire, and if that succeeds, squirrel away
                    // the returned releasable to be dropped when the refcount goes to zero, and then
                    // complete any listeners that may be listening for it.
                    this.blockedStartMillis = nowInMillis.getAsLong();
                    this.onAcquired = SubscribableListener.newForked(l -> acquirer.accept(l.delegateFailure((inner, releasable) -> {
                        this.releasable = releasable;
                        inner.onResponse(this::release);
                    })));
                }
            }
            assert this.onAcquired != null;
            // This method always increments the refcount, but it is only the responsibility of onAcquired to decrement it
            // if acquisition succeeded. If it fails, this takes care of decrementing it.
            this.onAcquired.addListener(onAcquired.delegateResponse((l, e) -> {
                l.onFailure(e);
                release();
            }));
        }

        public void release() {
            Releasable releasable = null;
            long blockedStartMillis = 0;
            synchronized (this) {
                if (refCount.decrementAndGet() == 0) {
                    releasable = this.releasable;
                    this.releasable = null;
                    onAcquired = null;
                    // Snapshot before leaving the lock so a new acquisition cannot overwrite the start time
                    blockedStartMillis = this.blockedStartMillis;
                }
            }

            // may be null if onAcquired failed
            if (releasable != null) {
                // release outside of lock, since operation may take time
                releasable.close();
                onReleased.accept(nowInMillis.getAsLong() - blockedStartMillis);
            }
        }
    }

    /// This function needs to be called from [IndexEventListener#afterIndexShardClosed(ShardId, IndexShard, Settings)] event handler
    /// so that it runs _after_ the shard state is set to `CLOSED` and not before.
    /// We rely on this fact in [#setupSourceShardStateMachine(IndexShard)] to handle the possible race
    /// of this function and adding a new state machine to the `activeSourceShards` map.
    public void cancelSplits(IndexShard indexShard) {
        var stateMachine = activeSourceShards.remove(indexShard);
        if (stateMachine != null) {
            stateMachine.cancel();
        }
    }

    // visible for testing: a split should leave this empty once it completes or is cancelled. A stale entry pins the IndexShard it is
    // keyed by, so the shard is never collected even after it closes.
    Set<ShardId> getShardsWithActiveSplitState() {
        return activeSourceShards.keySet().stream().map(IndexShard::shardId).collect(Collectors.toSet());
    }

    private static IndexReshardingState.Split getSplit(ClusterState state, Index index) {
        return state.metadata()
            .lookupProject(index)
            .flatMap(p -> Optional.ofNullable(p.index(index)))
            .flatMap(m -> Optional.ofNullable(m.getReshardingMetadata()))
            .map(IndexReshardingMetadata::getSplit)
            .orElse(null);
    }

    // State of split request being processed
    private class SplitRequestState {
        final long targetPrimaryTerm;
        final CancellableTask task;
        final ShardId targetShardId;
        // Completed by the state machine once the request is ready for handoff or has failed.
        final ActionListener<HandoffPreparation> listener;
        // Ends the split on the commit state that was marked splitting, see `StatelessCommitService#markSplitting`.
        @Nullable
        volatile Runnable abort;
        // Once we have begun acquiring permits, we should not cancel when the shard closes because it is difficult to reason about
        // whether we will need to wait for handoff before releasing them, e.g., if we've submitted a handoff request but then
        // relocation begins.
        // On permit acquisition or on task cancellation we set this to false if it is true, otherwise fail the operation.
        final AtomicBoolean cancellable = new AtomicBoolean(true);

        SplitRequestState(
            long targetPrimaryTerm,
            CancellableTask task,
            ShardId targetShardId,
            ActionListener<HandoffPreparation> listener
        ) {
            this.targetPrimaryTerm = targetPrimaryTerm;
            this.task = task;
            this.targetShardId = targetShardId;
            this.listener = listener;
        }

        @Override
        public String toString() {
            return "SplitRequestState{targetShardId=" + targetShardId + ", targetPrimaryTerm=" + targetPrimaryTerm + "}";
        }

        /**
         * Mark the split as uncancellable.
         * @return true if the split is currently cancellable, or false if it is already uncancellable.
         */
        public boolean setUncancellable() {
            return cancellable.compareAndSet(true, false);
        }
    }

    // Holds resources needed to manage an ongoing split
    private class Split {
        // used to acquire permits on the source shard with reference counting, so that if the permits are already held
        // we can bump the refcount instead of waiting for them to be released and then reacquiring.
        // This speeds up handoff when multiple target shards enter handoff concurrently.
        final RefCountedAcquirer permitAcquirer;

        Split(IndexShard sourceShard) {
            // XXX figure out what to do with the timeout on acquiring the permit. I would guess that we're blocking any new requests that
            // come in while we're waiting for existing ones to drain, so we probably don't want to wait a very long time, but if we
            // fail we need a way to retry later with some backoff. Ticket this.
            permitAcquirer = new RefCountedAcquirer(
                releasableListener -> sourceShard.acquireAllPrimaryOperationsPermits(releasableListener, TimeValue.ONE_MINUTE),
                SplitSourceService.this.indicesService.clusterService().threadPool().relativeTimeInMillisSupplier(),
                blockedMillis -> {
                    logger.info(
                        "[{}] indexing blocked for [{}] during reshard",
                        sourceShard.shardId(),
                        TimeValue.timeValueMillis(blockedMillis)
                    );
                    SplitSourceService.this.reshardIndexService.getReshardMetrics()
                        .indexingBlockedDurationHistogram()
                        .record(blockedMillis);
                }
            );
        }

        /**
         * Calls listener when permits for the source shard are held.
         * If they are not yet held they will be acquired before calling the listener, but if they are already held a
         * reference count on them will be incremented and the listener will be called immediately.
         * The reference count will be decremented when the listener completes, and permits will be released when the reference count
         * reaches zero.
         * @param listener a listener to call when permits have been acquired
         */
        public void withPermits(ActionListener<Releasable> listener) {
            permitAcquirer.acquire(listener);
        }
    }

    private class SourceShardStateMachine {
        private final IndexShard indexShard;
        private final Split split;

        private final AtomicBoolean cancelled;

        // Read without lock.
        private volatile State currentState;

        private SourceShardStateMachine(IndexShard indexShard, State initialState) {
            this.indexShard = indexShard;

            this.split = new Split(indexShard);
            this.cancelled = new AtomicBoolean(false);

            // All the operations are idempotent.
            this.currentState = initialState;
        }

        /// Starts the state machine from the current state.
        void run() {
            advance(currentState);
        }

        synchronized SplitRequestState startRequest(SplitRequestState request) {
            if (cancelled.get()) {
                throw new AlreadyClosedException("Split source shard " + indexShard.shardId() + " is closed");
            }
            final var inFlight = currentRequest();
            if (inFlight != null) {
                return inFlight;
            }
            if (isPastHandoff()) {
                // The handoff already succeeded, this is retryable for the target
                throw new NoShardAvailableActionException(
                    indexShard.shardId(),
                    String.format(
                        Locale.ROOT,
                        "Split source shard [%s] is not accepting split requests in state [%s]",
                        indexShard,
                        currentState
                    )
                );
            }
            advance(new State.CopyingCommits(request));
            return null;
        }

        // Target reached HANDOFF
        synchronized void handoffSucceeded() {
            // Don't abandon a request that is being processed.
            if (cancelled.get() == false && (currentState instanceof State.Idle || currentState instanceof State.ReadyForHandoff)) {
                advance(new State.MonitoringTargetShards());
            }
        }

        boolean isPastHandoff() {
            return currentState instanceof State.PreHandoff == false;
        }

        boolean isPreparingForHandoff() {
            final var state = currentState;
            return state instanceof State.FirstFlush || state instanceof State.AcquiringPermits || state instanceof State.SecondFlush;
        }

        @Nullable
        private SplitRequestState currentRequest() {
            return currentState instanceof State.ProcessingRequest processing ? processing.request() : null;
        }

        void cancel() {
            final SplitRequestState request;
            synchronized (this) {
                cancelled.set(true);
                request = currentRequest();
            }

            // Cancel an ongoing split request if one is running.
            if (request != null) {
                cancelRequest(request, "source shard closed");
            }
        }

        // Source machine will handle task failure and transition to `RequestFailed`.
        void cancelRequest(SplitRequestState request, String reason) {
            if (request.setUncancellable()) {
                logger.info("cancelling split from {}: {}", indexShard.shardId(), reason);
                taskManager.cancelTaskAndDescendants(request.task, reason, false, ActionListener.noop());
            }
        }

        // It is important to share the instance of `Split` between all target shards - that's how it is designed.
        public Split split() {
            // This should only be used while acquiring permits for handoff.
            assert currentState instanceof State.AcquiringPermits;

            return split;
        }

        private synchronized void advance(State newState) {
            validateStateTransition(newState);
            this.currentState = newState;

            logStateTransition(newState);

            // We always fork to generic here since we get callbacks
            // from various places like cluster state update threads
            // and transport threads which we don't want to block.
            clusterService.threadPool().generic().submit(() -> advanceInternal(newState));
        }

        // Advance to next state upon completing listener or `RequestFailed` upon failure.
        private <T> void runStep(SplitRequestState request, Function<T, State> next, CheckedConsumer<ActionListener<T>, Exception> step) {
            ActionListener.run(
                ActionListener.wrap(result -> advance(next.apply(result)), e -> advance(new State.RequestFailed(request, e))),
                step::accept
            );
        }

        private void copyCommits(SplitRequestState request) {
            this.<Void>runStep(request, v -> new State.AwaitingHandoffSlot(request), l -> {
                final var sourceShardId = indexShard.shardId();
                request.abort = commitService.markSplitting(sourceShardId, request.targetShardId);
                // Prevent copying later commits uploaded by a relocated shard
                final var latestUploadedBcc = commitService.getLatestUploadedBcc(sourceShardId);
                // A started shard should have recovered or uploaded a commit
                if (latestUploadedBcc == null) {
                    throw new IllegalStateException("no uploaded commit for source shard " + sourceShardId);
                }
                objectStoreService.copyShard(
                    request.task,
                    sourceShardId,
                    request.targetShardId,
                    latestUploadedBcc.primaryTermAndGeneration()
                );
                request.task.ensureNotCancelled();
                l.onResponse(null);
            });
        }

        private void waitForHandoffSlot(SplitRequestState request) {
            this.<Void>runStep(request, v -> new State.FirstFlush(request), l -> {
                // testing hook, to be removed
                if (preHandoffHook != null) {
                    preHandoffHook.run();
                }

                // It is possible that `cancelSplits` cancels the state machine concurrently.
                if (cancelled.get()) {
                    throw new AlreadyClosedException("Split source shard " + indexShard.shardId() + " is closed");
                }

                logger.debug("preparing for handoff to {}", request.targetShardId);
                awaitHandoffSlot(
                    request.task,
                    l.delegateFailure(
                        (delegate, ignored) -> indexShard.ensureMutable(delegate, false, EsExecutors.DIRECT_EXECUTOR_SERVICE)
                    ),
                    request.targetShardId
                );
            });
        }

        private void firstFlush(SplitRequestState request) {
            this.<Engine.FlushResult>runStep(request, flushed -> new State.AcquiringPermits(request), l -> indexShard.withEngine(engine -> {
                logger.debug("handoff: flushing {} for {} before acquiring permits", indexShard.shardId(), request.targetShardId);
                // Similar to relocation, flush before blocking operations because we expect this to reduce the amount of work done by
                // the flush that happens while operations are blocked. NB the flush has force=false so may do nothing.
                // Start cancelling completing merges at this point so that they don't delay flush during handoff.
                engine.flush(/* force */ false, /* waitIfOngoing */ true, l);
                return null;
            }));
        }

        private void acquirePermits(SplitRequestState request) {
            this.<Releasable>runStep(request, permits -> new State.SecondFlush(request, permits), l -> {
                // Mark task as uncancellable before acquiring permits. Cancellation is for relocation, and once we've
                // reached this point it is better to proceed to the end, in particular because it would complicate
                // HandoffConvergenceObserver's logic. In principal we could remain cancellable all the way until
                // we're about to actually send the handoff message but once we're acquiring permits we expect to
                // be fairly quick anyway and prefer not to waste the work.
                if (request.setUncancellable() == false) {
                    throw new TaskCancelledException("Split request was cancelled");
                }
                split().withPermits(l);
            });
        }

        private void secondFlush(SplitRequestState request, Releasable permits) {
            // withEngine and flush can throw, and we don't want to leak permits if it does
            try {
                indexShard.withEngine(engine -> {
                    logger.debug("handoff: flushing {} for {} after acquiring permits", indexShard.shardId(), request.targetShardId);
                    // Don't stop copying commits until anything outstanding has been flushed.
                    engine.flush(/* force */ false, /* waitIfOngoing */ true, ActionListener.wrap(flushed -> {
                        // No commits need to be copied after the flush, but it is possible that some might be if the engine generates
                        // commits spontaneously even though indexing permits are held. These are harmless to copy.
                        logger.debug("handoff: stopping commit copy from {} to {}", indexShard.shardId(), request.targetShardId);
                        stopCopyingNewCommits(request.targetShardId);
                        advance(new State.ReadyForHandoff(request, permits));
                    }, e -> {
                        permits.close();
                        advance(new State.RequestFailed(request, e));
                    }));
                    return null;
                });
            } catch (Exception e) {
                permits.close();
                advance(new State.RequestFailed(request, e));
            }
        }

        /// Hands the permits over to the listener of the request, which performs the handoff and releases them.
        private void readyForHandoff(SplitRequestState request, Releasable permits) {
            final HandoffPreparation handoffPreparation;
            try {
                handoffPreparation = new HandoffPreparation(
                    indexShard.shardId(),
                    historyUuid(indexShard.indexSettings().getIndexMetadata()),
                    permits,
                    this::handoffSucceeded
                );
            } catch (Exception e) {
                permits.close();
                request.listener.onFailure(e);
                return;
            }
            request.listener.onResponse(handoffPreparation);
        }

        private void requestFailed(SplitRequestState request, Exception e) {
            try {
                final var abort = request.abort;
                if (abort != null) {
                    abort.run();
                }
                if (cancelled.get() == false) {
                    var currentSplit = getSplit(clusterService.state(), indexShard.shardId().getIndex());
                    advance(currentSplit == null ? new State.Idle() : initialState(currentSplit, indexShard.shardId().getId()));
                }
            } finally {
                // If this split was cancelled during preparation and before acquiring permits
                // (before `setUncancellable()`) it can be retried by the target shard, and we return a retryable exception.
                if (e instanceof TaskCancelledException) {
                    String message = String.format(
                        Locale.ROOT,
                        "Split [%s -> %s]. Split was cancelled on the source shard.",
                        indexShard.shardId(),
                        request.targetShardId
                    );
                    request.listener.onFailure(new NoShardAvailableActionException(indexShard.shardId(), message));
                } else {
                    request.listener.onFailure(e);
                }
            }
        }

        private void advanceInternal(State newState) {
            switch (newState) {
                case State.Idle ignored -> {
                    // Waits for a START_SPLIT request, see `startRequest`.
                }
                case State.CopyingCommits copyingCommits -> {
                    copyCommits(copyingCommits.request());
                }
                case State.AwaitingHandoffSlot awaitingHandoffSlot -> {
                    waitForHandoffSlot(awaitingHandoffSlot.request());
                }
                case State.FirstFlush firstFlush -> {
                    firstFlush(firstFlush.request());
                }
                case State.AcquiringPermits acquiringPermits -> {
                    acquirePermits(acquiringPermits.request());
                }
                case State.SecondFlush secondFlush -> {
                    secondFlush(secondFlush.request(), secondFlush.permits());
                }
                case State.ReadyForHandoff readyForHandoff -> {
                    readyForHandoff(readyForHandoff.request(), readyForHandoff.permits());
                }
                case State.RequestFailed requestFailed -> {
                    requestFailed(requestFailed.request(), requestFailed.exception());
                }
                case State.MonitoringTargetShards ignored -> {
                    monitorTargetShardsState();
                }
                case State.TargetShardsDone ignored -> {
                    var currentSplit = getSplit(clusterService.state(), indexShard.shardId().getIndex());
                    var shardNum = indexShard.shardId().id();
                    if (currentSplit != null
                        && currentSplit.sourceStateAtLeast(shardNum, IndexReshardingState.Split.SourceShardState.READY_FOR_CLEANUP)) {
                        // A previous instance of this shard (e.g. before a relocation) already waited out the grace period.
                        changeStateToReadyForCleanup();
                    } else {
                        /// This code already runs on generic thread pool.
                        /// We use `scheduleUnlessShuttingDown` just to implement a delay.
                        /// See [RESHARD_SPLIT_DELETE_UNOWNED_GRACE_PERIOD] for the explanation of this delay.
                        clusterService.threadPool()
                            .scheduleUnlessShuttingDown(
                                deleteUnownedDelay,
                                clusterService.threadPool().generic(),
                                this::changeStateToReadyForCleanup
                            );
                    }
                }
                case State.ReadyForCleanup ignored -> {
                    deleteUnownedData();
                }
                case State.CleanupComplete ignored -> {
                    changeStateToDone();
                }
                case State.Done ignored -> {
                    logger.info(Strings.format("Split source shard %s successfully completed split workflow", indexShard.shardId()));

                    activeSourceShards.remove(indexShard, this);
                }
                case State.Failed failed -> {
                    if (cancelled.get()) {
                        return;
                    }

                    // TODO relax logging once the feature is stable
                    logger.info("Failed to complete split source shard cleanup workflow, will retry", failed.exception);

                    // Source shards do not go through recovery during splits.
                    // As such we don't have a good place to reliably resume this workflow
                    // and risk stalling the split if a source shard fails and never recovers.
                    // We would like to play safe here and try to make progress.
                    // So with that in mind we will retry our idempotent workflow on any failure.
                    // There is no specific failure that this logic targets (at the time of writing),
                    // this is purely a "what if".
                    // Note that this is not recursive and cheap to do on the scheduler thread
                    // since we submit to generic thread pool inside `advance`.
                    clusterService.threadPool()
                        .schedule(
                            () -> advance(new State.MonitoringTargetShards()),
                            // Prevent from spinning as fast as possible.
                            TimeValue.timeValueMillis(100),
                            EsExecutors.DIRECT_EXECUTOR_SERVICE
                        );
                }
            }
        }

        private void logStateTransition(State newState) {
            if (newState instanceof State.Failed && cancelled.get()) {
                logger.info(
                    "Stopping split source shard state machine for shard {}, shard is closed. Will retry after recovery.",
                    indexShard.shardId()
                );
            }
            logger.info("Advancing split source shard state machine for shard {} to {}", indexShard.shardId(), newState);
        }

        private void validateStateTransition(State newState) {
            var validCurrentStates = newStateToValidCurrentStates.get(newState.getClass());
            if (validCurrentStates == null || validCurrentStates.contains(currentState.getClass()) == false) {
                var message = String.format(Locale.ROOT, "Unexpected split source shard state transition %s -> %s", currentState, newState);
                logger.error(message);
                assert false : message;
                throw new IllegalStateException(message);
            }
        }

        private static final Map<Class<? extends State>, Set<Class<? extends State>>> newStateToValidCurrentStates = new HashMap<>() {
            {
                put(State.Idle.class, Set.of(State.Idle.class, State.RequestFailed.class));
                // Can go `ReadyForHandoff` -> `CopyingCommits` due to retries, see `startRequest`.
                put(State.CopyingCommits.class, Set.of(State.Idle.class, State.ReadyForHandoff.class));
                put(State.AwaitingHandoffSlot.class, Set.of(State.CopyingCommits.class));
                put(State.FirstFlush.class, Set.of(State.AwaitingHandoffSlot.class));
                put(State.AcquiringPermits.class, Set.of(State.FirstFlush.class));
                put(State.SecondFlush.class, Set.of(State.AcquiringPermits.class));
                put(State.ReadyForHandoff.class, Set.of(State.SecondFlush.class));
                put(
                    State.RequestFailed.class,
                    Set.of(
                        State.CopyingCommits.class,
                        State.AwaitingHandoffSlot.class,
                        State.FirstFlush.class,
                        State.AcquiringPermits.class,
                        State.SecondFlush.class
                    )
                );
                // Can go Failed -> MonitoringTargetShards due to retries.
                // A request that fails can find that a handoff succeeded in the meantime, see `requestFailed`.
                put(
                    State.MonitoringTargetShards.class,
                    Set.of(
                        State.Idle.class,
                        State.ReadyForHandoff.class,
                        State.RequestFailed.class,
                        State.MonitoringTargetShards.class,
                        State.Failed.class
                    )
                );
                put(State.TargetShardsDone.class, Set.of(State.MonitoringTargetShards.class));
                put(State.ReadyForCleanup.class, Set.of(State.TargetShardsDone.class));
                put(State.CleanupComplete.class, Set.of(State.ReadyForCleanup.class));
                put(State.Done.class, Set.of(State.CleanupComplete.class));
                put(State.Failed.class, Set.of(State.TargetShardsDone.class, State.ReadyForCleanup.class, State.CleanupComplete.class));
            }
        };

        sealed interface State permits State.PreHandoff, State.MonitoringTargetShards, State.TargetShardsDone, State.ReadyForCleanup,
            State.CleanupComplete, State.Done, State.Failed {

            sealed interface PreHandoff extends State permits Idle, ProcessingRequest, ReadyForHandoff {}

            sealed interface ProcessingRequest extends PreHandoff permits CopyingCommits, AwaitingHandoffSlot, FirstFlush, AcquiringPermits,
                SecondFlush, RequestFailed {
                SplitRequestState request();
            }

            record Idle() implements PreHandoff {}

            record CopyingCommits(SplitRequestState request) implements ProcessingRequest {}

            record AwaitingHandoffSlot(SplitRequestState request) implements ProcessingRequest {}

            record FirstFlush(SplitRequestState request) implements ProcessingRequest {}

            record AcquiringPermits(SplitRequestState request) implements ProcessingRequest {}

            record SecondFlush(SplitRequestState request, Releasable permits) implements ProcessingRequest {
                @Override
                public String toString() {
                    return "SecondFlush[request=" + request + "]";
                }
            }

            record RequestFailed(SplitRequestState request, Exception exception) implements ProcessingRequest {}

            record ReadyForHandoff(SplitRequestState request, Releasable permits) implements PreHandoff {
                @Override
                public String toString() {
                    return "ReadyForHandoff[request=" + request + "]";
                }
            }

            record MonitoringTargetShards() implements State {}

            record TargetShardsDone() implements State {}

            record ReadyForCleanup() implements State {}

            record CleanupComplete() implements State {}

            record Done() implements State {}

            record Failed(Exception exception) implements State {}
        }

        private void monitorTargetShardsState() {
            var allTargetsAreDonePredicate = new Predicate<ClusterState>() {
                @Override
                public boolean test(ClusterState state) {
                    if (cancelled.get() || indexShard.state() == IndexShardState.CLOSED) {
                        return true;
                    }

                    if (indexShard.state() != IndexShardState.STARTED) {
                        // State can be POST_RECOVERY here because split progress tracking is set up during recovery.
                        // It's possible that the very first cluster state we observe has all targets in DONE but the recovery hasn't
                        // completed yet.
                        // We need to be STARTED to properly execute deletion of unowned documents so we'll wait for the cluster state
                        // change that sets this shard to STARTED.
                        return false;
                    }

                    IndexReshardingState.Split split = getSplit(state, indexShard.shardId().getIndex());
                    if (split == null) {
                        // The split is over. If a new instance of the shard completed it, this instance would have been removed and we
                        // would have hit one of the branches above. But it can also have been completed by this instance, whose
                        // workflow starts over when it fails after the last source shard has moved to DONE without hearing about it. It
                        // can also have been discarded, e.g. by a restore over the index. Stop waiting, and let the listener below decide.
                        return true;
                    }

                    return split.targetsDone(indexShard.shardId().getId());
                }
            };

            ClusterStateObserver.waitForState(
                clusterService,
                clusterService.threadPool().getThreadContext(),
                new ClusterStateObserver.Listener() {
                    @Override
                    public void onNewClusterState(ClusterState state) {
                        if (cancelled.get() || indexShard.state() == IndexShardState.CLOSED) {
                            return;
                        }

                        if (getSplit(state, indexShard.shardId().getIndex()) == null) {
                            logger.info("Split of source shard {} no longer exists, nothing left for it to do", indexShard.shardId());
                            activeSourceShards.remove(indexShard, SourceShardStateMachine.this);
                            return;
                        }

                        advance(new State.TargetShardsDone());
                    }

                    @Override
                    public void onClusterServiceClose() {
                        // nothing to do
                    }

                    @Override
                    public void onTimeout(TimeValue timeout) {
                        // there is no timeout
                        assert false;
                    }
                },
                allTargetsAreDonePredicate,
                null,
                logger
            );
        }

        /// Signals to the search shards that they should start rejecting search requests that do not have current shard count summary.
        /// We are going to delete unowned data in the next step and if search shards still served requests with stale summaries
        /// such requests would now return incorrect results.
        /// That is because unowned data is deleted _and_ target shards are not included in the search since the request is stale.
        private void changeStateToReadyForCleanup() {
            SubscribableListener.newForked(
                l -> client.execute(
                    TransportUpdateSplitSourceShardStateAction.TYPE,
                    new TransportUpdateSplitSourceShardStateAction.Request(
                        indexShard.shardId(),
                        indexShard.routingEntry().allocationId(),
                        IndexReshardingState.Split.SourceShardState.READY_FOR_CLEANUP
                    ),
                    // the response is empty
                    l.map(ignored -> null)
                )
            )
                // We need to observe the change we just made since we need the cluster state version to await below.
                .<ClusterState>andThen(
                    clusterService.threadPool().generic(),
                    clusterService.threadPool().getThreadContext(),
                    (stepListener, ignored) -> ClusterStateObserver.waitForState(
                        clusterService,
                        clusterService.threadPool().getThreadContext(),
                        new ClusterStateObserver.Listener() {
                            @Override
                            public void onNewClusterState(ClusterState state) {
                                if (cancelled.get()) {
                                    return;
                                }

                                stepListener.onResponse(state);
                            }

                            @Override
                            public void onClusterServiceClose() {
                                // Nothing to do, shard will be closed when the node closes.
                            }

                            @Override
                            public void onTimeout(TimeValue timeout) {
                                // There is no timeout.
                            }
                        },
                        state -> {
                            if (cancelled.get()) {
                                return true;
                            }

                            // If the index is deleted, this split has completed concurrently (maybe we've received a batch of cluster
                            // state updates) or has been discarded (a restore over the index drops its resharding metadata but keeps
                            // the index) we need to stop waiting. The next step checks which of these it is.
                            IndexReshardingState.Split split = getSplit(state, indexShard.shardId().getIndex());
                            return split == null
                                || split.getSourceShardState(indexShard.shardId().id())
                                    .ordinal() >= IndexReshardingState.Split.SourceShardState.READY_FOR_CLEANUP.ordinal();
                        },
                        // No timeout.
                        // We know we have just submitted this cluster state update,
                        // so we will either see it shortly or we are not in the cluster anymore
                        // and there is probably another instance of the shard being allocated.
                        // In the latter case we may as well wait since we are not blocking any user operations.
                        null,
                        logger
                    )
                )
                .andThen(
                    clusterService.threadPool().generic(),
                    clusterService.threadPool().getThreadContext(),
                    (stepListener, clusterState) -> {
                        Index index = indexShard.shardId().getIndex();
                        if (getSplit(clusterState, index) == null) {
                            // There is no split to clean up after. It was completed by another instance of this shard, or discarded,
                            // e.g. by a restore over the index. Cleaning up would delete documents based on a split that is gone.
                            // Eventually this shard will be closed and all split-related state will be cleaned up.
                            return;
                        }
                        var indexRoutingTable = clusterState.metadata()
                            .lookupProject(index)
                            .flatMap(pm -> Optional.ofNullable(clusterState.routingTable(pm.id()).index(index)));
                        if (indexRoutingTable.isEmpty()) {
                            // The index was deleted, nothing to do.
                            // Eventually this shard will be closed and all split-related state will be cleaned up.
                            return;
                        }

                        // If a search shard is not assigned in this cluster state then it is going to be assigned
                        // in some subsequent cluster state version.
                        // As such it will also observe the needed READY_FOR_CLEANUP state of the source shard since it is already applied
                        // in this version.
                        var assignedUnpromotableShards = indexRoutingTable.get()
                            .shard(indexShard.shardId().id())
                            .assignedUnpromotableShards();
                        if (assignedUnpromotableShards.isEmpty()) {
                            stepListener.onResponse(null);
                            return;
                        }

                        var nodes = assignedUnpromotableShards.stream()
                            .map(shardRouting -> clusterState.nodes().get(shardRouting.currentNodeId()))
                            .toArray(DiscoveryNode[]::new);
                        client.execute(
                            TransportAwaitClusterStateVersionAppliedAction.TYPE,
                            new AwaitClusterStateVersionAppliedRequest(
                                clusterState.version(),
                                // We don't need a strict timeout here since all target shards are done, and we are not delaying
                                // any impactful operations.
                                TimeValue.MINUS_ONE,
                                nodes
                            ),
                            stepListener.delegateFailure((responseHandlingListener, response) -> {
                                if (response.hasFailures()) {
                                    // We'll retry the entire workflow for simplicity.
                                    responseHandlingListener.onFailure(new ElasticsearchException("""
                                        {} Failed to await the application of READY_FOR_CLEANUP\
                                         split source shard state on search shards, will retry""", indexShard.shardId()));
                                } else {
                                    responseHandlingListener.onResponse(null);
                                }
                            })
                        );
                    }
                )
                .addListener(new StateAdvancingListener<>(new State.ReadyForCleanup()));
        }

        private void deleteUnownedData() {
            // Operates on this state machine's own shard instance. If the shard has been replaced (e.g. by a restore) the shard with the
            // same id must not be touched.
            try {
                reshardIndexService.deleteUnownedDocuments(indexShard, new StateAdvancingListener<>(new State.CleanupComplete()));
            } catch (Exception e) {
                // This runs in a task whose exceptions nobody sees, which would leave the state machine stuck silently
                advance(new State.Failed(e));
            }
        }

        private void changeStateToDone() {
            client.execute(
                TransportUpdateSplitSourceShardStateAction.TYPE,
                new TransportUpdateSplitSourceShardStateAction.Request(
                    indexShard.shardId(),
                    indexShard.routingEntry().allocationId(),
                    IndexReshardingState.Split.SourceShardState.DONE
                ),
                new StateAdvancingListener<>(new State.Done())
            );
        }

        private class StateAdvancingListener<T> implements ActionListener<T> {
            private final State nextState;

            private StateAdvancingListener(State nextState) {
                this.nextState = nextState;
            }

            @Override
            public void onResponse(T t) {
                advance(nextState);
            }

            @Override
            public void onFailure(Exception e) {
                advance(new State.Failed(e));
            }
        }
    }
}
