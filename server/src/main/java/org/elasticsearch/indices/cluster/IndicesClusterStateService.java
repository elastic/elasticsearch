/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices.cluster;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RecoverySource.Type;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardAllocationId;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterApplierService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.RunOnce;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.ShardLockObtainFailedException;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.seqno.GlobalCheckpointSyncAction;
import org.elasticsearch.index.seqno.ReplicationTracker;
import org.elasticsearch.index.seqno.RetentionLeaseSyncer;
import org.elasticsearch.index.shard.GlobalCheckpointSyncer;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.IndexShardRelocatedException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.PrimaryReplicaSyncer;
import org.elasticsearch.index.shard.PrimaryReplicaSyncer.ResyncTask;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardLongFieldRange;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.FailureStrategy;
import org.elasticsearch.indices.recovery.PeerRecoverySourceService;
import org.elasticsearch.indices.recovery.PeerRecoveryTargetService;
import org.elasticsearch.indices.recovery.RecoveryCancelledException;
import org.elasticsearch.indices.recovery.RecoveryClusterStateDelay;
import org.elasticsearch.indices.recovery.RecoveryFailedException;
import org.elasticsearch.indices.recovery.RecoveryListener;
import org.elasticsearch.indices.recovery.RecoveryMetricsCollector;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.monitor.jvm.HotThreads;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.snapshots.SnapshotShardsService;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.CLOSED;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.DELETED;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.FAILURE;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.NO_LONGER_ASSIGNED;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.REOPENED;

public class IndicesClusterStateService extends AbstractLifecycleComponent implements ClusterStateApplier {
    private static final Logger logger = LogManager.getLogger(IndicesClusterStateService.class);

    public static final Setting<TimeValue> SHARD_LOCK_RETRY_INTERVAL_SETTING = Setting.timeSetting(
        "indices.store.shard_lock_retry.interval",
        TimeValue.timeValueSeconds(1),
        Setting.Property.NodeScope
    );

    public static final Setting<TimeValue> SHARD_LOCK_RETRY_TIMEOUT_SETTING = Setting.timeSetting(
        "indices.store.shard_lock_retry.timeout",
        TimeValue.timeValueMinutes(1),
        Setting.Property.NodeScope
    );

    /**
     * Maximum number of shards to try and close concurrently. Defaults to the smaller of {@code node.processors} and {@code 10}, but can be
     * set to any positive integer.
     */
    public static final Setting<Integer> CONCURRENT_SHARD_CLOSE_LIMIT = Setting.intSetting(
        "indices.store.max_concurrent_closing_shards",
        settings -> Integer.toString(Math.min(10, EsExecutors.NODE_PROCESSORS_SETTING.get(settings).roundUp())),
        1,
        Integer.MAX_VALUE,
        Setting.Property.NodeScope
    );

    /// Enable / disable local retry functionality on recovery failure. When `false`, [FailureStrategy#RETRY]
    /// will be treated as [FailureStrategy#FAIL_SEND] by [ShardRecoveryListener].
    public static final Setting<Boolean> INDICES_RECOVERY_LOCAL_RETRY_SETTING = Setting.boolSetting(
        "indices.recovery.local_retry",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<TimeValue> SLOW_APPLY_LOGGING_THRESHOLD_SETTING = Setting.timeSetting(
        "indices.cluster_state_service.slow_apply_logging_threshold",
        TimeValue.timeValueSeconds(2),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    final AllocatedIndices<? extends Shard, ? extends AllocatedIndex<? extends Shard>> indicesService;
    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final PeerRecoveryTargetService recoveryTargetService;
    private final ShardStateAction shardStateAction;

    private final Settings settings;

    private enum ShardFailureType {
        FAILED,
        RECOVERY_CANCELLED
    }

    /// The lifecycle state of an attempt to get one shard allocation created locally.
    // Public for testing
    public sealed interface PendingAllocationState {
        long primaryTerm();

        int localRecoveryRetries();

        /// Marks exclusive ownership of a shard creation attempt: once claimed, nothing else claims or
        /// recreates this allocation until it resolves or the allocation itself goes stale. Lifecycle
        /// covers [#createShardWhenLockAvailable] (including any shard-lock-retry continuation) and the
        /// whole recovery until it terminates in [RecoveryListener#onRecoveryDone]/[RecoveryListener#onRecoveryFailure].
        ///
        /// Each instance is an *identity* ticket that determines if "I'm still the owner of this attempt" --
        /// [ShardRecoveryListener] and the lock-wait continuation ([#createShardWhenLockAvailable]) compare
        /// it against the current map entry by reference before acting.
        ///
        /// This is a final class rather than a record: `pendingAllocationStates.remove(key, ticket)` must match this
        /// exact instance (by reference), and records use value equality.
        final class InFlight implements PendingAllocationState {
            private final long startTimeMillis;
            private final int localRecoveryRetries;
            private final long primaryTerm;

            InFlight(long startTimeMillis, int localRecoveryRetries, long primaryTerm) {
                this.startTimeMillis = startTimeMillis;
                this.localRecoveryRetries = localRecoveryRetries;
                this.primaryTerm = primaryTerm;
            }

            long startTimeMillis() {
                return startTimeMillis;
            }

            @Override
            public int localRecoveryRetries() {
                return localRecoveryRetries;
            }

            @Override
            public long primaryTerm() {
                return primaryTerm;
            }

            @Override
            public String toString() {
                return "InFlight{startTimeMillis="
                    + startTimeMillis
                    + ", localRecoveryRetries="
                    + localRecoveryRetries
                    + ", primaryTerm="
                    + primaryTerm
                    + ", ticket="
                    + Integer.toHexString(System.identityHashCode(this))
                    + '}';
            }
        }

        /// No attempt is currently running; the next [createShard] for this allocation should use
        /// this retry count. Put on [FailureStrategy#RETRY] in [#handleRecoveryFailure].
        /// Hold primaryTerm so that [updatePendingAllocationTracker] can correctly cleanup stale ticket.
        record AwaitingRecoveryRetry(int localRecoveryRetries, long primaryTerm) implements PendingAllocationState {}

        /// A local attempt just concluded -- recovery succeeded and [RecoveryListener#onRecoveryDone] sent
        /// `shardStarted`, a failure was handled without a local retry ([FailureStrategy#FAIL_SILENT]), or the
        /// recovery was aborted because something else already closed the shard ([FailureStrategy#ABORT]) -- but
        /// this node's own cluster state hasn't yet caught up to reflect that outcome. Retains the retry count for
        /// [#getLocalRecoveryRetryCount] during that gap, so the health report doesn't briefly look healthier than it
        /// is. Unlike [AwaitingRecoveryRetry], nothing is scheduled to continue this attempt: a later [createShard]
        /// for this allocation is free to proceed (this doesn't block, unlike [FailureReported]) but starts its own
        /// count from zero, since this ticket doesn't represent a continuation of the same attempt.
        record AttemptConcluded(int localRecoveryRetries, long primaryTerm) implements PendingAllocationState {}

        /// Failure has been (or is being) reported to master; will prevent shard creation for this allocation until removed.
        /// Only cleared when shard allocation becomes stale through a cluster state update.
        ///
        /// For a [FailureStrategy#FAIL_SILENT_AND_BLOCK] failure, the master has not been sent the failure by [IndicesClusterStateService],
        /// because it is expected to learn of it by some other route. The entry still prevents shard creation, and if a later cluster state
        /// still assigns the allocation then [#updatePendingAllocationTracker] sends the failure then, like it does for any other entry
        /// which master has not yet acted on.
        ///
        /// Carries forward the retry count this allocation had at the moment of escalation, so the health tracker doesn't drop to 0 while
        /// master is still catching up with this failure -- otherwise a shard that was already reporting retries could briefly look fully
        /// healthy again right before master marks it failed.
        record FailureReported(ShardRouting routing, long primaryTerm, ShardFailureType failureType, int localRecoveryRetries)
            implements
                PendingAllocationState {}
    }

    /// Keyed by allocation id (not just ShardId) so a new allocation of a shard can never collide with, or
    /// be confused for, bookkeeping left behind by a previous allocation of the same shard. The primary term
    /// lives in the value, not the key, so it can differentiate creation attempts that don't change
    /// allocation id (e.g. a primary reassigned with the same allocation id after a recovery failed, or a
    /// restore from snapshot that reused allocation id).
    // Visible for tests
    final ConcurrentMap<ShardAllocationId, PendingAllocationState> pendingAllocationStates = ConcurrentCollections.newConcurrentMap();

    /// Whether this shard has a live ticket that matches the predicate. Used by tests outside this package,
    /// which cannot see [pendingAllocationStates].
    public boolean hasAllocationState(ShardId shardId, Predicate<PendingAllocationState> predicate) {
        return pendingAllocationStates.entrySet()
            .stream()
            .anyMatch(entry -> entry.getKey().shardId().equals(shardId) && predicate.test(entry.getValue()));
    }

    /// Local recovery retry count for the shard allocation identified by `routing`, which must be
    /// assigned to this node. The tickets in [pendingAllocationStates] cover the whole recovery range,
    /// even when the [Shard] is non-existent (retry window, after shard failure, after recovery) and while
    /// we are waiting for our local cluster state to reflect a shard has started or has been removed.
    public int getLocalRecoveryRetryCount(ShardRouting routing) {
        final PendingAllocationState pending = pendingAllocationStates.get(ShardAllocationId.fromRouting(routing));
        return pending == null ? 0 : pending.localRecoveryRetries();
    }

    private final RepositoriesService repositoriesService;

    private final FailedShardHandler failedShardHandler = new FailedShardHandler();

    private final List<IndexEventListener> buildInIndexListener;
    private final PrimaryReplicaSyncer primaryReplicaSyncer;
    private final RetentionLeaseSyncer retentionLeaseSyncer;
    private final NodeClient client;
    private final TimeValue shardLockRetryInterval;
    private final TimeValue shardLockRetryTimeout;
    private volatile boolean localRecoveryRetryEnabled;

    /// Stats of the ICSS applyClusterState in progress, or `null` outside of [#doApplyClusterState].
    @Nullable
    private ICSSApplyStats applyStats;
    private volatile TimeValue slowApplyLoggingThreshold = SLOW_APPLY_LOGGING_THRESHOLD_SETTING.getDefault(Settings.EMPTY);

    private final Executor shardCloseExecutor;

    @Inject
    public IndicesClusterStateService(
        final Settings settings,
        final IndicesService indicesService,
        final ClusterService clusterService,
        final ThreadPool threadPool,
        final PeerRecoveryTargetService recoveryTargetService,
        final ShardStateAction shardStateAction,
        final RepositoriesService repositoriesService,
        final SearchService searchService,
        final PeerRecoverySourceService peerRecoverySourceService,
        final SnapshotShardsService snapshotShardsService,
        final PrimaryReplicaSyncer primaryReplicaSyncer,
        final RetentionLeaseSyncer retentionLeaseSyncer,
        final NodeClient client,
        final RecoveryMetricsCollector recoveryMetricsCollector
    ) {
        this(
            settings,
            (AllocatedIndices<? extends Shard, ? extends AllocatedIndex<? extends Shard>>) indicesService,
            clusterService,
            threadPool,
            recoveryTargetService,
            shardStateAction,
            repositoriesService,
            searchService,
            peerRecoverySourceService,
            snapshotShardsService,
            primaryReplicaSyncer,
            retentionLeaseSyncer,
            client,
            recoveryMetricsCollector
        );
    }

    // for tests
    IndicesClusterStateService(
        final Settings settings,
        final AllocatedIndices<? extends Shard, ? extends AllocatedIndex<? extends Shard>> indicesService,
        final ClusterService clusterService,
        final ThreadPool threadPool,
        final PeerRecoveryTargetService recoveryTargetService,
        final ShardStateAction shardStateAction,
        final RepositoriesService repositoriesService,
        final SearchService searchService,
        final PeerRecoverySourceService peerRecoverySourceService,
        final SnapshotShardsService snapshotShardsService,
        final PrimaryReplicaSyncer primaryReplicaSyncer,
        final RetentionLeaseSyncer retentionLeaseSyncer,
        final NodeClient client,
        final RecoveryMetricsCollector recoveryMetricsCollector
    ) {
        this.settings = settings;
        this.buildInIndexListener = Arrays.asList(
            peerRecoverySourceService,
            recoveryTargetService,
            searchService,
            snapshotShardsService,
            recoveryMetricsCollector
        );
        this.indicesService = indicesService;
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.recoveryTargetService = recoveryTargetService;
        this.shardStateAction = shardStateAction;
        this.repositoriesService = repositoriesService;
        this.primaryReplicaSyncer = primaryReplicaSyncer;
        this.retentionLeaseSyncer = retentionLeaseSyncer;
        this.client = client;
        this.shardLockRetryInterval = SHARD_LOCK_RETRY_INTERVAL_SETTING.get(settings);
        this.shardLockRetryTimeout = SHARD_LOCK_RETRY_TIMEOUT_SETTING.get(settings);
        this.shardCloseExecutor = new ShardCloseExecutor(settings, threadPool.generic());
        // setting only registered in tests today
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(INDICES_RECOVERY_LOCAL_RETRY_SETTING, b -> localRecoveryRetryEnabled = b);
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(SLOW_APPLY_LOGGING_THRESHOLD_SETTING, v -> slowApplyLoggingThreshold = v);
    }

    @Override
    protected void doStart() {
        // Doesn't make sense to manage shards on non-data nodes
        if (DiscoveryNode.canContainData(settings)) {
            clusterService.addHighPriorityApplier(this);
        }
    }

    @Override
    protected void doStop() {
        if (DiscoveryNode.canContainData(settings)) {
            clusterService.removeApplier(this);
        }
    }

    @Override
    protected void doClose() {}

    /**
     * Completed when all the shards removed by earlier-applied cluster states have fully closed.
     * <p>
     * Kind of a hack tbh, we can't be sure the shard locks are fully released when this is completed so there's all sorts of retries and
     * other lenience to handle that. It'd be better to wait for the shard locks to be released and then delete the data. See #74149.
     */
    private volatile SubscribableListener<Void> lastClusterStateShardsClosedListener = SubscribableListener.nullSuccess();

    // HACK used to avoid chaining too many ref counting listeners, hence avoiding stack overflow exceptions
    private int shardsClosedListenerChainLength = 0;
    private volatile boolean closingMoreShards;

    @Nullable // if not currently applying a cluster state
    private RefCountingRunnable currentClusterStateShardsClosedRefs;

    /// Acquire a reference which prevents [#onClusterStateShardsClosed] actions from running until it is closed (exactly once, on any
    /// thread). Closing a shard or index never fails (a failure to close is logged by whatever closed it), so a [Releasable] suffices
    /// here, and nothing can fail the tracking of all the earlier cluster states' shards.
    // protected for tests
    protected Releasable getShardsClosedReleasable() {
        assert ThreadPool.assertCurrentThreadPool(ClusterApplierService.CLUSTER_UPDATE_THREAD_NAME);
        if (currentClusterStateShardsClosedRefs == null) {
            assert false : "not currently applying cluster state";
            return () -> {};
        } else {
            closingMoreShards = true;
            return currentClusterStateShardsClosedRefs.acquire();
        }
    }

    // package private for tests
    boolean getLocalRecoveryRetryEnabled() {
        return localRecoveryRetryEnabled;
    }

    /**
     * @param action Action to run when all the shards removed by earlier-applied cluster states have fully closed. May run on the calling
     *               thread, or on the thread that completed the closing of the last such shard.
     */
    public void onClusterStateShardsClosed(Runnable action) {
        lastClusterStateShardsClosedListener.andThenAccept(ignored -> action.run());
    }

    @Override
    public synchronized void applyClusterState(final ClusterChangedEvent event) {
        final var previousShardsClosedListener = lastClusterStateShardsClosedListener;
        final var shardsClosedListener = new SubscribableListener<Void>();
        lastClusterStateShardsClosedListener = shardsClosedListener;
        currentClusterStateShardsClosedRefs = new RefCountingRunnable(() -> shardsClosedListener.onResponse(null));
        try {
            // HACK: chain listeners but avoid too deep of a stack
            {
                if (previousShardsClosedListener.isDone()) {
                    shardsClosedListenerChainLength = 0;
                }
                previousShardsClosedListener.addListener(
                    ActionListener.releasing(currentClusterStateShardsClosedRefs.acquire()),
                    // Sometimes fork the listener on a different thread.
                    // Chaining too many listeners might trigger a stackoverflow exception on the thread that eventually gets to
                    // execute them all (because the last thread that decreases the ref count to 0 of a {@link RefCountingRunnable}
                    // also executes its listeners, which in turn might decrease the ref count to 0 of another
                    // {@link RefCountingRunnable}, again executing its listeners, etc...).
                    shardsClosedListenerChainLength++ < 8 ? EsExecutors.DIRECT_EXECUTOR_SERVICE : threadPool.generic(),
                    null
                );
                if (shardsClosedListenerChainLength >= 8) {
                    shardsClosedListenerChainLength = 0;
                }
                // reset the variable before applying the cluster state
                closingMoreShards = false;
            }
            doApplyClusterState(event);
        } finally {
            currentClusterStateShardsClosedRefs.close();
            currentClusterStateShardsClosedRefs = null;
            // HACK
            if (closingMoreShards == false) {
                // avoids chaining when no shard has been closed after applying this cluster state
                lastClusterStateShardsClosedListener = previousShardsClosedListener;
                if (shardsClosedListenerChainLength > 0) {
                    shardsClosedListenerChainLength--;
                }
            }
        }
    }

    // protected for tests
    protected void doApplyClusterState(final ClusterChangedEvent event) {
        if (lifecycle.started() == false) {
            return;
        }

        final ClusterState state = event.state();

        final DiscoveryNode currentMaster = state.nodes().getMasterNode();
        if (currentMaster != null && event.masterChanged()) {
            // master node changed, clear request deduplicator so we send out new state update requests right away without waiting for
            // the in-flight ones to fail first
            shardStateAction.clearRemoteShardRequestDeduplicator();
        }

        // we need to clean the shards and indices we have on this node, since we
        // are going to recover them again once state persistence is disabled (no master / not recovered)
        // TODO: feels hacky, a block disables state persistence, and then we clean the allocated shards, maybe another flag in blocks?
        if (state.blocks().disableStatePersistence()) {
            // Every index is about to be torn down, so no in-progress creation ticket can still be valid.
            // FailureReported entries track what master has been told, not a local shard, so they remain
            // valid regardless and are left alone here.
            // Sweep the tickets before removing the shards for internal consistency in IndicesClusterStateService
            // (updatePendingAllocationTracker runs first in normal operations).
            int evicted = 0;
            for (final var iterator = pendingAllocationStates.entrySet().iterator(); iterator.hasNext();) {
                if (iterator.next().getValue() instanceof PendingAllocationState.FailureReported == false) {
                    iterator.remove();
                    evicted++;
                }
            }
            logger.debug("clearing [{}] pending allocation states: state persistence disabled", evicted);
            for (AllocatedIndex<? extends Shard> indexService : indicesService) {
                // also cleans shards
                indicesService.removeIndex(
                    indexService.getIndexSettings().getIndex(),
                    NO_LONGER_ASSIGNED,
                    "cleaning index (disabled block persistence)",
                    shardCloseExecutor,
                    getShardsClosedReleasable()
                );
            }
            return;
        }

        final var stats = new ICSSApplyStats();
        applyStats = stats;
        stats.begin();
        try {
            // built lazily and memoized on the cluster state, so this is only expensive if no earlier applier needed it
            stats.routingNodesNanos = ICSSApplyStats.timeNanos(state::getRoutingNodes);

            stats.updatePendingAllocationTrackerNanos = ICSSApplyStats.timeNanos(() -> updatePendingAllocationTracker(state));

            // also deletes shards of deleted indices
            stats.deleteIndicesNanos = ICSSApplyStats.timeNanos(() -> deleteIndices(event));

            // also removes shards of removed indices
            stats.removeIndicesAndShardsNanos = ICSSApplyStats.timeNanos(() -> removeIndicesAndShards(event));

            // can also fail shards, but these are then guaranteed to be in pendingAllocationStates
            stats.updateIndicesNanos = ICSSApplyStats.timeNanos(() -> updateIndices(event));

            stats.createIndicesAndUpdateShardsNanos = ICSSApplyStats.timeNanos(() -> createIndicesAndUpdateShards(state));
        } finally {
            stats.end();
            applyStats = null;
        }
        stats.log(event, slowApplyLoggingThreshold);
    }

    /**
     * Removes pending-allocation-state entries no longer allocated to this node, or re-allocated under a
     * different allocation id or primary term. {@link PendingAllocationState.InFlight},
     * {@link PendingAllocationState.AwaitingRecoveryRetry}, and {@link PendingAllocationState.AttemptConcluded}
     * entries are also removed once their allocation stops initializing, since their lifecycle only makes sense
     * up until the shard is started.
     * For {@link PendingAllocationState.FailureReported} entries, either drops the entry once
     * master has processed the failure, or resends it if master hasn't yet -- the initial failure report
     * is sent separately, from {@link #createIndicesAndUpdateShards}, except for a
     * {@link FailureStrategy#FAIL_SILENT_AND_BLOCK} failure, for which the master learns of the failure by another route (the
     * cancellation response) and this only re-sends it if master has not acted on it.
     *
     * @param state new cluster state
     */
    private void updatePendingAllocationTracker(final ClusterState state) {
        RoutingNode localRoutingNode = state.getRoutingNodes().node(state.nodes().getLocalNodeId());
        if (localRoutingNode == null) {
            logger.debug(
                "clearing all [{}] pending allocation states: node no longer in the routing table",
                pendingAllocationStates.size()
            );
            pendingAllocationStates.clear();
            return;
        }

        DiscoveryNode masterNode = state.nodes().getMasterNode();

        // Collect fail shard resend actions here so we send them outside synchronized block
        final List<Runnable> resendActions = new ArrayList<>();
        synchronized (pendingAllocationStates) {
            // Synchronized so the read-then-evict below is atomic with onRecoveryDone/onRecoveryFailure(ABORT)
            for (final var entry : pendingAllocationStates.entrySet()) {
                final ShardAllocationId key = entry.getKey();
                final ShardRouting currentRouting = localRoutingNode.getByShardId(key.shardId());
                Runnable resendAction = null;
                switch (entry.getValue()) {
                    case PendingAllocationState.InFlight ticket -> evictIfAttemptStale(key, ticket, currentRouting, state);
                    case PendingAllocationState.AwaitingRecoveryRetry ticket -> evictIfAttemptStale(key, ticket, currentRouting, state);
                    case PendingAllocationState.AttemptConcluded ticket -> evictIfAttemptStale(key, ticket, currentRouting, state);
                    case PendingAllocationState.FailureReported ticket -> resendAction = evictOrResendFailure(
                        key,
                        ticket,
                        currentRouting,
                        state,
                        masterNode
                    );
                }
                if (resendAction != null) {
                    resendActions.add(resendAction);
                }
            }
        }
        resendActions.forEach(Runnable::run);
    }

    private void evictIfAttemptStale(
        ShardAllocationId key,
        PendingAllocationState ticket,
        @Nullable ShardRouting currentRouting,
        ClusterState state
    ) {
        assert Thread.holdsLock(this);
        assert Thread.holdsLock(pendingAllocationStates);
        // Normally master only moves an allocation to STARTED after we send shardStarted for that exact
        // allocation id, which we never do while this ticket is held. But a shardStarted send can outlive
        // the attempt that issued it: ShardStateAction retries it across a master failover, and if
        // cluster.no_master_block: all wipes this node's local shards and pendingAllocationStates in the
        // meantime, a fresh ticket for a new attempt on the same allocation id can already be held by the
        // time that stale, retried shardStarted lands on the new master and marks it STARTED. So
        // currentRouting not initializing here isn't actually impossible, just stale.
        // The shard will be failed later on by IndexShard.updateShardState.
        if (currentRouting == null
            || currentRouting.allocationId().getId().equals(key.allocationId()) == false
            || currentRouting.initializing() == false) {
            logger.debug("{} evicting stale {} ticket: allocation no longer current", key, ticket);
            pendingAllocationStates.remove(key, ticket);
            return;
        }
        final Optional<IndexMetadata> indexMetadata = state.metadata().findIndex(key.shardId().getIndex());
        assert indexMetadata.isPresent() : "index metadata missing for current routing [" + currentRouting + "]";
        Optional<Long> currentPrimaryTerm = indexMetadata.map(metadata -> metadata.primaryTerm(key.shardId().id()));
        assert currentPrimaryTerm.get() >= ticket.primaryTerm() : "primary term went backwards for shard [" + key.shardId() + "]";
        if (currentPrimaryTerm.get() > ticket.primaryTerm()) {
            // Primary term advanced, treated as a new allocation
            logger.debug(
                "{} evicting stale {} ticket: primary term advanced from {} to {}",
                key,
                ticket,
                ticket.primaryTerm(),
                currentPrimaryTerm.get()
            );
            pendingAllocationStates.remove(key, ticket);
        }
    }

    /// Evicts a stale [PendingAllocationState.FailureReported] ticket, or decides a resend to master is needed
    /// and returns it as a [Runnable] to dispatch.
    @Nullable
    private Runnable evictOrResendFailure(
        ShardAllocationId key,
        PendingAllocationState.FailureReported ticket,
        @Nullable ShardRouting currentRouting,
        ClusterState state,
        DiscoveryNode masterNode
    ) {
        assert Thread.holdsLock(this);
        assert Thread.holdsLock(pendingAllocationStates);
        if (currentRouting == null || currentRouting.allocationId().getId().equals(key.allocationId()) == false) {
            logger.debug("{} evicting stale {} ticket: allocation no longer current", key, ticket);
            pendingAllocationStates.remove(key, ticket);
            return null;
        }
        final Optional<IndexMetadata> indexMetadata = state.metadata().findIndex(key.shardId().getIndex());
        Optional<Long> currentPrimaryTerm = indexMetadata.map(metadata -> metadata.primaryTerm(key.shardId().id()));
        if (indexMetadata.isEmpty() || currentPrimaryTerm.get() > ticket.primaryTerm()) {
            // Index was deleted, or the master already processed the failure and bumped the primary term.
            // Either way, the entry is stale and can be discarded.
            logger.debug(
                "{} evicting stale {} ticket: {}",
                key,
                ticket,
                indexMetadata.isEmpty() ? "index deleted" : "master already bumped primary term"
            );
            pendingAllocationStates.remove(key, ticket);
            return null;
        } else if (masterNode != null) {
            // Every FailureReported entry has already been reported to master (as a shard-failed request for FAIL_SEND, or via the
            // cancellation response for FAIL_SILENT_AND_BLOCK). If a cluster state still assigns this allocation, so master has not acted
            // on the failure, either because of a delay or because e.g. a message was lost. Either way, re-sending is safe because this
            // node has already failed and removed its copy of the shard, and master ignores a failure for an allocation which no longer
            // exists.
            //
            // TODO: remove this? Is resending shard failures the responsibility of shardStateAction?
            String message = "master " + masterNode + " has not removed previously failed shard. resending shard failure";
            final Exception resendFailure = ticket.failureType() == ShardFailureType.RECOVERY_CANCELLED
                ? new RecoveryCancelledException(key.shardId(), null, state.nodes().getLocalNode())
                : null;
            return () -> {
                logger.trace("[{}] re-sending failed shard [{}], reason [{}]", key.shardId(), ticket.routing(), message);
                shardStateAction.localShardFailed(ticket.routing(), message, resendFailure, ActionListener.noop(), state);
            };
        }
        return null;
    }

    @Nullable
    private static ShardRouting getCurrentRouting(ShardAllocationId key, ClusterState state) {
        RoutingNode localRoutingNode = state.getRoutingNodes().node(state.nodes().getLocalNodeId());
        return localRoutingNode == null ? null : localRoutingNode.getByShardId(key.shardId());
    }

    // overrideable by tests
    protected void updateGlobalCheckpointForShard(final ShardId shardId) {
        final ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignore = threadContext.stashContext()) {
            threadContext.markAsSystemContext();
            client.execute(
                GlobalCheckpointSyncAction.TYPE,
                new GlobalCheckpointSyncAction.Request(shardId),
                ActionListener.wrap(r -> {}, e -> {
                    if (ExceptionsHelper.unwrap(e, AlreadyClosedException.class, IndexShardClosedException.class) == null) {
                        logger.info(() -> format("%s global checkpoint sync failed", shardId), e);
                    }
                })
            );
        }
    }

    /**
     * Deletes indices (with shard data).
     *
     * @param event cluster change event
     */
    private void deleteIndices(final ClusterChangedEvent event) {
        final ClusterState previousState = event.previousState();
        final ClusterState state = event.state();
        final String localNodeId = state.nodes().getLocalNodeId();
        assert localNodeId != null;

        for (Index index : event.indicesDeleted()) {
            if (logger.isDebugEnabled()) {
                logger.debug("[{}] cleaning index, no longer part of the metadata", index);
            }
            final Optional<ProjectMetadata> project = previousState.metadata().lookupProject(index);
            AllocatedIndex<? extends Shard> indexService = indicesService.indexService(index);
            final IndexSettings indexSettings;
            final SubscribableListener<Void> indexServiceClosedListener;
            if (indexService != null) {
                indexSettings = indexService.getIndexSettings();
                final long removeIndexStartNanos = System.nanoTime();
                indexServiceClosedListener = SubscribableListener.newForked(
                    l -> indicesService.removeIndex(
                        index,
                        DELETED,
                        "index no longer part of the metadata",
                        shardCloseExecutor,
                        () -> l.onResponse(null)
                    )
                );
                applyStats.record(ICSSApplyStats.Op.REMOVE_DELETED_INDEX, index, removeIndexStartNanos);
            } else if (project.isPresent() && project.get().hasIndex(index)) {
                // The deleted index was part of the previous cluster state, but not loaded on the local node
                indexServiceClosedListener = SubscribableListener.nullSuccess();
                final IndexMetadata metadata = project.get().index(index);
                indexSettings = new IndexSettings(metadata, settings);
                final var projectId = project.get().id();
                final long deleteUnassignedStartNanos = System.nanoTime();
                indicesService.deleteUnassignedIndex(
                    "deleted index in project [" + projectId + "] was not assigned to local node",
                    metadata,
                    state.metadata().projects().get(projectId)
                );
                applyStats.record(ICSSApplyStats.Op.DELETE_UNASSIGNED_INDEX, index, deleteUnassignedStartNanos);
            } else {
                // The previous cluster state's metadata also does not contain the index,
                // which is what happens on node startup when an index was deleted while the
                // node was not part of the cluster. In this case, try reading the index
                // metadata from disk. If its not there, there is nothing to delete.
                // First, though, verify the precondition for applying this case by
                // asserting that either this index is already in the graveyard, or the
                // previous cluster state is not initialized/recovered.
                assert state.metadata().projects().values().stream().anyMatch(p -> p.indexGraveyard().containsIndex(index))
                    || previousState.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK);
                indexServiceClosedListener = SubscribableListener.nullSuccess();
                final long verifyDeletedStartNanos = System.nanoTime();
                final IndexMetadata metadata = indicesService.verifyIndexIsDeleted(index, event.state());
                applyStats.record(ICSSApplyStats.Op.VERIFY_INDEX_IS_DELETED, index, verifyDeletedStartNanos);
                if (metadata != null) {
                    indexSettings = new IndexSettings(metadata, settings);
                } else {
                    indexSettings = null;
                }
            }
            if (indexSettings != null) {
                indexServiceClosedListener.andThenAccept(ignored -> threadPool.generic().execute(new AbstractRunnable() {
                    @Override
                    public void onFailure(Exception e) {
                        logger.warn(() -> "[" + index + "] failed to complete pending deletion for index", e);
                    }

                    @Override
                    protected void doRun() throws Exception {
                        final TimeValue timeout = TimeValue.timeValueMinutes(30);
                        try {
                            // we are waiting until we can lock the index / all shards on the node and then we ack the delete of the store
                            // to the master. If we can't acquire the locks here immediately there might be a shard of this index still
                            // holding on to the lock due to a "currently canceled recovery" or so. The shard will delete itself BEFORE the
                            // lock is released so it's guaranteed to be deleted by the time we get the lock
                            indicesService.processPendingDeletes(index, indexSettings, timeout);
                        } catch (ShardLockObtainFailedException exc) {
                            logger.warn(
                                Strings.format("[%s] failed to lock all shards for index - timed out after [%s]]", index, timeout),
                                exc
                            );
                        } catch (InterruptedException e) {
                            logger.warn("[{}] failed to lock all shards for index - interrupted", index);
                        }
                    }

                    @Override
                    public String toString() {
                        return "processPendingDeletes[" + index + "]";
                    }
                }));
                indexServiceClosedListener.addListener(ActionListener.releasing(getShardsClosedReleasable()));
            }
        }
    }

    /**
     * Detects a change, between two {@link IndexMetadata} instances for the same open index, to the cluster-state-level
     * {@link IndexMetadata#SETTING_HISTORY_UUID} setting. This is useful because it lets us know if an in-place snapshot restore is being
     * attempted. Today, a snapshot restore is the only thing that writes the SETTING_HISTORY_UUID setting onto an index that a node already
     * has open. A restore assigns the destination a new history UUID (see {@code RestoreService#restoreOverExistingIndex}) while preserving
     * its index UUID.
     *
     * @param existingMetadata the metadata backing the index service currently loaded on this node
     * @param newIndexMetadata the metadata for the same {@link Index}, i.e. with the same index UUID, in the new cluster state
     */
    private static boolean isRestoreHistoryUuidTransition(IndexMetadata existingMetadata, IndexMetadata newIndexMetadata) {
        assert existingMetadata.getIndexUUID().equals(newIndexMetadata.getIndexUUID())
            : "expected the same index but got [" + existingMetadata.getIndex() + "] and [" + newIndexMetadata.getIndex() + "]";
        if (newIndexMetadata.getState() != IndexMetadata.State.OPEN) {
            return false;
        }
        return historyUUID(existingMetadata).equals(historyUUID(newIndexMetadata)) == false;
    }

    /**
     * @return whether any shard of {@code index} has a primary with a {@link RecoverySource.SnapshotRecoverySource} in {@code state},
     * i.e. whether a restore is actually in progress for it. Used only to assert the precondition described on
     * {@link #isRestoreHistoryUuidTransition}: that restore is currently the only thing that can trigger that transition. If this ever
     * trips, some other operation has started writing {@link IndexMetadata#SETTING_HISTORY_UUID} onto an already-open index, and this
     * transition's assumptions (and its {@link IndexRemovalReason#REOPENED} choice) need to be revisited for that case too.
     */
    private static boolean hasSnapshotRecoverySource(ClusterState state, ProjectId projectId, Index index) {
        final IndexRoutingTable indexRoutingTable = state.routingTable(projectId).index(index);
        if (indexRoutingTable == null) {
            return false;
        }
        for (int shard = 0; shard < indexRoutingTable.size(); shard++) {
            if (indexRoutingTable.shard(shard).primaryShard().recoverySource() instanceof RecoverySource.SnapshotRecoverySource) {
                return true;
            }
        }
        return false;
    }

    private static String historyUUID(IndexMetadata indexMetadata) {
        return indexMetadata.getSettings().get(IndexMetadata.SETTING_HISTORY_UUID, IndexMetadata.INDEX_UUID_NA_VALUE);
    }

    /**
     * Removes indices that have no shards allocated to this node or indices whose state has changed. This does not delete the shard data
     * as we wait for enough shard copies to exist in the cluster before deleting shard data (triggered by
     * {@link org.elasticsearch.indices.store.IndicesStore}).
     * Also removes shards that are currently loaded by indicesService but have disappeared from the routing table of the current node.
     *
     * @param event the cluster changed event
     */
    private void removeIndicesAndShards(final ClusterChangedEvent event) {
        final ClusterState state = event.state();
        final String localNodeId = state.nodes().getLocalNodeId();
        assert localNodeId != null;

        RoutingNode localRoutingNode = state.getRoutingNodes().node(localNodeId);
        for (AllocatedIndex<? extends Shard> indexService : indicesService) {
            final Index index = indexService.getIndexSettings().getIndex();
            final Optional<ProjectMetadata> project = state.metadata().lookupProject(index);
            final IndexMetadata indexMetadata = project.map(proj -> proj.index(index)).orElse(null);
            final IndexMetadata existingMetadata = indexService.getIndexSettings().getIndexMetadata();

            IndexRemovalReason reason = null;
            boolean cleanUpRemovedShards = false;
            if (indexMetadata != null && indexMetadata.getState() != existingMetadata.getState()) {
                reason = indexMetadata.getState() == IndexMetadata.State.CLOSE ? CLOSED : REOPENED;
            } else if (indexMetadata != null && isRestoreHistoryUuidTransition(existingMetadata, indexMetadata)) {
                assert hasSnapshotRecoverySource(state, project.get().id(), index)
                    : "history UUID changed for open index "
                        + index
                        + " without a snapshot-recovery shard; today only restore does this, see #isRestoreHistoryUuidTransition";
                // We assign the reason "REOPENED" here despite the fact that the index has not actually been closed. This is the closest
                // IndexRemovalReason we have available, and it results in the expected behavior -- the shards are preserved on disk.
                // NO_LONGER_ASSIGNED might seem closer to what we want, but
                // {@link org.elasticsearch.search.SearchService#afterIndexRemoved} does not free open search contexts for
                // NO_LONGER_ASSIGNED, which would result in search contexts continuing to operate on data the user is attempting to
                // replace.
                reason = REOPENED;
            } else if (localRoutingNode == null || localRoutingNode.hasIndex(index) == false) {
                // if the cluster change indicates a brand new cluster, we only want
                // to remove the in-memory structures for the index and not delete the
                // contents on disk because the index will later be re-imported as a
                // dangling index
                assert indexMetadata != null || event.isNewCluster()
                    : "index "
                        + index
                        + " does not exist in the cluster state, it should either have been deleted or the cluster must be new";
                reason = indexMetadata != null && indexMetadata.getState() == IndexMetadata.State.CLOSE ? CLOSED : NO_LONGER_ASSIGNED;
            }

            // A restore (over an open or a closed index) may have reduced the shard count. If this node keeps shards of the index then the
            // cleanup happens when the index service is recreated (see createIndicesAndUpdateShards), otherwise nothing else would ever
            // remove the stores of the removed shards.
            if (reason != null
                && indexMetadata != null
                && indexMetadata.getNumberOfShards() < existingMetadata.getNumberOfShards()
                && historyUUID(existingMetadata).equals(historyUUID(indexMetadata)) == false
                && (localRoutingNode == null || localRoutingNode.hasIndex(index) == false)) {
                cleanUpRemovedShards = true;
            }

            if (reason != null) {
                logger.debug("{} removing index ({})", index, reason);
                final long removeIndexStartNanos = System.nanoTime();
                indicesService.removeIndex(
                    index,
                    reason,
                    "removing index (" + reason + ")",
                    shardCloseExecutor,
                    getShardsClosedReleasable()
                );
                applyStats.record(ICSSApplyStats.Op.REMOVE_INDEX, index, removeIndexStartNanos);
                if (cleanUpRemovedShards) {
                    deleteStoresOfShardsOutsideIndexRange(indexMetadata);
                }
            } else {
                // remove shards based on routing nodes (no deletion of data)
                for (Shard shard : indexService) {
                    ShardRouting currentShardRouting = shard.routingEntry();
                    ShardId shardId = currentShardRouting.shardId();
                    ShardRouting newShardRouting = localRoutingNode.getByShardId(shardId);
                    if (newShardRouting == null) {
                        // we can just remove the shard without cleaning it locally, since we will clean it in IndicesStore
                        // once all shards are allocated
                        logger.debug("{} removing shard (not allocated)", shardId);
                        final long removeShardStartNanos = System.nanoTime();
                        indexService.removeShard(
                            shardId.id(),
                            "removing shard (not allocated)",
                            shardCloseExecutor,
                            getShardsClosedReleasable()
                        );
                        applyStats.record(ICSSApplyStats.Op.REMOVE_SHARD, shardId, removeShardStartNanos);
                        continue;
                    }

                    assert indexMetadata != null : "null index metadata but non-null new shard routing " + newShardRouting;
                    final long newTerm = indexMetadata.primaryTerm(shardId.id());
                    final long existingTerm = existingMetadata.primaryTerm(shardId.id());

                    if (newShardRouting.isSameAllocation(currentShardRouting) == false) {
                        logger.debug(
                            "{} removing shard (stale allocation id, stale {}, new {})",
                            shardId,
                            currentShardRouting,
                            newShardRouting
                        );
                        final long removeShardStartNanos = System.nanoTime();
                        indexService.removeShard(
                            shardId.id(),
                            "removing shard (stale allocation id)",
                            shardCloseExecutor,
                            getShardsClosedReleasable()
                        );
                        applyStats.record(ICSSApplyStats.Op.REMOVE_SHARD, shardId, removeShardStartNanos);
                        continue;
                    }

                    if (newShardRouting.initializing() && currentShardRouting.active()) {
                        // This can happen if the node was isolated/gc-ed, rejoins the cluster and a new shard with the same allocation id
                        // is assigned to it.
                        // Batch cluster state processing or a shard fetching completion before the node gets a new cluster state may result
                        // in a new shard being initialized while having the same allocation id as the currently started shard.
                        logger.debug(
                            "{} removing shard (stale active shard, current {}, new {})",
                            shardId,
                            currentShardRouting,
                            newShardRouting
                        );
                        final long removeShardStartNanos = System.nanoTime();
                        indexService.removeShard(
                            shardId.id(),
                            "removing shard (stale active shard)",
                            shardCloseExecutor,
                            getShardsClosedReleasable()
                        );
                        applyStats.record(ICSSApplyStats.Op.REMOVE_SHARD, shardId, removeShardStartNanos);
                        continue;
                    }

                    if (newShardRouting.initializing() && newShardRouting.primary() && currentShardRouting.primary() == false) {
                        assert currentShardRouting.initializing() : currentShardRouting; // see above if clause
                        assert newTerm > existingTerm
                            : Strings.format(
                                "replica-to-primary promotion must bump primary term: newTerm {}, existingTerm: {}, "
                                    + "newRouting {}, currentRouting {}",
                                newTerm,
                                existingTerm,
                                newShardRouting,
                                currentShardRouting
                            );
                        // During a replica promotion, batch cluster state processing could cause the cluster state changed event
                        // to go straight from initializing (term1) -> initializing (term2). The stale shard should be cleaned up.
                        logger.debug(
                            "{} removing shard (primary promotion, current {}, new {})",
                            shardId,
                            currentShardRouting,
                            newShardRouting
                        );
                        final long removeShardStartNanos = System.nanoTime();
                        indexService.removeShard(
                            shardId.id(),
                            "removing shard (primary promotion)",
                            shardCloseExecutor,
                            getShardsClosedReleasable()
                        );
                        applyStats.record(ICSSApplyStats.Op.REMOVE_SHARD, shardId, removeShardStartNanos);
                        continue;
                    }

                    if (newShardRouting.initializing() && currentShardRouting.initializing() && newTerm > existingTerm) {
                        // This can happen if a primary shard failed recovery and is re-assigned with the same allocation id but a
                        // bumped primary term.
                        // Batch cluster state processing could cause the cluster state changed event to go straight from
                        // initializing (term1) -> initializing (term2). The stale shard should be cleaned up.
                        assert newShardRouting.primary()
                            : "new shard routing has same allocation id with higher new term but is not primary: " + newShardRouting;
                        logger.debug(
                            "{} removing shard (primary term bumped, current {}, new {})",
                            shardId,
                            currentShardRouting,
                            newShardRouting
                        );
                        final long removeShardStartNanos = System.nanoTime();
                        indexService.removeShard(
                            shardId.id(),
                            "removing shard (primary term bumped)",
                            shardCloseExecutor,
                            getShardsClosedReleasable()
                        );
                        applyStats.record(ICSSApplyStats.Op.REMOVE_SHARD, shardId, removeShardStartNanos);
                    }
                }
            }
        }
    }

    /**
     * Notifies master about shards that don't exist but are supposed to be active on this node, creates new shards that are supposed to
     * be initializing on this node and if needed updates the state of existing shards with the new cluster state.
     *
     * @param state new cluster state
     */
    private void createIndicesAndUpdateShards(final ClusterState state) {
        RoutingNode localRoutingNode = state.getRoutingNodes().node(state.nodes().getLocalNodeId());
        if (localRoutingNode == null) {
            return;
        }

        // create map of indices to create with shards to fail if index creation fails or create or update shards if an existing index
        // service is found
        final Map<Index, List<ShardRouting>> indicesToCreate = new HashMap<>();
        for (ShardRouting shardRouting : localRoutingNode) {
            ShardId shardId = shardRouting.shardId();
            ShardAllocationId shardAllocationId = ShardAllocationId.fromRouting(shardRouting);

            if (pendingAllocationStates.get(shardAllocationId) instanceof PendingAllocationState.FailureReported) {
                logger.debug("{} not creating/updating shard: failure already reported to master", shardAllocationId);
                continue;
            }

            final Index index = shardRouting.index();
            final var indexService = indicesService.indexService(index);
            if (shardRouting.initializing() == false && (indexService == null || indexService.getShardOrNull(shardId.id()) == null)) {
                // the master thinks we are active, but we don't have this shard at all, mark it as failed
                final IndexMetadata indexMetadata = state.metadata().findIndex(index).orElse(null);
                assert indexMetadata != null : "null index metadata but non-null new shard routing " + shardRouting;
                sendFailShard(
                    shardRouting,
                    indexMetadata.primaryTerm(shardId.id()),
                    "master marked shard as active, but shard has not been created, mark shard as failed",
                    null,
                    state
                );
            } else {
                if (indexService == null) {
                    indicesToCreate.computeIfAbsent(index, k -> new ArrayList<>()).add(shardRouting);
                } else {
                    createOrUpdateShard(state, shardRouting, indexService);
                }
            }
        }

        for (Map.Entry<Index, List<ShardRouting>> entry : indicesToCreate.entrySet()) {
            final Index index = entry.getKey();

            AllocatedIndex<? extends Shard> indexService = null;
            final var project = state.metadata().lookupProject(index).orElse(null);
            assert project != null : "null index project but non-null shard routings " + entry.getValue();
            final IndexMetadata indexMetadata = project.index(index);
            assert indexMetadata != null : "null index metadata but non-null shard routings " + entry.getValue();
            try {
                logger.debug("creating index [{}] in project [{}]", index, project.id());
                final long createIndexStartNanos = System.nanoTime();
                indexService = indicesService.createIndex(indexMetadata, buildInIndexListener, true);
                applyStats.record(ICSSApplyStats.Op.CREATE_INDEX, index, createIndexStartNanos);
                final long createIndexMappingStartNanos = System.nanoTime();
                indexService.updateMapping(null, indexMetadata);
                applyStats.record(ICSSApplyStats.Op.CREATE_INDEX_MAPPING, index, createIndexMappingStartNanos);
            } catch (Exception e) {
                final String failShardReason;
                if (indexService == null) {
                    failShardReason = "failed to create index";
                } else {
                    failShardReason = "failed to update mapping for index";
                    indicesService.removeIndex(
                        index,
                        FAILURE,
                        "removing index (mapping update failed)",
                        shardCloseExecutor,
                        getShardsClosedReleasable()
                    );
                }
                for (ShardRouting shardRouting : entry.getValue()) {
                    sendFailShard(shardRouting, indexMetadata.primaryTerm(shardRouting.id()), failShardReason, e, state);
                }
                continue;
            }
            // we succeeded in creating the index service, so now we can create the missing shards assigned to this node
            for (ShardRouting shardRouting : entry.getValue()) {
                createOrUpdateShard(state, shardRouting, indexService);
            }
            // Also covers stores left behind by a restore that reduced the shard count, whether this node was restarted since or the
            // index service was just recreated by that restore.
            deleteStoresOfShardsOutsideIndexRange(indexMetadata);
        }
    }

    /**
     * Removes stores of shards that are beyond the index's current shard count, which a restore over an existing index can leave
     * behind. Waits for shards closed by this and earlier cluster states so that the shard locks are released first. A failure is
     * only logged: the next time the index service is created on this node (e.g. after a restart) will try again.
     */
    private void deleteStoresOfShardsOutsideIndexRange(IndexMetadata indexMetadata) {
        onClusterStateShardsClosed(
            () -> indicesService.deleteShardsOutsideIndexRange(
                indexMetadata,
                ActionListener.wrap(
                    ignored -> {},
                    e -> logger.debug(() -> format("failed to clean up stores of shards removed from %s", indexMetadata.getIndex()), e)
                )
            )
        );
    }

    private void createOrUpdateShard(ClusterState state, ShardRouting shardRouting, AllocatedIndex<? extends Shard> indexService) {
        Shard shard = indexService.getShardOrNull(shardRouting.shardId().id());
        final long startNanos = System.nanoTime();
        if (shard == null) {
            assert shardRouting.initializing() : shardRouting + " should have been removed by failMissingShards";
            createShard(shardRouting, state, this::getShardsClosedReleasable);
            applyStats.record(ICSSApplyStats.Op.CREATE_SHARD, shardRouting.shardId(), startNanos);
        } else {
            updateShard(shardRouting, shard, state);
            applyStats.record(ICSSApplyStats.Op.UPDATE_SHARD, shardRouting.shardId(), startNanos);
        }
    }

    private void updateIndices(ClusterChangedEvent event) {
        if (event.metadataChanged() == false) {
            return;
        }
        final ClusterState state = event.state();
        for (AllocatedIndex<? extends Shard> indexService : indicesService) {
            final IndexMetadata currentIndexMetadata = indexService.getIndexSettings().getIndexMetadata();
            final Index index = indexService.getIndexSettings().getIndex();
            final ProjectMetadata project = state.metadata().projectFor(index);
            final IndexMetadata newIndexMetadata = project.index(index);
            assert newIndexMetadata != null : "index " + index + " should have been removed by deleteIndices";
            if (ClusterChangedEvent.indexMetadataChanged(currentIndexMetadata, newIndexMetadata)) {
                String reason = null;
                try {
                    reason = "metadata update failed";
                    final long updateMetadataStartNanos = System.nanoTime();
                    try {
                        indexService.updateMetadata(currentIndexMetadata, newIndexMetadata);
                    } catch (Exception e) {
                        assert false : e;
                        throw e;
                    }
                    applyStats.record(ICSSApplyStats.Op.UPDATE_METADATA, index, updateMetadataStartNanos);

                    reason = "mapping update failed";
                    final long updateMappingStartNanos = System.nanoTime();
                    indexService.updateMapping(currentIndexMetadata, newIndexMetadata);
                    applyStats.record(ICSSApplyStats.Op.UPDATE_MAPPING, index, updateMappingStartNanos);
                } catch (Exception e) {
                    indicesService.removeIndex(
                        index,
                        FAILURE,
                        "removing index (" + reason + ")",
                        shardCloseExecutor,
                        getShardsClosedReleasable()
                    );

                    // fail shards that would be created or updated by createOrUpdateShards
                    RoutingNode localRoutingNode = state.getRoutingNodes().node(state.nodes().getLocalNodeId());
                    if (localRoutingNode != null) {
                        for (final ShardRouting shardRouting : localRoutingNode) {
                            boolean thisIndex = shardRouting.index().equals(index);
                            final var key = ShardAllocationId.fromRouting(shardRouting);
                            boolean alreadyFailed = pendingAllocationStates.get(key) instanceof PendingAllocationState.FailureReported;
                            if (thisIndex && alreadyFailed == false) {
                                sendFailShard(
                                    shardRouting,
                                    newIndexMetadata.primaryTerm(shardRouting.id()),
                                    "failed to update index (" + reason + ")",
                                    e,
                                    state
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    private void createShard(ShardRouting shardRouting, ClusterState state, Supplier<Releasable> shardCloseReleasableSupplier) {
        assert shardRouting.initializing() : "only allow shard creation for initializing shard but was " + shardRouting;
        final var shardId = shardRouting.shardId();
        final ProjectMetadata project = state.metadata().lookupProject(shardRouting.index()).orElse(null);
        assert project != null : "null index project but non-null shard routing " + shardRouting;
        final IndexMetadata indexMetadata = project.index(shardId.getIndex());
        assert indexMetadata != null : "null index metadata but non-null shard routing " + shardRouting;
        final var primaryTerm = indexMetadata.primaryTerm(shardRouting.id());
        final ShardAllocationId key = ShardAllocationId.fromRouting(shardRouting);

        try {
            final long prepareStartNanos = System.nanoTime();
            final DiscoveryNode sourceNode = findSourceNode(state, project, shardRouting);
            if (sourceNode == null && requiresSourceNode(shardRouting)) {
                logger.trace("ignoring initializing shard {} - no source node can be found.", shardId);
                return;
            }

            final Optional<PendingAllocationState.InFlight> claim = tryClaimInFlightTicket(key, primaryTerm);
            ICSSApplyStats.recordIfApplying(ICSSApplyStats.Op.CREATE_SHARD_PREPARE, shardId, prepareStartNanos);
            if (claim.isEmpty()) {
                // Something already owns creating this allocation, or master already knows it failed.
                logger.debug("{} not creating shard: already owned by ticket [{}]", key, pendingAllocationStates.get(key));
                return;
            }
            final PendingAllocationState.InFlight inFlightTicket = claim.get();

            createShardWhenLockAvailable(
                shardRouting,
                state,
                sourceNode,
                primaryTerm,
                key,
                inFlightTicket,
                0,
                0L,
                new RunOnce(
                    // forked so that hot threads sampling (which blocks for a while) never runs while holding this service's monitor
                    () -> threadPool.generic()
                        .execute(
                            () -> HotThreads.logLocalCurrentThreads(
                                logger,
                                Level.WARN,
                                shardId + ": acquire shard lock for create",
                                ReferenceDocs.SHARD_LOCK_TROUBLESHOOTING
                            )
                        )
                ),
                new ActionListener<>() {
                    @Override
                    public void onResponse(Boolean success) {
                        if (Boolean.TRUE.equals(success)) {
                            // The InFlight ticket is now owned by ShardRecoveryListener and will be released once recovery completes.
                            logger.debug("{} created shard with primary term [{}]", shardId, primaryTerm);
                        } else {
                            // False means we gave up because we no longer own the InFlight ticket. Nothing to clean up.
                            logger.debug("{} gave up while trying to create shard", shardId);
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // The pending allocation state is updated in failAndRemoveShard.
                        // shardRouting/primaryTerm here are createShard's own initial capture, not whatever a later
                        // lock-wait iteration last re-resolved -- that's fine because shardId/allocationId (all that
                        // matters for a failure report) can't have changed without the ticket-identity check at the
                        // top of every iteration already catching it and returning early via onResponse(false).
                        failAndRemoveShard(
                            shardRouting,
                            primaryTerm,
                            "failed to create shard",
                            e,
                            state,
                            shardCloseExecutor,
                            () -> {} // on the failure path, did not create the shard, so don't need to wait for it to close
                        );
                    }
                }
            );
        } catch (Exception e) {
            failAndRemoveShard(
                shardRouting,
                primaryTerm,
                "failed to create shard",
                e,
                state,
                shardCloseExecutor,
                shardCloseReleasableSupplier.get()
            );
        }
    }

    /// Claims ownership of creating shard identified by `key`. Refuses (and returns empty) if an attempt is
    /// already creating the shard, or if master already knows this allocation failed. Carries the retry count
    /// forward from whatever [PendingAllocationState.AwaitingRecoveryRetry] (or absent) state preceded it.
    private Optional<PendingAllocationState.InFlight> tryClaimInFlightTicket(ShardAllocationId key, long primaryTerm) {
        assert Thread.holdsLock(this);
        PendingAllocationState current = pendingAllocationStates.get(key);
        assert current == null || current.primaryTerm() == primaryTerm
            : "stale-term entry " + current + " should have been evicted by the sweep before claiming term " + primaryTerm;
        if (current instanceof PendingAllocationState.InFlight || current instanceof PendingAllocationState.FailureReported) {
            return Optional.empty();
        }
        // Deliberately does not carry the count over from AttemptConcluded: that ticket doesn't represent a
        // continuation of the attempt it concluded, so a fresh attempt starts counting from zero.
        int retries = current instanceof PendingAllocationState.AwaitingRecoveryRetry(var n, var ignoredTerm) ? n : 0;
        var inFlightTicket = new PendingAllocationState.InFlight(threadPool.relativeTimeInMillis(), retries, primaryTerm);
        pendingAllocationStates.put(key, inFlightTicket);
        return Optional.of(inFlightTicket);
    }

    private void createShardWhenLockAvailable(
        ShardRouting shardRouting,
        ClusterState state,
        @Nullable DiscoveryNode sourceNode,
        long primaryTerm,
        ShardAllocationId key,
        PendingAllocationState.InFlight inFlightTicket,
        int iteration,
        long delayMillis,
        RunOnce dumpHotThreads,
        ActionListener<Boolean> listener
    ) {
        assert Thread.holdsLock(this);
        try {
            logger.debug("{} creating shard with primary term [{}], iteration [{}]", shardRouting.shardId(), primaryTerm, iteration);
            indicesService.createShard(
                state.metadata().projectFor(shardRouting.index()).id(),
                shardRouting,
                recoveryTargetService,
                new ShardRecoveryListener(shardRouting, primaryTerm, state.version(), inFlightTicket),
                repositoriesService,
                failedShardHandler,
                this::updateGlobalCheckpointForShard,
                retentionLeaseSyncer,
                state.nodes().getLocalNode(),
                sourceNode,
                state.version(),
                inFlightTicket.localRecoveryRetries()
            );
            listener.onResponse(true);
        } catch (ShardLockObtainFailedException e) {
            if (e.getCause() instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
                logger.warn(format("interrupted while creating shard [%s]", shardRouting), e);
                listener.onFailure(e);
                return;
            }
            if (iteration == 0 && applyStats != null) {
                applyStats.shardLockUnavailable++;
            }
            final Level level = (iteration + 25) % 30 == 0 ? Level.WARN : Level.DEBUG;
            logger.log(
                level,
                """
                    shard lock for [{}] has been unavailable for at least [{}/{}ms], \
                    attempting to create shard while applying cluster state [version={},uuid={}], will retry in [{}]: [{}]""",
                shardRouting,
                TimeValue.timeValueMillis(delayMillis),
                delayMillis,
                state.version(),
                state.stateUUID(),
                shardLockRetryInterval,
                e.getMessage()
            );
            if (level == Level.WARN) {
                dumpHotThreads.run();
            }
            // TODO could we instead subscribe to the shard lock and trigger the retry exactly when it is released rather than polling?
            threadPool.scheduleUnlessShuttingDown(
                shardLockRetryInterval,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                () -> clusterService.getClusterApplierService()
                    .runOnApplierThread("create shard " + shardRouting, Priority.NORMAL, currentState -> {
                        // Hold this service's lock so that handleRecoveryFailure / FailedShardHandler (which holds the same lock and run on
                        // the generic pool) cannot fail and remove the shard between this task creating it and the creation listener
                        // completing. It then avoids an older attempt clobbering the state of a newer recovery retry. This is cheap: this
                        // task never waits on the shard lock while holding the monitor, and it's already on the applier thread, it does not
                        // delay cluster state application any more than applyClusterState (also synchronized, on the same thread) already
                        // does.
                        synchronized (this) {
                            try {
                                assert ThreadPool.assertCurrentThreadPool(ClusterApplierService.CLUSTER_UPDATE_THREAD_NAME);
                                if (lifecycle.started() == false) {
                                    logger.debug("{} giving up on shard lock retry: node is shutting down", key);
                                    listener.onResponse(false);
                                    return;
                                }
                                if (pendingAllocationStates.get(key) != inFlightTicket) {
                                    // Not my claim anymore. Either the allocation went stale and was removed
                                    // when new cluster state applied or the shard has been failed and master has been notified.
                                    logger.debug("{} giving up on shard lock retry: no longer own the InFlight ticket", key);
                                    listener.onResponse(false);
                                    return;
                                }

                                final var newDelayMillis = threadPool.relativeTimeInMillis() - inFlightTicket.startTimeMillis();
                                if (newDelayMillis > shardLockRetryTimeout.millis()) {
                                    logger.warn(
                                        "timed out after [{}={}/{}ms] while waiting to acquire shard lock for {}",
                                        SHARD_LOCK_RETRY_TIMEOUT_SETTING.getKey(),
                                        shardLockRetryTimeout,
                                        shardLockRetryTimeout.millis(),
                                        shardRouting
                                    );
                                    dumpHotThreads.run();
                                    listener.onFailure(
                                        new ElasticsearchTimeoutException(
                                            "timed out while waiting to acquire shard lock for " + shardRouting
                                        )
                                    );
                                    return;
                                }

                                final var indexService = indicesService.indexService(shardRouting.index());
                                if (indexService == null) {
                                    final var message = "index service unexpectedly not found for " + shardRouting;
                                    assert false : message;
                                    listener.onFailure(new ElasticsearchException(message));
                                    return;
                                }

                                if (indexService.getShardOrNull(shardRouting.shardId().id()) != null) {
                                    final var message = "index shard unexpectedly found for " + shardRouting;
                                    assert false : message;
                                    listener.onFailure(new ElasticsearchException(message));
                                    return;
                                }

                                // Use the current routing from cluster state: some ShardRouting fields can change
                                // without the allocation id changing (e.g. relocatingNodeId is cleared after a failed
                                // replica relocation source).
                                final ShardRouting currentRouting = getCurrentRouting(key, currentState);
                                if (currentRouting == null) {
                                    final var message = "shard routing unexpectedly not found for " + key;
                                    assert false : message;
                                    listener.onFailure(new ElasticsearchException(message));
                                    return;
                                }

                                // Recompute the source node too: it can go stale the same way (e.g. the peer/split
                                // source relocates or leaves) across a retry loop that can span cluster state updates.
                                final ProjectMetadata currentProject = currentState.metadata()
                                    .lookupProject(currentRouting.index())
                                    .orElse(null);
                                assert currentProject != null : "null index project but non-null shard routing " + currentRouting;
                                final DiscoveryNode currentSourceNode = findSourceNode(currentState, currentProject, currentRouting);
                                if (currentSourceNode == null && requiresSourceNode(currentRouting)) {
                                    logger.debug("{} giving up on shard lock retry: no source node can currently be found", key);
                                    pendingAllocationStates.remove(key, inFlightTicket);
                                    listener.onResponse(false);
                                    return;
                                }

                                createShardWhenLockAvailable(
                                    currentRouting,
                                    currentState,
                                    currentSourceNode,
                                    primaryTerm,
                                    key,
                                    inFlightTicket,
                                    iteration + 1,
                                    newDelayMillis,
                                    dumpHotThreads,
                                    listener
                                );
                            } catch (Exception ex) {
                                listener.onFailure(ex);
                            }
                        }
                    }, ActionListener.noop())
            );
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    private void updateShard(ShardRouting shardRouting, Shard shard, ClusterState clusterState) {
        final ShardRouting currentRoutingEntry = shard.routingEntry();
        assert currentRoutingEntry.isSameAllocation(shardRouting)
            : "local shard has a different allocation id but wasn't cleaned by removeShards. "
                + "cluster state: "
                + shardRouting
                + " local: "
                + currentRoutingEntry;

        final ProjectMetadata project = clusterState.metadata().lookupProject(shard.shardId().getIndex()).orElse(null);
        assert project != null : "null index project but non-null shard routing " + shardRouting;
        final IndexMetadata indexMetadata = project.index(shard.shardId().getIndex());
        assert indexMetadata != null : "null index metadata but non-null shard routing " + shardRouting;
        final long primaryTerm = indexMetadata.primaryTerm(shard.shardId().id());
        try {
            final Set<String> inSyncIds = indexMetadata.inSyncAllocationIds(shard.shardId().id());
            final IndexShardRoutingTable indexShardRoutingTable = clusterState.routingTable(project.id())
                .shardRoutingTable(shardRouting.shardId());
            shard.updateShardState(
                shardRouting,
                primaryTerm,
                primaryReplicaSyncer::resync,
                clusterState.version(),
                inSyncIds,
                indexShardRoutingTable
            );
        } catch (Exception e) {
            failAndRemoveShard(
                shardRouting,
                primaryTerm,
                "failed updating shard routing entry",
                e,
                clusterState,
                shardCloseExecutor,
                getShardsClosedReleasable()
            );
            return;
        }

        final IndexShardState state = shard.state();
        final boolean recoveryStillInFlight = pendingAllocationStates.get(
            ShardAllocationId.fromRouting(shardRouting)
        ) instanceof PendingAllocationState.InFlight;
        if (shardRouting.initializing()
            && (state == IndexShardState.STARTED || state == IndexShardState.POST_RECOVERY)
            && recoveryStillInFlight == false) {
            // the master thinks we are initializing, but we are already started or on POST_RECOVERY and waiting
            // for master to confirm a shard started message (either master failover, or a cluster event before
            // we managed to tell the master we started), mark us as started. If the recovery is still in
            // flight, shard.state() reached POST_RECOVERY before the recovery's own completion callback
            // (onRecoveryDone) sent its first shardStarted -- skip resending here, since that callback
            // will send its own shortly. onRecoveryDone isn't synchronized with this check (it releases
            // the ticket, then sends), so a shardStarted from here can still race one from onRecoveryDone
            // right at that boundary; shardStateAction.shardStarted is idempotent for a given allocation
            // and term, so an occasional duplicate from that race is harmless and left unguarded against.
            if (logger.isTraceEnabled()) {
                logger.trace(
                    "{} master marked shard as initializing, but shard has state [{}], resending shard started to {}",
                    shardRouting.shardId(),
                    state,
                    clusterState.nodes().getMasterNode()
                );
            }
            if (clusterState.nodes().getMasterNode() != null) {
                shardStateAction.shardStarted(
                    shardRouting,
                    primaryTerm,
                    "master "
                        + clusterState.nodes().getMasterNode()
                        + " marked shard as initializing, but shard state is ["
                        + state
                        + "], mark shard as started",
                    shard.getTimestampRange(),
                    shard.getEventIngestedRange(),
                    ActionListener.noop(),
                    clusterState
                );
            }
        }
    }

    private static boolean requiresSourceNode(ShardRouting shardRouting) {
        Type type = shardRouting.recoverySource().getType();
        return type == Type.PEER || type == Type.RESHARD_SPLIT;
    }

    /// Resolves the source node to recover `shardRouting` from, or null if either this recovery type doesn't
    /// need one, or it does and none can currently be found (see [requiresSourceNode]).
    @Nullable
    private DiscoveryNode findSourceNode(ClusterState state, ProjectMetadata project, ShardRouting shardRouting) {
        if (shardRouting.recoverySource().getType() == Type.PEER) {
            return findSourceNodeForPeerRecovery(state.routingTable(project.id()), state.nodes(), shardRouting);
        } else if (shardRouting.recoverySource() instanceof RecoverySource.ReshardSplitRecoverySource reshardSplitRecoverySource) {
            return findSourceNodeForReshardSplitRecovery(
                state.routingTable(project.id()),
                state.nodes(),
                reshardSplitRecoverySource.getSourceShardId()
            );
        } else {
            return null;
        }
    }

    /**
     * Finds the routing source node for peer recovery, return null if its not found. Note, this method expects the shard
     * routing to *require* peer recovery, use {@link ShardRouting#recoverySource()} to check if its needed or not.
     */
    private static DiscoveryNode findSourceNodeForPeerRecovery(RoutingTable routingTable, DiscoveryNodes nodes, ShardRouting shardRouting) {
        DiscoveryNode sourceNode = null;
        if (shardRouting.primary() == false) {
            ShardRouting primary = routingTable.shardRoutingTable(shardRouting.shardId()).primaryShard();
            // only recover from started primary, if we can't find one, we will do it next round
            if (primary.active()) {
                sourceNode = nodes.get(primary.currentNodeId());
                if (sourceNode == null) {
                    logger.trace("can't find replica source node because primary shard {} is assigned to an unknown node.", primary);
                }
            } else {
                logger.trace("can't find replica source node because primary shard {} is not active.", primary);
            }
        } else if (shardRouting.relocatingNodeId() != null) {
            sourceNode = nodes.get(shardRouting.relocatingNodeId());
            if (sourceNode == null) {
                logger.trace(
                    "can't find relocation source node for shard {} because it is assigned to an unknown node [{}].",
                    shardRouting.shardId(),
                    shardRouting.relocatingNodeId()
                );
            }
        } else {
            throw new IllegalStateException(
                "trying to find source node for peer recovery when routing state means no peer recovery: " + shardRouting
            );
        }
        return sourceNode;
    }

    private static DiscoveryNode findSourceNodeForReshardSplitRecovery(
        RoutingTable routingTable,
        DiscoveryNodes nodes,
        ShardId sourceShardId
    ) {
        ShardRouting sourceShardRouting = routingTable.shardRoutingTable(sourceShardId).primaryShard();

        if (sourceShardRouting.active() == false) {
            // Source shard is unassigned (likely due to failure), we will retry.
            logger.trace("can't find reshard split source node because source shard {} is not active.", sourceShardRouting.shortSummary());
            return null;
        }

        if (sourceShardRouting.relocatingNodeId() != null) {
            DiscoveryNode sourceNode = nodes.get(sourceShardRouting.relocatingNodeId());
            if (sourceNode == null) {
                logger.trace(
                    "can't find relocation reshard split source node for shard {} because it is assigned to an unknown node [{}].",
                    sourceShardRouting.shardId(),
                    sourceShardRouting.relocatingNodeId()
                );
                return null;
            }
            return sourceNode;
        }
        DiscoveryNode sourceNode = nodes.get(sourceShardRouting.currentNodeId());
        if (sourceNode == null) {
            assert false : "Source node for reshard does not exist: " + sourceShardRouting.currentNodeId();
            logger.trace(
                "can't find reshard split source node because source shard {} is assigned to an unknown node.",
                sourceShardRouting.shortSummary()
            );
            return null;
        }
        return sourceNode;
    }

    private class ShardRecoveryListener implements RecoveryListener {

        /**
         * ShardRouting with which the shard was created
         */
        private final ShardRouting shardRouting;

        /**
         * Primary term with which the shard was created
         */
        private final long primaryTerm;

        /**
         * The cluster state version under which this shard creation started.
         */
        private final long creationClusterStateVersion;

        /**
         * The InFlight ticket claimed for this attempt.
         */
        private final PendingAllocationState.InFlight inFlightTicket;

        private ShardRecoveryListener(
            final ShardRouting shardRouting,
            final long primaryTerm,
            final long creationClusterStateVersion,
            final PendingAllocationState.InFlight inFlightTicket
        ) {
            this.shardRouting = shardRouting;
            this.primaryTerm = primaryTerm;
            this.creationClusterStateVersion = creationClusterStateVersion;
            this.inFlightTicket = inFlightTicket;
        }

        @Override
        public void onRecoveryDone(
            final RecoveryState state,
            ShardLongFieldRange timestampMillisFieldRange,
            ShardLongFieldRange eventIngestedMillisFieldRange
        ) {
            // Synchronized on pendingAllocationStates itself for atomicity with updatePendingAllocationTracker.
            // Don't synchronize on IndicesClusterStateService since cluster state apply can take a while and we don't
            // want to block recovery from finishing.
            final var key = ShardAllocationId.fromRouting(shardRouting);
            synchronized (pendingAllocationStates) {
                // Relies on InFlight#equals using reference-identity rather than value-equality. Replaced with
                // AttemptConcluded, not removed outright, so the retry count is still visible to
                // getLocalRecoveryRetryCount until this node's cluster state catches up with the shard being started.
                pendingAllocationStates.replace(
                    key,
                    inFlightTicket,
                    new PendingAllocationState.AttemptConcluded(inFlightTicket.localRecoveryRetries(), primaryTerm)
                );
            }
            shardStateAction.shardStarted(
                shardRouting,
                primaryTerm,
                "after " + state.getRecoverySource(),
                timestampMillisFieldRange,
                eventIngestedMillisFieldRange,
                ActionListener.noop()
            );
        }

        @Override
        public void onRecoveryFailure(RecoveryFailedException e, FailureStrategy failureStrategy) {
            if (failureStrategy == FailureStrategy.ABORT) {
                // We don't need to notify master of anything here because recovery abortion is a
                // symptom of a shard that is closing and this is communicated to master through other
                // means (or the master already knows because the master initiated it, e.g. by moving the shard).
                // Replaced with AttemptConcluded rather than removed, so the retry count stays visible to
                // getLocalRecoveryRetryCount until this node's cluster state reflects whatever happens to this
                // allocation next.
                //
                // Synchronized on pendingAllocationStates for the same reason as the equivalent replace in
                // onRecoveryDone: without it, this could race updatePendingAllocationTracker's sweep and leave a
                // stale AttemptConcluded behind.
                final var key = ShardAllocationId.fromRouting(shardRouting);
                final boolean replaced;
                synchronized (pendingAllocationStates) {
                    replaced = pendingAllocationStates.replace(
                        key,
                        inFlightTicket,
                        new PendingAllocationState.AttemptConcluded(inFlightTicket.localRecoveryRetries(), primaryTerm)
                    );
                }
                if (replaced) {
                    logger.trace("{} recovery aborted; ticket now AttemptConcluded", key);
                } else {
                    logger.trace("{} recovery aborted; ticket no longer the current attempt", key);
                }
                return;
            }
            RecoveryClusterStateDelay.ensureClusterStateVersion(
                creationClusterStateVersion,
                clusterService,
                threadPool.generic(),
                threadPool.getThreadContext(),
                ActionListener.noop(),
                listener -> {
                    handleRecoveryFailure(shardRouting, failureStrategy, primaryTerm, e, inFlightTicket);
                    listener.onResponse(null);
                }
            );
        }
    }

    // package-private for testing
    synchronized void handleRecoveryFailure(
        ShardRouting shardRouting,
        FailureStrategy failureStrategy,
        long primaryTerm,
        Exception failure,
        PendingAllocationState.InFlight inFlightTicket
    ) {
        final ShardAllocationId key = ShardAllocationId.fromRouting(shardRouting);
        if (pendingAllocationStates.get(key) != inFlightTicket) {
            // If our inFlightTicket has been removed it means that the shard has been removed as well.
            // One case that might not be obvious: updatePendingAllocationTracker evicts the InFlight ticket when the primary
            // term advances, even though the allocation id is the same. The shard isn’t orphaned in that case, because
            // removeIndicesAndShards closes it in the same applyClusterState, via the “primary term bumped” branch.
            // So this failure has nothing left to fail, and ignoring it also stops it touching the new attempt’s ticket.
            logger.debug("{} ignoring stale recovery failure; no longer the current attempt", key);
            return;
        }

        // A still-live inFlightTicket (checked above) guarantees any local shard for this shardId
        // is this allocation's: every path that replaces it with a different allocation's shard also
        // invalidates this exact ticket first, inside the same synchronized section. The same should
        // hold for the shard's primary term (any update to it goes through the same synchronized
        // path), but Shard doesn't currently expose it, so that part isn't asserted here.
        final Shard shard = indicesService.getShardOrNull(shardRouting.shardId());
        assert shard == null || shard.routingEntry().isSameAllocation(shardRouting)
            : "found shard for different allocation despite live ticket: " + shard.routingEntry() + " vs " + shardRouting;
        assert shard == null
            || shard.state() == IndexShardState.CREATED
            || shard.state() == IndexShardState.RECOVERING
            || shard.state() == IndexShardState.POST_RECOVERY
            : "found shard in unexpected state despite live ticket: " + shardRouting + " in state " + shard.state();

        final FailureStrategy finalStrategy;
        if (failureStrategy == FailureStrategy.RETRY) {
            finalStrategy = canRetryRecovery(shardRouting) ? FailureStrategy.RETRY : FailureStrategy.FAIL_SEND;
        } else {
            finalStrategy = failureStrategy;
        }
        final String message = isRecoveryCancellation(failure) ? "recovery cancelled by master" : "failed recovery";
        try {
            // The code throughout this try block should not throw, except under fatal conditions.
            // It is handling a recovery failure, and needs to swallow its own failures.
            // Everything should either be exception-free or handle its own exceptions.
            // The removeShard call handles exceptions thrown synchronously, and always closes its Releasable (see the contract on
            // AllocatedIndex.removeShard, which is where the Releasable is used). With the direct executor that happens before it returns,
            // which we require here because the shard must be fully closed before we attempt any retry.
            final var shardClosed = new AtomicBoolean();
            removeShard(shardRouting, message, failure, EsExecutors.DIRECT_EXECUTOR_SERVICE, () -> shardClosed.set(true));
            assert shardClosed.get() : "shard " + shardRouting.shardId() + " not closed synchronously";

            // FailedShardHandler's call into failAndRemoveShard is synchronized on this same monitor
            // (see FailedShardHandler#accept), so a concurrent engine failure can only interleave with
            // handleRecoveryFailure/retry-attempt in one of three ways:
            // 1. FailedShardHandler runs before handleRecoveryFailure: it overwrites the inFlightTicket
            // -> early exit above
            // 2. FailedShardHandler runs between the retry ticket being registered below and the applier-thread
            // dispatch running: it overwrites the retry ticket -> early exit on retry attempt
            // 3. FailedShardHandler runs after the retry has already recreated the shard: it closes the
            // new, recovering or started, (possibly) healthy shard and reports failure to master anyway,
            // since failAndRemoveShard doesn't check ticket ownership, only that the routing still matches.
            // Wasteful (a possibly successful retry gets thrown away) but not incorrect -- master will simply
            // reallocate.
            // TODO: Is it worth the extra plumbing to avoid this wasteful situation?
            switch (finalStrategy) {
                case RETRY -> {
                    final int bumpedLocalRetries = inFlightTicket.localRecoveryRetries() + 1;
                    final Type type = shardRouting.recoverySource().getType();
                    logger.warn(
                        () -> format("%s retrying %s recovery locally after failure, local retry [%d]", key, type, bumpedLocalRetries),
                        failure
                    );
                    // Record the retry ticket before scheduling so the next createShard (from this retry path
                    // or the cluster state application) uses the retry context.
                    final var myRetryTicket = new PendingAllocationState.AwaitingRecoveryRetry(bumpedLocalRetries, primaryTerm);
                    boolean replace = pendingAllocationStates.replace(key, inFlightTicket, myRetryTicket);
                    assert replace : "expected our own InFlight ticket still present for " + key;

                    // Fork onto cluster state applier thread to retry attempt to create shard
                    clusterService.getClusterApplierService()
                        .runOnApplierThread("retry recovery " + shardRouting.shardId(), Priority.NORMAL, currentState -> {
                            retryRecovery(shardRouting, primaryTerm, currentState, key, myRetryTicket);
                        }, ActionListener.noop());
                }
                case FAIL_SILENT -> {
                    // sendFailShard (which would otherwise overwrite this entry with FailureReported) didn't run, and
                    // nothing is scheduled to continue this attempt. Replaced with AttemptConcluded rather than
                    // removed, so the retry count (frozen, not bumped -- this isn't a local retry) stays visible to
                    // getLocalRecoveryRetryCount until this node's cluster state reflects whatever happens to this
                    // allocation next. Does not block a future createShard for it.
                    logger.debug(
                        "{} replacing creating-shard ticket with AttemptConcluded: recovery failure strategy [{}]",
                        key,
                        finalStrategy
                    );
                    pendingAllocationStates.replace(
                        key,
                        inFlightTicket,
                        new PendingAllocationState.AttemptConcluded(inFlightTicket.localRecoveryRetries(), primaryTerm)
                    );
                }
                case FAIL_SILENT_AND_BLOCK -> {
                    // Master isn't being told about this failure now, so it won't necessarily have removed the allocation by the next
                    // cluster state. Swap our InFlight ticket for a FailureReported one so that recreation of this allocation stays
                    // blocked, and so that updatePendingAllocationTracker sends the failure if master hasn't acted on it by then.
                    // Nothing else can have replaced the ticket (we hold the lock and checked it above), so this always succeeds.
                    final boolean blocked = pendingAllocationStates.replace(
                        key,
                        inFlightTicket,
                        new PendingAllocationState.FailureReported(
                            shardRouting,
                            primaryTerm,
                            failureTypeOf(failure),
                            inFlightTicket.localRecoveryRetries()
                        )
                    );
                    assert blocked : "ticket for " + key + " was replaced while handling recovery failure";
                }
                case FAIL_SEND -> {
                    // The sendFailShard() method handles its own exceptions.
                    sendFailShard(
                        shardRouting,
                        primaryTerm,
                        message,
                        failure,
                        clusterService.state(),
                        inFlightTicket.localRecoveryRetries()
                    );
                }
                case ABORT -> {
                    // ShardRecoveryListener.onRecoveryFailure() returns early for ABORT and does not call handleRecoveryFailure()
                    assert false : "handleRecoveryFailure called with ABORT strategy, which should not happen";
                }
            }
        } catch (Exception e) {
            // Getting here should not be possible, see the comment at the very top of the try block.
            final var wrappedException = new IllegalStateException("unexpected failure in handleRecoveryFailure on " + shardRouting, e);
            logger.error(wrappedException.getMessage(), e);
            // If we get here, something unexpected has happened. To be on the safe side, send a failure to the master: if it still thinks
            // the shard is recovering, it should be told; if it does not, it will discard the spurious message.
            failure.addSuppressed(e);
            sendFailShard(
                shardRouting,
                primaryTerm,
                wrappedException.getMessage(),
                failure,
                clusterService.state(),
                inFlightTicket.localRecoveryRetries()
            );
            assert false : e;
        } finally {
            // A no-op if sendFailShard already overwrote this entry with FailureReported (its put always wins), or we swapped it
            // for one above; otherwise there's no further attempt coming for this ticket, so clear it here. Unconditional (not
            // just on the try's success path) so an unexpected exception above still releases the ticket, rather
            // than leaving it owned forever by an attempt that's already done failing.
            final boolean cleared = pendingAllocationStates.remove(key, inFlightTicket);
            logger.debug(
                "{} recovery failure handled [{}]: {}",
                key,
                finalStrategy,
                cleared ? "cleared InFlight ticket" : "ticket already superseded"
            );
        }
    }

    private boolean canRetryRecovery(ShardRouting shardRouting) {
        if (localRecoveryRetryEnabled == false) {
            // local recovery retry is disabled
            return false;
        } else if (shardRouting.recoverySource().getType().equals(Type.RESHARD_SPLIT)) {
            // TODO: Remove RESHARD_SPLIT exclusion once local retries support it (elasticsearch-team/#5759)
            return false;
        } else if (shardRouting.recoverySource().getType().equals(Type.PEER)) {
            // TODO: Remove PEER exclusion once local retries support it
            // (elasticsearch-team/#4347, elasticsearch-team/#4348, elasticsearch-team/#4334)
            return false;
        }
        return true;
    }

    private synchronized void retryRecovery(
        ShardRouting shardRouting,
        long primaryTerm,
        ClusterState currentState,
        ShardAllocationId key,
        PendingAllocationState.AwaitingRecoveryRetry myRetryTicket
    ) {
        try {
            if (lifecycle.started() == false) {
                logger.debug("{} giving up on recovery retry: node is shutting down", key);
                return;
            }
            // It's enough to check ticket identity here, because any routing/term change
            // that would make this ticket stale is only ever observed through a cluster-state
            // apply, which would sweep the ticket (updatePendingAllocationTracker). And that
            // CS-update + sweep are synchronized which means we cannot race with it here.
            if (pendingAllocationStates.get(key) != myRetryTicket) {
                logger.debug("{} giving up on recovery retry: no longer own retry attempt", key);
                return;
            }

            final var indexService = indicesService.indexService(shardRouting.index());
            if (indexService == null) {
                final var message = "index service unexpectedly not found for " + shardRouting + " during retry";
                assert false : message;
                throw new ElasticsearchException(message);
            }

            if (indexService.getShardOrNull(shardRouting.shardId().id()) != null) {
                final var message = "index shard unexpectedly found for " + shardRouting + " during retry";
                assert false : message;
                throw new ElasticsearchException(message);
            }

            final ShardRouting currentRouting = getCurrentRouting(key, currentState);
            assert currentRouting != null : "shard routing is null on create shard retry for " + key;
            createShard(currentRouting, currentState, () -> () -> {});
        } catch (Exception e) {
            // should not be possible
            final var wrappedException = new IllegalStateException("unexpected failure in retryRecovery on " + shardRouting, e);
            logger.error(wrappedException.getMessage(), e);
            assert false : e;
            failAndRemoveShard(
                shardRouting,
                primaryTerm,
                "unexpected failure during recovery retry",
                wrappedException,
                currentState,
                shardCloseExecutor,
                () -> {}
            );
        }
    }

    private void removeShard(
        ShardRouting shardRouting,
        String message,
        @Nullable Exception failure,
        Executor shardCloseExecutor,
        Releasable onClosed
    ) {
        try (var refs = new RefCountingRunnable(onClosed::close)) {
            AllocatedIndex<? extends Shard> indexService = indicesService.indexService(shardRouting.shardId().getIndex());
            if (indexService != null) {
                Shard shard = indexService.getShardOrNull(shardRouting.shardId().id());
                if (shard != null && shard.routingEntry().isSameAllocation(shardRouting)) {
                    indexService.removeShard(shardRouting.shardId().id(), message, shardCloseExecutor, refs.acquire());
                }
            }
        } catch (ShardNotFoundException e) {
            // the node got closed on us, ignore it
        } catch (Exception inner) {
            if (failure != null) {
                inner.addSuppressed(failure);
            }
            logger.warn(
                () -> format(
                    "[%s][%s] failed to remove shard after failure ([%s])",
                    shardRouting.getIndexName(),
                    shardRouting.getId(),
                    message
                ),
                inner
            );
        }
    }

    private void failAndRemoveShard(
        ShardRouting shardRouting,
        long primaryTerm,
        String message,
        @Nullable Exception failure,
        ClusterState state,
        Executor shardCloseExecutor,
        Releasable onClosed
    ) {
        removeShard(shardRouting, message, failure, shardCloseExecutor, onClosed);
        sendFailShard(shardRouting, primaryTerm, message, failure, state);
    }

    private void sendFailShard(
        ShardRouting shardRouting,
        long primaryTerm,
        String message,
        @Nullable Exception failure,
        ClusterState state
    ) {
        sendFailShard(shardRouting, primaryTerm, message, failure, state, getLocalRecoveryRetryCount(shardRouting));
    }

    private void sendFailShard(
        ShardRouting shardRouting,
        long primaryTerm,
        String message,
        @Nullable Exception failure,
        ClusterState state,
        int localRecoveryRetries
    ) {
        final ShardId shardId = shardRouting.shardId();
        try {
            final ShardFailureType failureType = failureTypeOf(failure);
            if (failureType == ShardFailureType.RECOVERY_CANCELLED) {
                // A recovery cancelled by the master is an expected failure, do not warn about it
                logger.info(() -> format("%s marking cancelled by master [%s]", shardId, message), failure);
            } else {
                logger.warn(() -> format("%s marking and sending shard failed due to [%s]", shardId, message), failure);
            }
            // Failed-to-master always wins; unconditionally overwrites whatever state preceded it.
            final ShardAllocationId key = ShardAllocationId.fromRouting(shardRouting);
            pendingAllocationStates.put(
                key,
                new PendingAllocationState.FailureReported(shardRouting, primaryTerm, failureType, localRecoveryRetries)
            );
            shardStateAction.localShardFailed(shardRouting, message, failure, ActionListener.noop(), state);
        } catch (Exception inner) {
            if (failure != null) inner.addSuppressed(failure);
            logger.warn(() -> format("%s failed to mark shard as failed (because of [%s])", shardId, message), inner);
        }
    }

    private static ShardFailureType failureTypeOf(@Nullable Exception failure) {
        return isRecoveryCancellation(failure) ? ShardFailureType.RECOVERY_CANCELLED : ShardFailureType.FAILED;
    }

    private static boolean isRecoveryCancellation(@Nullable Exception failure) {
        return ExceptionsHelper.unwrap(failure, RecoveryCancelledException.class) != null;
    }

    private class FailedShardHandler implements Consumer<IndexShard.ShardFailure> {
        @Override
        public void accept(final IndexShard.ShardFailure shardFailure) {
            final ShardRouting shardRouting = shardFailure.routing();
            final long primaryTerm = shardFailure.primaryTerm();
            threadPool.generic().execute(() -> {
                synchronized (IndicesClusterStateService.this) {
                    try {
                        failAndRemoveShard(
                            shardRouting,
                            primaryTerm,
                            "shard failure, reason [" + shardFailure.reason() + "]",
                            shardFailure.cause(),
                            clusterService.state(),
                            shardCloseExecutor,
                            () -> {}
                        );
                    } catch (Exception e) {
                        final var wrappedException = new IllegalStateException(
                            "unexpected failure in FailedShardHandler on " + shardRouting,
                            e
                        );
                        logger.error(wrappedException.getMessage(), e);
                        assert false : e;
                    }
                }
            });
        }
    }

    public interface Shard {

        /**
         * Returns the shard id of this shard.
         */
        ShardId shardId();

        /**
         * Returns the latest cluster routing entry received with this shard.
         */
        ShardRouting routingEntry();

        /**
         * Returns the latest internal shard state.
         */
        IndexShardState state();

        /**
         * Returns the recovery state associated with this shard.
         */
        RecoveryState recoveryState();

        /**
         * @return the range of the {@code @timestamp} field for this shard, or {@link ShardLongFieldRange#EMPTY} if this field is not
         * found, or {@link ShardLongFieldRange#UNKNOWN} if its range is not fixed.
         */
        @Nullable
        ShardLongFieldRange getTimestampRange();

        /**
         * @return the range of the {@code @event.ingested} field for this shard, or {@link ShardLongFieldRange#EMPTY} if this field is not
         * found, or {@link ShardLongFieldRange#UNKNOWN} if its range is not fixed.
         */
        @Nullable
        ShardLongFieldRange getEventIngestedRange();

        /**
         * Updates the shard state based on an incoming cluster state:
         * - Updates and persists the new routing value.
         * - Updates the primary term if this shard is a primary.
         * - Updates the allocation ids that are tracked by the shard if it is a primary.
         *   See {@link ReplicationTracker#updateFromMaster(long, Set, IndexShardRoutingTable)} for details.
         *
         * @param shardRouting                the new routing entry
         * @param primaryTerm                 the new primary term
         * @param primaryReplicaSyncer        the primary-replica resync action to trigger when a term is increased on a primary
         * @param applyingClusterStateVersion the cluster state version being applied when updating the allocation IDs from the master
         * @param inSyncAllocationIds         the allocation ids of the currently in-sync shard copies
         * @param routingTable                the shard routing table
         * @throws IndexShardRelocatedException if shard is marked as relocated and relocation aborted
         * @throws IOException                  if shard state could not be persisted
         */
        void updateShardState(
            ShardRouting shardRouting,
            long primaryTerm,
            BiConsumer<IndexShard, ActionListener<ResyncTask>> primaryReplicaSyncer,
            long applyingClusterStateVersion,
            Set<String> inSyncAllocationIds,
            IndexShardRoutingTable routingTable
        ) throws IOException;
    }

    public interface AllocatedIndex<T extends Shard> extends Iterable<T> {

        /**
         * Returns the index settings of this index.
         */
        IndexSettings getIndexSettings();

        /**
         * Updates the metadata of this index. Changes become visible through {@link #getIndexSettings()}.
         *
         * @param currentIndexMetadata the current index metadata
         * @param newIndexMetadata the new index metadata
         */
        void updateMetadata(IndexMetadata currentIndexMetadata, IndexMetadata newIndexMetadata);

        /**
         * Updates the mappings by applying the incoming ones
         */
        void updateMapping(IndexMetadata currentIndexMetadata, IndexMetadata newIndexMetadata) throws IOException;

        /**
         * Returns shard with given id.
         */
        @Nullable
        T getShardOrNull(int shardId);

        /// Removes shard with given id.
        ///
        /// Closes `onClosed` exactly once, however the removal ends, including when this method throws. It may be closed
        /// asynchronously, after this method returns or throws. Failures to close the shard are the responsibility of the implementation
        /// to log and swallow.
        void removeShard(int shardId, String message, Executor closeExecutor, Releasable onClosed);
    }

    public interface AllocatedIndices<T extends Shard, U extends AllocatedIndex<T>> extends Iterable<U> {

        /**
         * Creates a new {@link IndexService} for the given metadata.
         *
         * @param indexMetadata          the index metadata to create the index for
         * @param builtInIndexListener   a list of built-in lifecycle {@link IndexEventListener} that should should be used along side with
         *                               the per-index listeners
         * @param writeDanglingIndices   whether dangling indices information should be written
         * @throws ResourceAlreadyExistsException if the index already exists.
         */
        U createIndex(IndexMetadata indexMetadata, List<IndexEventListener> builtInIndexListener, boolean writeDanglingIndices)
            throws IOException;

        /**
         * Verify that the contents on disk for the given index is deleted; if not, delete the contents.
         * This method assumes that an index is already deleted in the cluster state and/or explicitly
         * through index tombstones.
         * @param index {@code Index} to make sure its deleted from disk
         * @param clusterState {@code ClusterState} to ensure the index is not part of it
         * @return IndexMetadata for the index loaded from disk
         */
        IndexMetadata verifyIndexIsDeleted(Index index, ClusterState clusterState);

        /**
         * Deletes an index that is not assigned to this node. This method cleans up all disk folders relating to the index
         * but does not deal with in-memory structures. For those call {@link #removeIndex}
         *
         * @param reason the reason why this index should be deleted
         * @param oldIndexMetadata the index metadata of the index that should be deleted
         * @param currentProject the <i>current</i> project metadata which is used to verify that the index does not exist in the project
         *                       anymore - can be null in case the whole project got deleted while there were still indices in it
         */
        void deleteUnassignedIndex(String reason, IndexMetadata oldIndexMetadata, @Nullable ProjectMetadata currentProject);

        /**
         * Removes the given index from this service and releases all associated resources. Persistent parts of the index
         * like the shards files, state and transaction logs are kept around in the case of a disaster recovery.
         *
         * @param index                the index to remove
         * @param reason               the reason to remove the index
         * @param extraInfo            extra information that will be used for logging and reporting
         * @param shardCloseExecutor   executor to use to close individual shards
         * @param onShardsClosed       closed exactly once, when all shards have been closed, whether or not removing the index succeeded
         *                             (failures to remove the index are the responsibility of the implementation to log and swallow)
         */
        void removeIndex(Index index, IndexRemovalReason reason, String extraInfo, Executor shardCloseExecutor, Releasable onShardsClosed);

        /**
         * Deletes the on-disk stores of any shards of the given index whose ID is not below its current number of shards, for example
         * because a restore reduced the shard count. Runs asynchronously, off the calling thread.
         *
         * @param metadata the current metadata of the index
         * @param listener completed when all such stores have been deleted
         */
        void deleteShardsOutsideIndexRange(IndexMetadata metadata, ActionListener<Void> listener);

        /**
         * Returns an IndexService for the specified index if exists otherwise returns <code>null</code>.
         */
        @Nullable
        U indexService(Index index);

        /**
         * Creates a shard for the specified shard routing and starts recovery.
         *
         * @param projectId              the project for the shard
         * @param shardRouting           the shard routing
         * @param recoveryTargetService  recovery service for the target
         * @param recoveryListener       a callback when recovery changes state (finishes or fails)
         * @param repositoriesService    service responsible for snapshot/restore
         * @param onShardFailure         a callback when this shard fails
         * @param globalCheckpointSyncer a callback when this shard syncs the global checkpoint
         * @param retentionLeaseSyncer   a callback when this shard syncs retention leases
         * @param targetNode             the node where this shard will be recovered
         * @param sourceNode             the source node to recover this shard from (it might be null)
         * @param clusterStateVersion    the cluster state version in which the shard was created
         * @param localRecoveryRetries   how many times this shard's recovery has already failed and been retried locally
         * @throws IOException if an I/O exception occurs when creating the shard
         */
        void createShard(
            ProjectId projectId,
            ShardRouting shardRouting,
            PeerRecoveryTargetService recoveryTargetService,
            RecoveryListener recoveryListener,
            RepositoriesService repositoriesService,
            Consumer<IndexShard.ShardFailure> onShardFailure,
            GlobalCheckpointSyncer globalCheckpointSyncer,
            RetentionLeaseSyncer retentionLeaseSyncer,
            DiscoveryNode targetNode,
            @Nullable DiscoveryNode sourceNode,
            long clusterStateVersion,
            int localRecoveryRetries
        ) throws IOException;

        /**
         * Returns shard for the specified id if it exists otherwise returns <code>null</code>.
         */
        default T getShardOrNull(ShardId shardId) {
            U indexRef = indexService(shardId.getIndex());
            if (indexRef != null) {
                return indexRef.getShardOrNull(shardId.id());
            }
            return null;
        }

        void processPendingDeletes(Index index, IndexSettings indexSettings, TimeValue timeValue) throws IOException, InterruptedException,
            ShardLockObtainFailedException;
    }

    static class ShardCloseExecutor implements Executor {

        private final ThrottledTaskRunner throttledTaskRunner;

        ShardCloseExecutor(Settings settings, Executor delegate) {
            // Closing shards may involve IO so we don't want to do too many at once. We also currently have no backpressure mechanism so
            // could build up an unbounded queue of shards to close. We think it's unlikely in practice to see this: we won't see very many
            // of these tasks in nodes which are running normally, there's not that many shards moving off such nodes, and on a
            // shutting-down node we won't be starting up any new shards so the number of these tasks is bounded by the number of shards to
            // close. The bad case would be a normally-running node with very high churn in shards, starting up new shards so fast that it
            // can't close the old ones down fast enough. Maybe we could block or throttle new shards starting while old shards are still
            // shutting down, given that starting new shards is already async. Since this seems unlikely in practice, we opt for the simple
            // approach here.
            throttledTaskRunner = new ThrottledTaskRunner(
                IndicesClusterStateService.class.getCanonicalName(),
                CONCURRENT_SHARD_CLOSE_LIMIT.get(settings),
                delegate
            );
        }

        @Override
        public void execute(Runnable command) {
            throttledTaskRunner.enqueueTask(new ActionListener<>() {
                @Override
                public void onResponse(Releasable releasable) {
                    try (releasable) {
                        command.run();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    // should be impossible, GENERIC pool doesn't reject anything
                    logger.error("unexpected failure running " + command.toString(), e);
                    assert false : new AssertionError("unexpected failure running " + command, e);
                }

                @Override
                public String toString() {
                    return command.toString();
                }
            });
        }
    }
}
