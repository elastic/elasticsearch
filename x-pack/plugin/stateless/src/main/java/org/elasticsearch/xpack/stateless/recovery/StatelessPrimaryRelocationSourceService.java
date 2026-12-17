/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.NoOpEngine;
import org.elasticsearch.index.seqno.ReplicationTracker;
import org.elasticsearch.index.seqno.RetentionLeaseNotFoundException;
import org.elasticsearch.index.seqno.RetentionLeases;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.CompositeRecoverySchedulingListener;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.indices.recovery.RecoveryClusterStateDelay;
import org.elasticsearch.indices.recovery.RecoverySchedulingListener;
import org.elasticsearch.indices.recovery.StatelessPrimaryRelocationAction;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.IndexShardCacheWarmer;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.engine.HollowCommitMetadata;
import org.elasticsearch.xpack.stateless.engine.HollowIndexEngine;
import org.elasticsearch.xpack.stateless.engine.HollowShardsMetrics;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.recovery.metering.StatelessPrimaryRelocationMetricsCollector.PrewarmWaitOutcome;
import org.elasticsearch.xpack.stateless.utils.StatelessCommitServiceProvider;
import org.elasticsearch.xpack.stateless.utils.StatelessPrimaryRelocationMetricsCollectorProvider;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.elasticsearch.common.Strings.format;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction.ID_LOOKUP_RECENCY_THRESHOLD_SETTING;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationAction.SLOW_RELOCATION_THRESHOLD_SETTING;

/// Source-side stateless primary relocation protocol. Mirrors [org.elasticsearch.indices.recovery.PeerRecoverySourceService].
/// See [StatelessPrimaryRelocationTargetService] for target side logic.
public class StatelessPrimaryRelocationSourceService extends AbstractLifecycleComponent {

    public static final Setting<TimeValue> PRE_FLUSH_SLOW_UPLOAD_QUEUE_THRESHOLD_SETTING = Setting.timeSetting(
        "stateless.cluster.primary_relocation.pre_flush_slow_upload_queue_threshold",
        TimeValue.timeValueSeconds(10),
        TimeValue.ZERO,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /// How long the source waits for the prewarm to finish before acquiring permits; value of 0 still sends the prewarm but does not
    /// wait for it (recorded as timed out).
    /// If you increase the value of this setting, also increase `stateless.cluster.primary_relocation.slow_relocation_warning_threshold`
    /// accordingly because the relocation time can be increased by up to this prewarm-wait timeout.
    public static final Setting<TimeValue> PREWARM_WAIT_TIMEOUT_SETTING = Setting.timeSetting(
        "stateless.cluster.primary_relocation.prewarm_wait_timeout",
        TimeValue.timeValueSeconds(5),
        TimeValue.ZERO,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Whether relocating a hollow shard transfers its hollow commit metadata to the target, so the target does not read the commit from
     * the object store. When disabled, the target is asked to prewarm and reads the commit from the object store.
     */
    public static final Setting<Boolean> TRANSFER_HOLLOW_COMMIT_METADATA_SETTING = Setting.boolSetting(
        "stateless.cluster.primary_relocation.transfer_hollow_commit_metadata",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private static final Logger logger = LogManager.getLogger(StatelessPrimaryRelocationSourceService.class);

    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final Executor recoveryExecutor;
    private final ThreadContext threadContext;
    private final IndicesService indicesService;
    private final HollowShardsService hollowShardsService;
    private final StatelessCommitServiceProvider statelessCommitServiceProvider;
    private final IndexShardCacheWarmer indexShardCacheWarmer;
    private final HollowShardsMetrics hollowShardsMetrics;
    private final StatelessPrimaryRelocationMetricsCollectorProvider relocationMetricsCollectorProvider;
    private final Client client;

    @Nullable
    private final ThrottledPrimaryRelocations throttledPrimaryRelocations;

    private volatile TimeValue slowRelocationWarningThreshold;
    private volatile TimeValue idLookupRecencyThreshold;
    private volatile TimeValue preFlushSlowUploadQueueThreshold;
    private volatile TimeValue prewarmWaitTimeout;
    private volatile boolean transferHollowCommitMetadata;

    public StatelessPrimaryRelocationSourceService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        IndicesService indicesService,
        HollowShardsService hollowShardsService,
        StatelessCommitServiceProvider statelessCommitServiceProvider,
        IndexShardCacheWarmer indexShardCacheWarmer,
        HollowShardsMetrics hollowShardsMetrics,
        StatelessPrimaryRelocationMetricsCollectorProvider relocationMetricsCollectorProvider,
        Client client,
        ByteSizeValue maxHeap
    ) {
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.recoveryExecutor = threadPool.generic();
        this.threadContext = threadPool.getThreadContext();
        this.indicesService = indicesService;
        this.hollowShardsService = hollowShardsService;
        this.statelessCommitServiceProvider = statelessCommitServiceProvider;
        this.indexShardCacheWarmer = indexShardCacheWarmer;
        this.hollowShardsMetrics = hollowShardsMetrics;
        this.relocationMetricsCollectorProvider = relocationMetricsCollectorProvider;
        this.client = client;
        this.throttledPrimaryRelocations = DiscoveryNode.hasRole(settings, DiscoveryNodeRole.INDEX_ROLE)
            ? new ThrottledPrimaryRelocations(clusterService, recoveryExecutor, this::startRelocationWithFreshClusterState, maxHeap)
            : null;

        clusterService.getClusterSettings()
            .initializeAndWatch(SLOW_RELOCATION_THRESHOLD_SETTING, value -> this.slowRelocationWarningThreshold = value);
        clusterService.getClusterSettings()
            .initializeAndWatch(ID_LOOKUP_RECENCY_THRESHOLD_SETTING, value -> this.idLookupRecencyThreshold = value);
        clusterService.getClusterSettings()
            .initializeAndWatch(PRE_FLUSH_SLOW_UPLOAD_QUEUE_THRESHOLD_SETTING, value -> this.preFlushSlowUploadQueueThreshold = value);
        clusterService.getClusterSettings().initializeAndWatch(PREWARM_WAIT_TIMEOUT_SETTING, value -> this.prewarmWaitTimeout = value);
        clusterService.getClusterSettings()
            .initializeAndWatch(TRANSFER_HOLLOW_COMMIT_METADATA_SETTING, value -> this.transferHollowCommitMetadata = value);
    }

    /// Registers the shared recovery scheduling listeners (available via Guice when the transport action is constructed).
    public void registerRecoverySchedulingListeners(CompositeRecoverySchedulingListener schedulingListeners) {
        if (throttledPrimaryRelocations != null) {
            throttledPrimaryRelocations.registerRecoverySchedulingListeners(schedulingListeners);
        }
    }

    @Override
    protected void doStart() {
        if (throttledPrimaryRelocations != null) {
            clusterService.addListener(throttledPrimaryRelocations);
            throttledPrimaryRelocations.start();
        }
    }

    @Override
    protected void doStop() {
        if (throttledPrimaryRelocations != null) {
            // Stop accepting source-side relocation requests and drain the queue.
            throttledPrimaryRelocations.close();
            throttledPrimaryRelocations.cancelAllPendingRelocationsOnServiceClosed();
            clusterService.removeListener(throttledPrimaryRelocations);
        }
    }

    @Override
    protected void doClose() {
        // Waits for any active relocations still in flight when doStop() ran. By the time doClose() is called,
        // IndicesService has already closed all shards, and TransportService is already stopped.
        // A relocation that reaches any transport communication point (prewarm or primary-context handoff) therefore
        // fails immediately.
        // A relocation that is mid-way through a blob-store operation (pre-flush or markRelocating) will run
        // that upload to completion before noticing the shard is closed, so this wait is bounded by the duration
        // of whichever blob-store I/O is already in flight, typically seconds, should be at most a few minutes.
        // A relocation waiting on primary operation permits (inside IndexShard#relocated) will unblock once in-flight
        // writes fail and release their permits. In the pathological case the permit wait has a 30-minute timeout.
        if (throttledPrimaryRelocations != null && throttledPrimaryRelocations.isEmpty() == false) {
            throttledPrimaryRelocations.awaitEmpty();
        }
    }

    /// Returns the [ThrottledPrimaryRelocations] instance to register as an [IndexEventListener] in the plugin.
    /// Returns `null` on search nodes where no throttling is needed.
    @Nullable
    public ThrottledPrimaryRelocations indexEventListener() {
        return throttledPrimaryRelocations;
    }

    void startRelocation(Task task, StatelessPrimaryRelocationAction.Request request, ActionListener<StartRelocationResponse> listener) {
        final var parentClient = new ParentTaskAssigningClient(client, clusterService.localNode(), task);

        RecoveryClusterStateDelay.ensureClusterStateVersion(
            request.clusterStateVersion(),
            clusterService,
            recoveryExecutor,
            threadContext,
            listener.delegateResponse((l, e) -> {
                logger.warn(format("%s recovery [%s]: primary relocation failed", request.shardId(), request.targetAllocationId()), e);
                l.onFailure(e);
            }),
            new Consumer<>() {
                @Override
                public void accept(ActionListener<StartRelocationResponse> l) {
                    final IndexShard indexShard;
                    try {
                        final var indexService = indicesService.indexServiceSafe(request.shardId().getIndex());
                        indexShard = indexService.getShard(request.shardId().id());
                    } catch (Exception e) {
                        l.onFailure(e);
                        return;
                    }
                    assert throttledPrimaryRelocations != null : "startRelocation cannot called on non-index nodes";
                    throttledPrimaryRelocations.enqueueRelocation(parentClient, request, indexShard, l);
                }

                @Override
                public String toString() {
                    return "recovery [" + request + "]";
                }
            }
        );
    }

    /// @param listener is completed with `true` once the target has finished prewarming and with `false` if the prewarm is not sent,
    /// or with a failure if sending the prewarm or the prewarm itself failed
    private void initiatePrewarm(
        Client parentClient,
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        ActionListener<Boolean> listener
    ) {
        try {
            final ShardId shardId = request.shardId();
            final StatelessCommitService statelessCommitService = statelessCommitServiceProvider.get();
            final BatchedCompoundCommit latestBcc = statelessCommitService.getLatestUploadedBcc(shardId);
            if (latestBcc == null) {
                logger.trace("{} no uploaded BCC found, skipping initiate prewarm", shardId);
                listener.onResponse(false);
                return;
            }

            final var engine = indexShard.getEngineOrNull();
            boolean hasRecentIdLookup = engine != null && engine.hasRecentIdLookup(idLookupRecencyThreshold);

            // Hollowable shards are not prewarmed since they are hollowed during relocation, and hollow shards are not prewarmed if their
            // hollow commit metadata is transferred in the handoff.
            final boolean hollowCommitMetadataTransferred = engine instanceof HollowIndexEngine && transferHollowCommitMetadata;
            if (hollowCommitMetadataTransferred || hollowShardsService.isHollowableIndexShard(indexShard)) {
                listener.onResponse(false);
                return;
            }

            parentClient.execute(
                TransportStatelessPrimaryRelocationPrewarmAction.TYPE,
                new TransportStatelessPrimaryRelocationPrewarmAction.PrewarmRequest(
                    request.targetNode(),
                    new TransportStatelessPrimaryRelocationPrewarmAction.Request(
                        shardId,
                        request.targetAllocationId(),
                        new BlobFileWithLength(latestBcc.toBccBlob(), latestBcc.calculateBccBlobLength()),
                        hasRecentIdLookup
                    )
                ),
                listener.map(ignored -> true)
            );
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    private void startRelocationWithFreshClusterState(
        Client parentClient,
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        ActionListener<StartRelocationResponse> listener
    ) {
        logger.debug(
            "[{}]: starting unsearchable primary relocation to [{}] with allocation ID [{}]",
            request.shardId(),
            request.targetNode().descriptionWithoutAttributes(),
            request.targetAllocationId()
        );
        final long beforeRelocation = threadPool.relativeTimeInMillis();

        final Engine preFlushEngine;
        try {
            preFlushEngine = ensureIndexTierAllowedEngine(indexShard.getEngineOrNull(), indexShard.state(), indexShard.routingEntry());
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        logShardStats("flushing before acquiring all primary operation permits", indexShard, preFlushEngine);

        final var threadDumpListener = SlowRelocationLogger.slowShardOperationListener(
            indexShard,
            request.targetAllocationId(),
            slowRelocationWarningThreshold,
            "flush and acquire permits",
            indexShard::getActiveOperationsCount
        );

        final long beforeInitialFlush = threadPool.relativeTimeInMillis();

        final RelocationSourceMetrics.Builder relocationSourceMetricsBuilder = new RelocationSourceMetrics.Builder();
        final var diagnostics = new RelocationDiagnostics(
            IndexDirectory.unwrapDirectory(indexShard.store().directory()).localFileCloseStats()
        );
        diagnostics.startPreFlushWindow();
        preFlush(preFlushEngine, beforeInitialFlush).<TimeValue>andThen((l, preFlushResult) -> {
            diagnostics.endPreFlushWindow(preFlushResult);
            prewarmBestEffort(parentClient, request, indexShard, beforeInitialFlush, l);
        }).addListener(listener.delegateFailureAndWrap((listener0, initialFlushDuration) -> {
            acquirePermitsAndHandoff(
                parentClient,
                request,
                indexShard,
                initialFlushDuration,
                beforeRelocation,
                relocationSourceMetricsBuilder,
                diagnostics,
                threadDumpListener,
                listener0
            );
        }), recoveryExecutor, threadContext);
    }

    private SubscribableListener<Engine.FlushResult> preFlush(Engine preFlushEngine, long beforeInitialFlush) {
        // Wait for the current commit to be durably uploaded before acquiring permits so the upload queue drains first.
        // If this takes longer than preFlushSlowUploadQueueThreshold set waitIfOnGoing=true so the accumulated BCC uploads
        // in the queue are uploaded before we acquire the permits. NB the flush has force=false so may do nothing.
        final var preFlushStep = new SubscribableListener<Engine.FlushResult>();
        if (preFlushEngine instanceof IndexEngine indexEngine) {
            SubscribableListener.newForked(indexEngine::waitForCurrentCommitDurability).<Engine.FlushResult>andThen(
                recoveryExecutor,
                threadContext,
                (l, unused) -> {
                    assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);
                    long elapsed = threadPool.relativeTimeInMillis() - beforeInitialFlush;
                    boolean waitIfOngoing = elapsed >= preFlushSlowUploadQueueThreshold.millis();
                    indexEngine.flush(false, waitIfOngoing, l);
                }
            ).addListener(preFlushStep);
        } else {
            // HollowIndexEngine (hollow shards) and NoOpEngine (closed indices) have nothing to flush or wait for.
            preFlushStep.onResponse(Engine.FlushResult.FLUSH_REQUEST_PROCESSED_AND_NOT_PERFORMED);
        }
        return preFlushStep;
    }

    /// Sends the "prewarm" request to the target and completes `l` once it settles (success, failure, or timeout) with the
    /// pre-flush duration. Prewarming is purely best-effort: its own outcome never fails `l`, only a metric records it.
    private void prewarmBestEffort(
        Client parentClient,
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        long beforeInitialFlush,
        ActionListener<TimeValue> l
    ) {
        // get the duration here and pass to next listener so that the flush-duration does not include the waiting time (timeout below)
        final var initialFlushDuration = getTimeSince(beforeInitialFlush);

        // send the "prewarm" after the "preflush" so the prewarmed shard on the target is closer to the one we flush,
        // and hence handoff completes sooner, and we hold the permits for less time
        final long beforePrewarm = threadPool.rawRelativeTimeInMillis();
        final var prewarmStep = new SubscribableListener<Boolean>();
        prewarmStep.addTimeout(prewarmWaitTimeout, threadPool, recoveryExecutor);
        initiatePrewarm(parentClient, request, indexShard, prewarmStep);
        // prewarming is best-effort, in case of failures we continue
        prewarmStep.addListener(ActionListener.runAfter(ActionListener.wrap(prewarmSent -> {
            relocationMetricsCollectorProvider.get()
                .recordRelocationSourcePrewarmWait(
                    threadPool.rawRelativeTimeInMillis() - beforePrewarm,
                    prewarmSent ? PrewarmWaitOutcome.COMPLETED : PrewarmWaitOutcome.NOT_SENT
                );
        }, e -> {
            logger.debug(format("%s ignoring prewarm failure or timeout", request.shardId()), e);
            relocationMetricsCollectorProvider.get()
                .recordRelocationSourcePrewarmWait(
                    threadPool.rawRelativeTimeInMillis() - beforePrewarm,
                    e instanceof ElasticsearchTimeoutException ? PrewarmWaitOutcome.TIMED_OUT : PrewarmWaitOutcome.FAILED
                );
        }), () -> l.onResponse(initialFlushDuration)));
    }

    private void acquirePermitsAndHandoff(
        Client parentClient,
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        TimeValue initialFlushDuration,
        long beforeRelocation,
        RelocationSourceMetrics.Builder relocationSourceMetricsBuilder,
        RelocationDiagnostics diagnostics,
        ActionListener<Void> threadDumpListener,
        ActionListener<StartRelocationResponse> listener
    ) {
        final long beforeAcquiringPermits = threadPool.relativeTimeInMillis();
        if (indexShard.getEngineOrNull() == null) {
            listener.onFailure(new AlreadyClosedException("shard " + indexShard.shardId() + " closed during relocation"));
            return;
        }
        // Completed with the pinned upload bound by markRelocating, failed below if the handoff never gets that far.
        // See StatelessCommitService#installUploadBoundListener
        final var uploadBoundListener = new SubscribableListener<Long>();
        indexShard.relocated(request.targetNode().getId(), request.targetAllocationId(), (primaryContext, handoffResultListener) -> {
            try {
                handoffPrimaryContext(
                    parentClient,
                    request,
                    indexShard,
                    primaryContext,
                    relocationSourceMetricsBuilder,
                    beforeRelocation,
                    beforeAcquiringPermits,
                    initialFlushDuration,
                    diagnostics,
                    uploadBoundListener,
                    threadDumpListener,
                    handoffResultListener
                );
            } catch (Exception e) {
                // Unwind before IndexShard#relocated releases the operation permits, such that a retry stays blocked
                // until state is clean. No-op if markRelocating already completed the listener.
                uploadBoundListener.onFailure(e);
                throw e;
            }
        }, listener.map(unused -> new StartRelocationResponse(relocationSourceMetricsBuilder.build())));
    }

    private void handoffPrimaryContext(
        Client parentClient,
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        ReplicationTracker.PrimaryContext primaryContext,
        RelocationSourceMetrics.Builder relocationSourceMetricsBuilder,
        long beforeRelocation,
        long beforeAcquiringPermits,
        TimeValue initialFlushDuration,
        RelocationDiagnostics diagnostics,
        SubscribableListener<Long> uploadBoundListener,
        ActionListener<Void> threadDumpListener,
        ActionListener<Void> handoffResultListener
    ) throws Exception {
        threadDumpListener.onResponse(null);
        // Install the upload bound listener before the final flush, so that a registering search shard cannot pick up a
        // commit above the upload bound that markRelocating pins after it.
        statelessCommitServiceProvider.get().installUploadBoundListener(indexShard, uploadBoundListener);
        Engine engine = ensureIndexTierAllowedEngine(indexShard.getEngineOrNull(), indexShard.state(), indexShard.routingEntry());
        logShardStats("obtained primary context", indexShard, engine);
        logger.debug("[{}] obtained primary context: [{}]", request.shardId(), primaryContext);
        final var acquirePermitsDuration = getTimeSince(beforeAcquiringPermits);

        // Do not wait on flush durability as we will wait at the stateless commit service level for the upload
        final long beforeFinalFlush = threadPool.relativeTimeInMillis();

        final boolean hasRecentIdLookup = engine.hasRecentIdLookup(idLookupRecencyThreshold);
        // The flush itself, apart from the upload wait that follows: measured on the raw clock (the thread pool's relative clocks,
        // nanos included, are cached and tick every 200ms), with the local-file closes it does, and covered by its own thread dumps
        // since the "flush and acquire permits" ones stop here.
        final long beforeFinalFlushNanos = System.nanoTime();
        diagnostics.startFinalFlushWindow(indexShard.getIndexBufferRAMBytesUsed());
        final var finalFlushDumpListener = SlowRelocationLogger.slowShardOperationListener(
            indexShard,
            request.targetAllocationId(),
            slowRelocationWarningThreshold,
            "flush after acquiring permits",
            null
        );
        final FlushOutcome flushOutcome;
        try {
            flushOutcome = finalFlushOrHollow(indexShard, engine);
        } catch (Exception e) {
            finalFlushDumpListener.onFailure(e);
            throw e;
        }
        finalFlushDumpListener.onResponse(null);
        final long afterFinalFlushNanos = System.nanoTime();
        diagnostics.endFinalFlushWindow(TimeValue.timeValueNanos(afterFinalFlushNanos - beforeFinalFlushNanos));
        // a hollowed shard was not flushed; keep the flush histograms to flushes so their distribution means what it says
        if (flushOutcome.relocatedAsHollow() == false) {
            relocationMetricsCollectorProvider.get()
                .recordRelocationSourceFinalFlush(
                    diagnostics.finalFlushOnlyDuration().millis(),
                    diagnostics.indexBufferBytesAtPermits(),
                    diagnostics.finalFlushCloses().onThreadCount(),
                    diagnostics.finalFlushCloses().onThreadNanos()
                );
        }
        logger.debug("[{}] {}", request.shardId(), diagnostics);

        final var localCheckpoints = new HashMap<>(primaryContext.getCheckpointStates());
        final var sourceCheckpoints = localCheckpoints.get(indexShard.routingEntry().allocationId().getId());
        localCheckpoints.put(request.targetAllocationId(), sourceCheckpoints);

        final var targetNodeId = request.targetNode().getId();
        try {
            indexShard.removePeerRecoveryRetentionLease(targetNodeId, ActionListener.noop());
        } catch (RetentionLeaseNotFoundException e) {
            // ok, we don't know it exists here
        }
        indexShard.cloneLocalPeerRecoveryRetentionLease(targetNodeId, ActionListener.noop());

        final var retentionLeases = indexShard.getRetentionLeases();
        final var leaseId = ReplicationTracker.getPeerRecoveryRetentionLeaseId(targetNodeId);
        if (retentionLeases.contains(leaseId) == false) {
            // This is practically impossible, we only just created this lease, but in theory it could happen since leases have
            // time-based expiry.
            throw new RetentionLeaseNotFoundException(leaseId);
        }

        final var beforeSendingContext = new AtomicLong();
        final var latestBccBlobLength = new AtomicLong(-1L);
        final var otherBlobFilesCount = new AtomicLong(-1L);
        final var markedShardAsRelocating = new SubscribableListener<Void>();
        final StatelessCommitService statelessCommitService = statelessCommitServiceProvider.get();
        ActionListener<Void> handoffCompleteListener = statelessCommitService.markRelocating(
            indexShard.shardId(),
            flushOutcome.lastFlushedGeneration(),
            markedShardAsRelocating
        );

        // Create a compound listener which will trigger both the stateless commit service listener and top-level
        // handoffResultListener
        ActionListener<ActionResponse.Empty> compoundHandoffListener = new ActionListener<>() {
            @Override
            public void onResponse(ActionResponse.Empty unused) {
                final var relocationDuration = getTimeSince(beforeRelocation);

                logger.debug("[{}] primary context handoff succeeded", request.shardId());
                final TimeValue secondFlushDuration = getTimeBetween(beforeFinalFlush, beforeSendingContext.get());
                final TimeValue handOffDuration = getTimeSince(beforeSendingContext.get());
                relocationSourceMetricsBuilder.recordInitialFlushDuration(initialFlushDuration.millis());
                relocationSourceMetricsBuilder.recordAcquirePermitsDuration(acquirePermitsDuration.millis());
                relocationSourceMetricsBuilder.recordSecondFlushDuration(secondFlushDuration.millis());
                relocationSourceMetricsBuilder.recordHandoffDuration(handOffDuration.millis());

                maybeLogSlowRelocation(
                    request,
                    indexShard,
                    relocationDuration,
                    initialFlushDuration,
                    acquirePermitsDuration,
                    secondFlushDuration,
                    handOffDuration,
                    hasRecentIdLookup,
                    flushOutcome.relocatedAsHollow(),
                    latestBccBlobLength.get(),
                    otherBlobFilesCount.get(),
                    diagnostics
                );

                try {
                    handoffCompleteListener.onResponse(null);
                } finally {
                    handoffResultListener.onResponse(null);
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    handoffCompleteListener.onFailure(e);
                } finally {
                    handoffResultListener.onFailure(e);
                }
            }
        };

        markedShardAsRelocating.addListener(compoundHandoffListener.delegateFailureAndWrap((finalHandoffListener, v) -> {
            logger.debug("[{}] flush complete, handing off primary context", request.shardId());
            beforeSendingContext.set(threadPool.relativeTimeInMillis());
            diagnostics.endUploadWaitWindow(TimeValue.timeValueNanos(System.nanoTime() - afterFinalFlushNanos));
            if (flushOutcome.relocatedAsHollow() == false) {
                relocationMetricsCollectorProvider.get()
                    .recordRelocationSourceUploadWait(
                        diagnostics.uploadWaitDuration().millis(),
                        diagnostics.uploadWaitCloses().totalNanos()
                    );
            }
            logger.debug("[{}] {}", request.shardId(), diagnostics);

            assert assertLastCommitSequenceNumberConsistency(indexShard, sourceCheckpoints, false);

            sendHandoff(
                parentClient,
                request,
                indexShard,
                primaryContext,
                statelessCommitService,
                localCheckpoints,
                retentionLeases,
                hasRecentIdLookup,
                latestBccBlobLength,
                otherBlobFilesCount,
                finalHandoffListener
            );
        }), recoveryExecutor, threadContext);
    }

    /// The outcome of [#finalFlushOrHollow]: whether the shard ended up hollow, and the generation to mark as relocating from.
    private record FlushOutcome(boolean relocatedAsHollow, long lastFlushedGeneration) {}

    /// Performs the final flush right after acquiring the primary context, hollowing the shard if it's eligible.
    private FlushOutcome finalFlushOrHollow(IndexShard indexShard, Engine engine) throws Exception {
        final var shardId = indexShard.shardId();
        if (engine instanceof IndexEngine indexEngine) {
            if (hollowShardsService.isHollowableIndexShard(indexShard, false)) {
                // Resetting the IndexEngine hollows the shard and switches to a HollowIndexEngine and blocks ingestion
                // The block will be removed when the source shard is successfully relocated and closed,
                // or will remain in place if the relocation fails until the shard is unhollowed.
                logger.debug(() -> "hollowing index engine for shard " + shardId);

                final var idxVersion = indexShard.indexSettings().getIndexVersionCreated();
                if (idxVersion.before(IndexVersions.READ_SI_FILES_FROM_MEMORY_FOR_HOLLOW_COMMITS)) {
                    // The HollowIndexEngine potentially needs to read referenced .si files.
                    // On or after the READ_SI_FILES_FROM_MEMORY_FOR_HOLLOW_COMMITS index version those files wil be read from
                    // memory but before that version, we should prewarm to brings them in the cache in parallel, rather than
                    // letting the engine fetch them on-demand sequentially.
                    indexShardCacheWarmer.preWarmIndexShardCache(indexShard, SharedBlobCacheWarmingService.Type.HOLLOWING);
                }

                long startTime = threadPool.relativeTimeInMillisSupplier().getAsLong();
                try {
                    indexShard.resetEngine(newEngine -> {
                        assert newEngine instanceof HollowIndexEngine : shardId + " has non-hollow engine " + newEngine;
                        assert newEngine.getEngineConfig().getEngineResetLock().isWriteLockedByCurrentThread() : shardId;
                        newEngine.refresh("hollowing"); // warms up reader managers
                    });
                } catch (Exception e) {
                    indexShard.failShard("failed to reset index engine for shard " + shardId, e);
                    throw e;
                }
                hollowShardsService.addHollowShard(indexShard, "hollowing");
                hollowShardsMetrics.hollowSuccessCounter().increment();
                hollowShardsMetrics.hollowTimeMs().record(threadPool.relativeTimeInMillisSupplier().getAsLong() - startTime);
                engine = indexShard.getEngineOrNull();
                assert engine == null || engine instanceof HollowIndexEngine : engine;
                if (engine == null) {
                    throw new AlreadyClosedException("shard " + shardId + " closed during relocation");
                }
            } else {
                indexEngine.flush(false, true, ActionListener.noop());
            }
        } else if (engine instanceof HollowIndexEngine) {
            hollowShardsService.ensureHollowShard(shardId, true, "hollow shard " + shardId + " should have an ingestion blocker");
        }
        logShardStats("flush after acquiring primary context completed", indexShard, engine);
        final boolean relocatedAsHollow = engine instanceof HollowIndexEngine;
        long lastFlushedGeneration = engine instanceof HollowIndexEngine hollowEngine
            ? hollowEngine.getHollowCommitMetadata().generation()
            : engine.getLastCommittedSegmentInfos().getGeneration();
        return new FlushOutcome(relocatedAsHollow, lastFlushedGeneration);
    }

    /// Logs a structured, slow-relocation-threshold-gated summary of a completed handoff. Pure diagnostics: never affects
    /// control flow, hence the long but flat parameter list of already-computed values.
    private void maybeLogSlowRelocation(
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        TimeValue relocationDuration,
        TimeValue initialFlushDuration,
        TimeValue acquirePermitsDuration,
        TimeValue secondFlushDuration,
        TimeValue handOffDuration,
        boolean hasRecentIdLookup,
        boolean relocatedAsHollow,
        long latestBccBlobLength,
        long otherBlobFilesCount,
        RelocationDiagnostics diagnostics
    ) {
        boolean aboveThreshold = relocationDuration.getMillis() >= slowRelocationWarningThreshold.getMillis();
        if (aboveThreshold == false && logger.isDebugEnabled() == false) {
            return;
        }
        final var indexingStats = indexShard.indexingStats().getTotal();
        final boolean shuttingDown = isShuttingDown();
        final var fields = new HashMap<String, Object>();
        fields.put("elasticsearch.primary.relocation.shard", request.shardId().toString());
        fields.put("elasticsearch.primary.relocation.target_allocation_id", request.targetAllocationId());
        fields.put("elasticsearch.primary.relocation.source_node", clusterService.localNode().getName());
        fields.put("elasticsearch.primary.relocation.target_node", request.targetNode().getName());
        fields.put("elasticsearch.primary.relocation.shutting_down", shuttingDown);
        fields.put("elasticsearch.primary.relocation.hollow", relocatedAsHollow);
        fields.put("elasticsearch.primary.relocation.duration", relocationDuration.millis());
        fields.put("elasticsearch.primary.relocation.initial_flush_duration", initialFlushDuration.millis());
        fields.put("elasticsearch.primary.relocation.acquire_permits_duration", acquirePermitsDuration.millis());
        fields.put("elasticsearch.primary.relocation.second_flush_duration", secondFlushDuration.millis());
        fields.put("elasticsearch.primary.relocation.handoff_duration", handOffDuration.millis());
        fields.put("elasticsearch.primary.relocation.has_recent_id_lookup", hasRecentIdLookup);
        fields.put("elasticsearch.primary.write_load", indexingStats.getWriteLoad());
        fields.put("elasticsearch.primary.recent_write_load", indexingStats.getRecentWriteLoad());
        fields.put("elasticsearch.primary.peak_write_load", indexingStats.getPeakWriteLoad());
        if (latestBccBlobLength >= 0) {
            fields.put("elasticsearch.primary.relocation.bcc_blob_length_in_bytes", latestBccBlobLength);
            fields.put("elasticsearch.primary.relocation.other_blobs_count", otherBlobFilesCount);
        }
        diagnostics.putLogFields(fields);
        final var message = new ESLogMessage(
            "[{}] primary shard relocation took [{}] (shutting down={}, has recent id lookup={}) "
                + "(including [{}] to flush, [{}] to acquire permits, [{}] to flush again and [{}] to handoff context) "
                + "which is {} the warn threshold of [{}]; {}",
            request.shardId(),
            relocationDuration,
            shuttingDown,
            hasRecentIdLookup,
            initialFlushDuration,
            acquirePermitsDuration,
            secondFlushDuration,
            handOffDuration,
            aboveThreshold ? "above" : "below",
            slowRelocationWarningThreshold,
            diagnostics
        ).withFields(fields);
        logger.log(Level.INFO, message);
    }

    /// Builds and sends the primary-context handoff request to the target: the final step before permits are released.
    private void sendHandoff(
        Client parentClient,
        StatelessPrimaryRelocationAction.Request request,
        IndexShard indexShard,
        ReplicationTracker.PrimaryContext primaryContext,
        StatelessCommitService statelessCommitService,
        Map<String, ReplicationTracker.CheckpointState> localCheckpoints,
        RetentionLeases retentionLeases,
        boolean hasRecentIdLookup,
        AtomicLong latestBccBlobLength,
        AtomicLong otherBlobFilesCount,
        ActionListener<ActionResponse.Empty> finalHandoffListener
    ) {
        final var shardId = indexShard.shardId();
        // We send info about the latest BCC and blobs, so target node can avoid LISTing the object store.
        final BatchedCompoundCommit latestBcc = statelessCommitService.getLatestUploadedBcc(shardId);
        assert latestBcc != null : "no uploaded BCC for shard " + shardId;
        final long blobLength = latestBcc.calculateBccBlobLength();
        final BccBlob latestBccBlob = latestBcc.toBccBlob();
        final Set<BccBlob> lastCommitBlobs = new HashSet<>();
        for (Blob blob : latestBcc.lastCompoundCommit().getBlobs()) {
            // TODO(merge-blobs) Ignoring merge blobs here until the feature is fully supported
            if (blob instanceof BccBlob bccBlob) {
                lastCommitBlobs.add(bccBlob);
            }
        }
        final var lastCommitIsHollow = latestBcc.lastCompoundCommit().hollow();
        // This happens after markRelocating() has triggered the listener. The latest uploaded BCC will be the last. No new
        // BCCs will be uploaded after that. However, there could still be VBCCs after the last BCC that we need to ignore.
        // Thus, we pass the generation of the last BCC.
        final Set<BccBlob> otherBccBlobs = statelessCommitService.getTrackedUploadedBccBlobsUpTo(
            shardId,
            latestBcc.primaryTermAndGeneration().generation()
        );
        otherBccBlobs.remove(latestBccBlob);
        latestBccBlobLength.set(blobLength);
        otherBlobFilesCount.set(otherBccBlobs.size());

        final var handoffEngine = indexShard.getEngineOrNull();
        if (handoffEngine == null) {
            finalHandoffListener.onFailure(new AlreadyClosedException("shard " + shardId + " closed during relocation"));
            return;
        }
        final HollowShardRecoveryState hollowRecoveryState = transferHollowCommitMetadata
            && handoffEngine instanceof HollowIndexEngine hollowEngine
                ? hollowRecoveryState(shardId, hollowEngine.getHollowCommitMetadata(), latestBcc)
                : null;
        parentClient.execute(
            TransportStatelessPrimaryRelocationHandoffAction.TYPE,
            new TransportStatelessPrimaryRelocationHandoffAction.HandoffRequest(
                request.targetNode(),
                new TransportStatelessPrimaryRelocationHandoffAction.Request(
                    request.recoveryId(),
                    request.shardId(),
                    new ReplicationTracker.PrimaryContext(
                        primaryContext.clusterStateVersion(),
                        localCheckpoints,
                        primaryContext.getRoutingTable()
                    ),
                    retentionLeases,
                    statelessCommitService.getSearchNodesPerCommit(indexShard.shardId()),
                    new BlobFileWithLength(latestBccBlob, blobLength),
                    otherBccBlobs,
                    hasRecentIdLookup,
                    lastCommitBlobs,
                    lastCommitIsHollow,
                    hollowRecoveryState
                )
            ),
            finalHandoffListener
        );
    }

    /**
     * Returns the hollow commit metadata to transfer to the relocation target, or {@code null} if the target must read the latest
     * commit from the object store.
     *
     * @param metadata the hollow commit metadata of the engine, or {@code null} if the engine is not hollow
     */
    @Nullable
    static HollowShardRecoveryState hollowRecoveryState(
        ShardId shardId,
        @Nullable HollowCommitMetadata metadata,
        BatchedCompoundCommit latestBcc
    ) {
        if (metadata != null && latestBcc.lastCompoundCommit().hollow()) {
            if (HollowShardRecoveryState.matches(latestBcc, metadata)) {
                return new HollowShardRecoveryState(latestBcc, metadata);
            }
            // A concurrent flush (e.g. by a force merge) can upload another hollow commit after the engine was hollowed
            logger.debug(
                "{} hollow engine commit generation [{}] does not match the latest uploaded commit generation [{}], not transferring it",
                shardId,
                metadata.generation(),
                latestBcc.lastCompoundCommit().generation()
            );
        }
        return null;
    }

    private void logShardStats(String message, IndexShard indexShard, Engine engine) {
        if (logger.isDebugEnabled()) {
            logger.debug(
                "{}: {}. Flush stats [{}], Translog stats [{}], Merge stats [{}], Commit stats [{}], Segments {}",
                indexShard.shardId(),
                message,
                Strings.toString(indexShard.flushStats()),
                Strings.toString(indexShard.translogStats()),
                Strings.toString(indexShard.mergeStats()),
                Strings.toString(engine.commitStats()),
                engine instanceof HollowIndexEngine ? "(empty due to hollow engine)" : engine.segments()
            );
        }
    }

    private Engine ensureIndexTierAllowedEngine(Engine engine, IndexShardState indexShardState, ShardRouting shardRouting) {
        if (engine instanceof IndexEngine || engine instanceof HollowIndexEngine || engine instanceof NoOpEngine) {
            return engine;
        } else if (engine == null) {
            throw new AlreadyClosedException("source shard closed before recovery started: " + shardRouting);
        } else {
            final var message = format(
                "not an allowed engine on indexing tier: %s [indexShardState=%s, shardRouting=%s]",
                engine,
                indexShardState,
                shardRouting
            );
            assert false : message;
            throw new IllegalStateException(message);
        }
    }

    static boolean assertLastCommitSequenceNumberConsistency(
        IndexShard indexShard,
        ReplicationTracker.CheckpointState sourceCheckpoints,
        boolean flushFirst
    ) {
        // cannot use persisted seqnos for validation when durability is async, since then the durability happens outside the
        // operation permit.
        if (indexShard.indexSettings().getTranslogDurability() == Translog.Durability.REQUEST && Randomness.get().nextBoolean()) {
            // don't acquire a commit every time, lest it disturb something else
            final var engine = indexShard.getEngineOrNull();
            if (engine == null) {
                assert indexShard.state() == IndexShardState.CLOSED : indexShard.shardId() + " engine null but index not closed";
            } else {
                try (var commitRef = engine.acquireLastIndexCommit(flushFirst)) {
                    final var indexCommit = commitRef.getIndexCommit();
                    final var userData = indexCommit.getUserData();
                    final var localCheckpoint = Long.toString(sourceCheckpoints.getLocalCheckpoint());
                    assert localCheckpoint.equals(userData.get(SequenceNumbers.LOCAL_CHECKPOINT_KEY))
                        && localCheckpoint.equals(userData.get(SequenceNumbers.MAX_SEQ_NO))
                        : indexShard.shardId() + ": " + sourceCheckpoints + " vs " + userData;
                } catch (IOException e) {
                    throw new AssertionError("unexpected", e);
                } catch (IllegalStateException e) {
                    assert indexShard.state() == IndexShardState.CLOSED : e;
                }
            }
        }
        return true;
    }

    private TimeValue getTimeSince(long startTimeMillis) {
        return getTimeBetween(startTimeMillis, threadPool.relativeTimeInMillis());
    }

    private TimeValue getTimeBetween(long start, long finish) {
        return TimeValue.timeValueMillis(Math.max(0, finish - start));
    }

    private boolean isShuttingDown() {
        return clusterService.state()
            .metadata()
            .nodeShutdowns()
            .contains(clusterService.localNode().getId(), SingleNodeShutdownMetadata.Type.SIGTERM);
    }

    // visible for testing
    static final class ThrottledPrimaryRelocations implements ClusterStateListener, IndexEventListener {

        @FunctionalInterface
        interface RelocationRunner {
            void doRun(
                Client parentClient,
                StatelessPrimaryRelocationAction.Request request,
                IndexShard shard,
                ActionListener<StartRelocationResponse> listener
            );

            /// Runs [#doRun] and fails `listener` if it throws.
            default void run(
                Client parentClient,
                StatelessPrimaryRelocationAction.Request request,
                IndexShard shard,
                ActionListener<StartRelocationResponse> listener
            ) {
                ActionListener.run(listener, l -> doRun(parentClient, request, shard, l));
            }
        }

        private volatile CompositeRecoverySchedulingListener schedulingListeners;
        private final ClusterService clusterService;
        private final Executor executor;
        private final RelocationRunner runner;
        private final ByteSizeValue maxHeap;

        /// Effective max concurrent outgoing relocations, see [DataNodeRecoveryThrottlingSettings#watchOutgoingRecoveryLimit].
        private int effectiveMaxConcurrentOutgoingRelocations;
        private int activeRelocationCount = 0;

        private final Queue<PendingRelocation> pendingRelocations = new ArrayDeque<>();

        private boolean closed = false;

        ThrottledPrimaryRelocations(ClusterService clusterService, Executor executor, RelocationRunner runner, ByteSizeValue maxHeap) {
            this.clusterService = clusterService;
            this.executor = executor;
            this.runner = runner;
            this.maxHeap = maxHeap;
        }

        void start() {
            DataNodeRecoveryThrottlingSettings.watchOutgoingRecoveryLimit(
                clusterService.getClusterSettings(),
                maxHeap,
                this::applyMaxConcurrentOutgoingRelocations
            );
        }

        @Override
        public void clusterChanged(ClusterChangedEvent event) {
            if (event.nodesRemoved()) {
                for (DiscoveryNode node : event.nodesDelta().removedNodes()) {
                    cancelPendingRelocations(pending -> pending.request().targetNode().equals(node), new NodeClosedException(node));
                }
            }
        }

        @Override
        public void beforeIndexShardClosed(ShardId shardId, @Nullable IndexShard indexShard, Settings indexSettings) {
            if (indexShard != null) {
                cancelPendingRelocations(
                    pending -> pending.shard() == indexShard,
                    new AlreadyClosedException(Strings.format("cancelling pending relocation for closed shard %s", indexShard.shardId()))
                );
            }
        }

        // visible for testing
        synchronized void close() {
            this.closed = true;
        }

        // visible for testing
        synchronized boolean closed() {
            return this.closed;
        }

        // visible for testing
        void registerRecoverySchedulingListeners(CompositeRecoverySchedulingListener schedulingListeners) {
            assert this.schedulingListeners == null : "already registered scheduling listeners";
            this.schedulingListeners = schedulingListeners;
        }

        private CompositeRecoverySchedulingListener schedulingListeners() {
            final var listeners = schedulingListeners;
            assert listeners != null : "ThrottledPrimaryRelocations scheduling listeners were not registered";
            return listeners;
        }

        // visible for testing
        synchronized int activeRelocationCount() {
            return activeRelocationCount;
        }

        // visible for testing
        synchronized int queuedRelocationCount() {
            return pendingRelocations.size();
        }

        /// Always enqueues first to preserve FIFO ordering across all relocations.
        /// Attempts to start pending items (if slots are available) after enqueuing.
        void enqueueRelocation(
            Client parentClient,
            StatelessPrimaryRelocationAction.Request request,
            IndexShard shard,
            ActionListener<StartRelocationResponse> listener
        ) {
            final boolean alreadyClosed;
            synchronized (this) {
                alreadyClosed = this.closed;
                if (alreadyClosed == false) {
                    pendingRelocations.add(new PendingRelocation(parentClient, request, shard, listener));
                    shard.recoveryStats().sourceRecoveryQueued();
                }
            }
            if (alreadyClosed) {
                listener.onFailure(new NodeClosedException(clusterService.localNode()));
            } else {
                schedulingListeners().onPeerRecoveryQueuedOnSource();
                startRelocationsUpToLimit();
            }
        }

        // visible for testing
        void cancelAllPendingRelocationsOnServiceClosed() {
            cancelPendingRelocations(ignored -> true, new NodeClosedException(clusterService.localNode()));
        }

        private void applyMaxConcurrentOutgoingRelocations(int newMax) {
            final boolean maxIncreased;
            synchronized (this) {
                final int oldMax = effectiveMaxConcurrentOutgoingRelocations;
                effectiveMaxConcurrentOutgoingRelocations = newMax;
                maxIncreased = oldMax < newMax;
            }
            if (maxIncreased) {
                // Move off the calling thread (the cluster applier thread for updates). The generic executor has an
                // unbounded queue and the cluster applier thread stops before the thread pool shuts down so this should
                // never be rejected.
                executor.execute(this::startRelocationsUpToLimit);
            }
        }

        private void startRelocationsUpToLimit() {
            assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);
            final List<PendingRelocation> relocationsToStart = new ArrayList<>();
            final List<PendingRelocation> staleRelocations = new ArrayList<>();
            synchronized (this) {
                while (activeRelocationCount < effectiveMaxConcurrentOutgoingRelocations && pendingRelocations.isEmpty() == false) {
                    final PendingRelocation relocation = pendingRelocations.poll();
                    // Requests are only enqueued once the local cluster state is at least as recent as the target request one.
                    assert clusterService.state().version() >= relocation.request().clusterStateVersion()
                        : "dequeued " + relocation.request() + " before applying its cluster state version";
                    // Updated by IndicesClusterStateService applier, so at least as recent as clusterService.state()
                    final ShardRouting routing = relocation.shard().routingEntry();
                    if (routing.relocating() == false
                        || relocation.request().targetAllocationId().equals(routing.allocationId().getRelocationId()) == false) {
                        staleRelocations.add(relocation);
                        relocation.shard().recoveryStats().sourceQueuedRecoveryDiscarded();
                        continue;
                    }
                    relocationsToStart.add(relocation);
                    relocation.shard().recoveryStats().sourceRecoveryDequeuedAndStarted();
                    activeRelocationCount++;
                }
            }
            for (PendingRelocation staleRelocation : staleRelocations) {
                logger.debug(
                    "[{}]: discarding stale queued primary relocation to [{}] with allocation ID [{}] : [{}]",
                    staleRelocation.request().shardId(),
                    staleRelocation.request().targetNode().descriptionWithoutAttributes(),
                    staleRelocation.request().targetAllocationId(),
                    staleRelocation.shard().routingEntry()
                );
                staleRelocation.listener()
                    .onFailure(
                        new IllegalIndexShardStateException(
                            staleRelocation.request().shardId(),
                            staleRelocation.shard().state(),
                            ": shard is no longer relocating to [" + staleRelocation.request().targetAllocationId() + "]"
                        )
                    );
                schedulingListeners().onQueuedPeerRecoveryDiscardedOnSource();
            }
            for (PendingRelocation relocation : relocationsToStart) {
                schedulingListeners().onPeerRecoveryDequeuedAndStartedOnSource();
                // Mark the shard before dispatching the relocation so that merges are skipped/aborted for its whole duration.
                final Releasable activeRelocationMarker = relocation.shard()
                    .markActivelyRelocatingPrimary(relocation.request().clusterStateVersion());
                final ActionListener<StartRelocationResponse> wrappedListener = ActionListener.releaseAfter(
                    ActionListener.releaseAfter(relocation.listener(), Releasables.releaseOnce(() -> onRelocationComplete(relocation))),
                    activeRelocationMarker
                );
                // The generic executor has an unbounded queue and the threadpool shuts down after this service is
                // stopped (and drains the queue), so the `execute` call cannot throw `EsRejectedExecutionException`.
                executor.execute(() -> runner.run(relocation.parentClient(), relocation.request(), relocation.shard(), wrappedListener));
            }
        }

        private void onRelocationComplete(PendingRelocation relocation) {
            synchronized (this) {
                relocation.shard().recoveryStats().sourceRecoveryCompleted();
                activeRelocationCount--;
            }
            schedulingListeners().onPeerRecoveryCompletedOnSource();
            startRelocationsUpToLimit();
        }

        private void cancelPendingRelocations(Predicate<PendingRelocation> predicate, Exception reason) {
            final Set<PendingRelocation> cancelled;
            synchronized (this) {
                cancelled = new HashSet<>();
                for (PendingRelocation pending : pendingRelocations) {
                    if (predicate.test(pending)) {
                        cancelled.add(pending);
                        pending.shard().recoveryStats().sourceQueuedRecoveryDiscarded();
                    }
                }
                pendingRelocations.removeAll(cancelled);
            }
            for (PendingRelocation cancelledRelocation : cancelled) {
                cancelledRelocation.listener().onFailure(reason);
                schedulingListeners().onQueuedPeerRecoveryDiscardedOnSource();
            }
        }

        private void awaitEmpty() {
            assert closed();
            final CountDownLatch emptyLatch = new CountDownLatch(1);
            final RecoverySchedulingListener listener = new RecoverySchedulingListener() {
                @Override
                public void onPeerRecoveryCompletedOnSource() {
                    if (isEmpty()) {
                        emptyLatch.countDown();
                    }
                }

                @Override
                public void onQueuedPeerRecoveryDiscardedOnSource() {
                    if (isEmpty()) {
                        emptyLatch.countDown();
                    }
                }
            };
            schedulingListeners().addListener(listener);
            try {
                if (isEmpty()) {
                    return;
                }
                emptyLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while waiting for primary relocations to complete", e);
            } finally {
                schedulingListeners().removeListener(listener);
            }
        }

        private synchronized boolean isEmpty() {
            return activeRelocationCount == 0 && pendingRelocations.isEmpty();
        }

        private record PendingRelocation(
            Client parentClient,
            StatelessPrimaryRelocationAction.Request request,
            IndexShard shard,
            ActionListener<StartRelocationResponse> listener
        ) {}
    }
}
