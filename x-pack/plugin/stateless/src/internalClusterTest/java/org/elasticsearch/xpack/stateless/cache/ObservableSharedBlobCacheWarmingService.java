/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.lucene.index.SegmentCommitInfo;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeout.TimeoutContext;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.elasticsearch.test.ESTestCase.assertTrue;
import static org.elasticsearch.test.ESTestCase.safeAwait;
import static org.elasticsearch.test.ESTestCase.waitUntil;

/// Test subclass of [SharedBlobCacheWarmingService] that exposes listener-based hooks for observing warming start and
/// completion. By default this subclass mirrors production's async semantics: [#warmSearchCacheAndTimeIt],
/// [#warmCacheForShardRecoveryOrUnhollowing], and [#warmCacheMerge]
/// do not await warming, and callers that pass [ActionListener#noop()] (e.g. the fire-and-forget branch of
/// `warmCacheForSearchShardRecovery`) are not converted into blocking calls. Tests that need "warming done" as a
/// precondition must explicitly await via [#addWarmingCompletedListener] or [#addMergeWarmingCompletedListener].
///
/// Specific recovery paths can be opted into await-warming semantics via [#setAwaitWarmingForSearchRecovery(boolean)]
/// and [#setAwaitWarmingForIndexingRecovery(boolean)]. Both ensure that any registered `warmingCompletedListeners`
/// fire before recovery resumes, which lets tests install an object-store ban before the engine opens. They differ in how:
///
///   - [#warmCacheForShardRecoveryOrUnhollowing] (indexing) blocks the calling thread until warming completes, because
///     in production the recovery thread immediately reads `segments_N` after kicking off fire-and-forget warming.
///   - [#warmCacheForSearchShardRecovery] (search) does not block the caller. It routes warming through
///     [#warmSearchCacheAndTimeIt] so recovery resumes only after warming (and any
///     `warmingCompletedListeners`) have completed, deferring the resume step rather than blocking the caller.
///
/// It lives in the stateless `internalClusterTest` artifact so that other distributions' integration tests can install it
/// by overriding `StatelessPlugin#createSharedBlobCacheWarmingService`.
public class ObservableSharedBlobCacheWarmingService extends SharedBlobCacheWarmingService {

    private final ThreadPool threadPool;
    private final CopyOnWriteArrayList<ActionListener<Void>> mergeWarmingCompleteListeners = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<ActionListener<CompletedWarmingDetails>> warmingCompletedListeners = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<Type>> beforeWarmingStartsListeners = new CopyOnWriteArrayList<>();

    private final CopyOnWriteArrayList<Set<BccBlob>> bccHeaderReadWarmedBlobs = new CopyOnWriteArrayList<>();

    private volatile boolean awaitWarmingForSearchRecovery = false;
    private volatile boolean awaitWarmingForIndexingRecovery = false;
    volatile CountDownLatch sourceWarmingInfoBarrier;

    private final RecordingSearchRecoveryTimeoutCalculationService recordingTimeoutCalculationService;

    /// Non-null while the completion signal of search recovery warming is withheld from the timeout race.
    private final AtomicReference<SubscribableListener<Void>> searchWarmingCompletionGate = new AtomicReference<>();

    /// When set, captures warming tasks instead of scheduling them.
    private volatile Consumer<ActionListener<Releasable>> scheduleWarmingTaskInterceptor = null;

    /// Fired synchronously after each warming call returns (i.e. after the store ref is released).
    private volatile Runnable warmCacheReturnedCallback = null;

    /// When set, runs on a generic thread once the recovery's wait on warming has ended and before the recovery resumes, so a test can keep
    /// the recovery (and with it the shard and its store) alive for as long as it needs. Only honoured while
    /// [#setAwaitWarmingForSearchRecovery] is on.
    private volatile Runnable beforeSearchRecoveryResumesCallback = null;

    public ObservableSharedBlobCacheWarmingService(
        StatelessSharedBlobCacheService cacheService,
        ThreadPool threadPool,
        TelemetryProvider telemetryProvider,
        ClusterSettings clusterSettings,
        RecordingSearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
    ) {
        super(cacheService, threadPool, telemetryProvider, clusterSettings, searchRecoveryTimeoutCalculationService);
        this.threadPool = threadPool;
        this.recordingTimeoutCalculationService = searchRecoveryTimeoutCalculationService;
    }

    public void setScheduleWarmingTaskInterceptor(Consumer<ActionListener<Releasable>> interceptor) {
        this.scheduleWarmingTaskInterceptor = interceptor;
    }

    public void setWarmCacheReturnedCallback(Runnable callback) {
        this.warmCacheReturnedCallback = callback;
    }

    public void setBeforeSearchRecoveryResumesCallback(Runnable callback) {
        this.beforeSearchRecoveryResumesCallback = callback;
    }

    /// The blobs whose region 0 was prewarmed before reading BCC headers, one entry per prewarm.
    public List<Set<BccBlob>> bccHeaderReadWarmedBlobs() {
        return List.copyOf(bccHeaderReadWarmedBlobs);
    }

    @Override
    public void warmCacheForBCCHeadersRead(
        IndexShard indexShard,
        BlobStoreCacheDirectory directory,
        Set<BccBlob> lastCommitBlobs,
        ActionListener<Void> listener
    ) {
        bccHeaderReadWarmedBlobs.add(lastCommitBlobs);
        super.warmCacheForBCCHeadersRead(indexShard, directory, lastCommitBlobs, listener);
    }

    public void setAwaitWarmingForSearchRecovery(boolean await) {
        this.awaitWarmingForSearchRecovery = await;
    }

    public void setAwaitWarmingForIndexingRecovery(boolean await) {
        this.awaitWarmingForIndexingRecovery = await;
    }

    public List<TimeoutEvaluation> searchRecoveryTimeoutEvaluations() {
        return recordingTimeoutCalculationService.evaluations();
    }

    /// Withholds the completion signal of search recovery warming so that the timeout side of the race in
    /// [#searchRecoveryWarmingListener] wins deterministically, without having to slow warming down. Warming itself still runs
    /// for real; only the notification that it finished is deferred until [#releaseSearchWarmingCompletion()].
    public void holdSearchWarmingCompletion() {
        assertTrue(searchWarmingCompletionGate.compareAndSet(null, new SubscribableListener<>()));
    }

    /// Idempotent, so tests can also release the gate from a `finally` block.
    public void releaseSearchWarmingCompletion() {
        final var gate = searchWarmingCompletionGate.getAndSet(null);
        if (gate != null) {
            gate.onResponse(null);
        }
    }

    @Override
    protected void warmSearchCacheAndTimeIt(
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        Runnable onShardOpenReady,
        SubscribableListener<Map<String, Object>> warmDurationAttributes,
        BooleanSupplier recoveryCancelled,
        ActionListener<Void> fullWarmingListener
    ) {
        final var gate = searchWarmingCompletionGate.get();
        final var effectiveListener = gate != null && endTargetsToWarm != null ? new ActionListener<Void>() {
            @Override
            public void onResponse(Void unused) {
                gate.addListener(fullWarmingListener);
            }

            @Override
            public void onFailure(Exception e) {
                // warming is not expected to fail here; propagate at once so a test fails fast rather than hanging on the gate
                fullWarmingListener.onFailure(e);
            }
        } : fullWarmingListener;
        super.warmSearchCacheAndTimeIt(
            indexShard,
            commit,
            directory,
            warmingRatioProvider,
            endTargetsToWarm,
            onShardOpenReady,
            warmDurationAttributes,
            recoveryCancelled,
            wrapWarmingListener(Type.SEARCH, commit, effectiveListener)
        );
        var callback = warmCacheReturnedCallback;
        if (callback != null) {
            callback.run();
        }
    }

    @Override
    public void warmCacheForSearchShardRecovery(
        Supplier<ClusterState> clusterStateSupplier,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        WarmingRatioProvider warmingRatioProvider,
        @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
        SourceShardWarmingInfo sourceShardWarmingInfo,
        ActionListener<Void> shardOpenReadyListener,
        ActionListener<Void> fullWarmingListener
    ) {
        final var barrier = sourceWarmingInfoBarrier;
        if (barrier != null && sourceShardWarmingInfo.isRequested()) {
            // Forked so waiting never blocks the thread delivering the warming info.
            threadPool.generic().execute(() -> {
                try {
                    final boolean ready = waitUntil(sourceShardWarmingInfo::isDone);
                    barrier.countDown();
                    assertTrue("timed out waiting for source shard warming info for " + indexShard.shardId(), ready);
                    safeAwait(barrier);
                } catch (Throwable t) {
                    shardOpenReadyListener.onResponse(null);
                    fullWarmingListener.onResponse(null);
                    throw t;
                }
                super.warmCacheForSearchShardRecovery(
                    clusterStateSupplier,
                    indexShard,
                    commit,
                    directory,
                    warmingRatioProvider,
                    endTargetsToWarm,
                    sourceShardWarmingInfo,
                    shardOpenReadyListener,
                    fullWarmingListener
                );
            });
            return;
        }
        if (awaitWarmingForSearchRecovery) {
            // Deliberately hold shardOpenReadyListener until all warming (and warmingCompletedListeners) finish so tests
            // can install an object-store ban before recovery resumes; with onShardOpenReady disabled, runBefore
            // serializes both listeners on a single generic thread.
            final var recoveryCancelled = new AtomicBoolean();
            warmSearchCacheAndTimeIt(
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                () -> {},
                SubscribableListener.newSucceeded(Map.of()),
                recoveryCancelled::get,
                searchRecoveryWarmingListener(
                    new SearchRecoveryTimeout(TimeValue.timeValueMinutes(1), TimeoutContext.RESHARD_SPLIT_TARGET),
                    clusterStateSupplier,
                    indexShard,
                    directory,
                    totalBytesToWarm(endTargetsToWarm),
                    recoveryCancelled,
                    ActionListener.runBefore(fullWarmingListener, () -> {
                        final var beforeResumes = beforeSearchRecoveryResumesCallback;
                        if (beforeResumes != null) {
                            beforeResumes.run();
                        }
                        shardOpenReadyListener.onResponse(null);
                    })
                )
            );
        } else {
            super.warmCacheForSearchShardRecovery(
                clusterStateSupplier,
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                sourceShardWarmingInfo,
                shardOpenReadyListener,
                fullWarmingListener
            );
        }
    }

    @Override
    public void warmCacheForShardRecoveryOrUnhollowing(
        Type type,
        IndexShard indexShard,
        StatelessCompoundCommit commit,
        BlobStoreCacheDirectory directory,
        boolean preWarmForIdLookup,
        ActionListener<Void> listener
    ) {
        if (awaitWarmingForIndexingRecovery) {
            final var latch = new CountDownLatch(1);
            super.warmCacheForShardRecoveryOrUnhollowing(
                type,
                indexShard,
                commit,
                directory,
                preWarmForIdLookup,
                wrapWarmingListener(type, commit, ActionListener.runBefore(listener, latch::countDown))
            );
            safeAwait(latch);
        } else {
            super.warmCacheForShardRecoveryOrUnhollowing(
                type,
                indexShard,
                commit,
                directory,
                preWarmForIdLookup,
                wrapWarmingListener(type, commit, listener)
            );
        }
        var callback = warmCacheReturnedCallback;
        if (callback != null) {
            callback.run();
        }
    }

    /// These aren't [ActionListener]s because they never fail, and are called repeatedly
    public void addBeforeWarmingStartsListener(Consumer<Type> actionListener) {
        beforeWarmingStartsListeners.add(actionListener);
    }

    public void addMergeWarmingCompletedListener(ActionListener<Void> listener) {
        mergeWarmingCompleteListeners.add(listener);
    }

    public void addWarmingCompletedListener(ActionListener<CompletedWarmingDetails> listener) {
        warmingCompletedListeners.add(listener);
    }

    @Override
    protected void warmCacheMerge(
        String mergeId,
        ShardId shardId,
        Store store,
        List<SegmentCommitInfo> segmentsToMerge,
        Function<String, BlobLocation> blobLocationResolver,
        BooleanSupplier mergeCancelled,
        ActionListener<Void> listener
    ) {
        var wrappedListener = new SubscribableListener<Void>();
        for (ActionListener<Void> voidActionListener : mergeWarmingCompleteListeners) {
            wrappedListener.addListener(voidActionListener);
        }
        wrappedListener.addListener(listener); // completed last
        super.warmCacheMerge(mergeId, shardId, store, segmentsToMerge, blobLocationResolver, mergeCancelled, wrappedListener);
    }

    @Override
    protected void scheduleWarmingTask(AbstractWarmingTask task) {
        var interceptor = scheduleWarmingTaskInterceptor;
        if (interceptor != null) {
            interceptor.accept(task);
        } else {
            super.scheduleWarmingTask(task);
        }
    }

    private ActionListener<Void> wrapWarmingListener(Type type, StatelessCompoundCommit commit, ActionListener<Void> listener) {
        var wrappedListener = new SubscribableListener<Void>();
        CompletedWarmingDetails results = new CompletedWarmingDetails(type, commit);
        for (ActionListener<CompletedWarmingDetails> voidActionListener : warmingCompletedListeners) {
            wrappedListener.addListener(voidActionListener.map(nothing -> results));
        }
        wrappedListener.addListener(listener); // completed last
        for (Consumer<Type> beforeWarmingStartsListener : beforeWarmingStartsListeners) {
            beforeWarmingStartsListener.accept(type);
        }
        return wrappedListener;
    }
}
