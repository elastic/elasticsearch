/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.InstrumentedThrottledTaskRunner;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.Level;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.SequentialRangeMissingHandler;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.engine.NewCommitNotification;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.elasticsearch.blobcache.shared.SharedBytes.MAX_BYTES_PER_WRITE;
import static org.elasticsearch.xpack.stateless.StatelessThreadPools.PREWARM_THREAD_POOL;

/**
 * Prefetches segment files from {@link BatchedCompoundCommit}
 * to improve search performance.
 * <p>
 * Optimizes search latency by proactively fetching commit data into the shared blob cache
 * before it's needed. Tracks prefetched data to avoid redundant blob store calls, but in
 * most cases it is expected that the data would fit in the cache (dependent on the configured
 * search power).
 * </p>
 *
 * <p>
 * Triggered by new commit notifications to determine what data ranges need fetching based on
 * current pre-fetch state  {@link BCCPreFetchedOffset}.
 * </p>
 */
public class SearchCommitPrefetcher {
    private static final ThreadLocal<ByteBuffer> writeBuffer = ThreadLocal.withInitial(
        () -> ByteBuffer.allocateDirect(MAX_BYTES_PER_WRITE)
    );

    public static final Setting<Boolean> BACKGROUND_PREFETCH_ENABLED_SETTING = Setting.boolSetting(
        "stateless.search.prefetch_commits.background_prefetch",
        false,
        Setting.Property.NodeScope
    );
    public static final Setting<Boolean> PREFETCH_NON_UPLOADED_COMMITS_SETTING = Setting.boolSetting(
        "stateless.search.prefetch_commits.prefetch_non_uploaded_commits",
        false,
        Setting.Property.NodeScope
    );

    public static final Setting<ByteSizeValue> PREFETCH_REQUEST_SIZE_LIMIT_INDEX_NODE_SETTING = Setting.byteSizeSetting(
        "stateless.search.prefetch_commits.request_size_limit_index_node",
        SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING,
        Setting.Property.NodeScope
    );
    public static final Setting<Boolean> FORCE_PREFETCH_SETTING = Setting.boolSetting(
        "stateless.search.prefetch_commits.force",
        true,
        Setting.Property.NodeScope
    );
    // TODO: add a setting to enable pre-fetching only for write indices?

    private static final Logger logger = LogManager.getLogger(SearchCommitPrefetcher.class);

    private final ShardId shardId;
    private final StatelessSharedBlobCacheService cacheService;
    private final CacheBlobReaderSupplier cacheBlobReaderSupplier;
    private final FileTimestampResolver fileTimestampResolver;
    private final RegionTimestampResolver regionTimestampResolver;
    private final Executor executor;
    private final MergeBlobRegionPrefetchRunner mergeBlobRegionPrefetchRunner;
    private final ThreadPool threadPool;
    private final boolean prefetchInBackground;
    private final boolean prefetchNonUploadedCommits;
    private final long maxBytesToFetchFromIndexingNode;
    private final boolean forcePrefetch;
    // TODO(merge-blobs) rename to totalPrefetchedCommitBytes, to distinguish from totalPrefetchedMergeBlobBytes
    private final AtomicLong totalPrefetchedBytes = new AtomicLong();
    private final AtomicLong totalPrefetchedMergeBlobBytes = new AtomicLong();

    private final AtomicReference<BCCPreFetchedOffset> maxPrefetchedOffset = new AtomicReference<>(BCCPreFetchedOffset.ZERO);
    private final SearchCommitPrefetcherDynamicSettings prefetcherDynamicSettings;
    private final SearchCommitPrefetcherMetrics metrics;

    /// Outcome of handling a new commit notification, reflecting whether (and how) the commit's segments were prefetched.
    public enum PrefetchResult {
        /// Prefetching is disabled, so the commit's segments are not warmed proactively.
        DISABLED("disabled"),
        /// The shard is search-idle (no searcher acquired recently), so prefetching was skipped.
        IDLING("idling"),
        /// The notification does not report any uploaded BCC and prefetching of non-uploaded commits is disabled, so there is nothing to
        /// prefetch.
        SKIPPED("skipped"),
        /// Prefetching ran in the foreground: the refresh is held back until the segments are warmed.
        FOREGROUND("foreground"),
        /// Prefetching was dispatched in the background: the refresh proceeds concurrently with the warming.
        BACKGROUND("background");

        private final String value;

        PrefetchResult(String value) {
            this.value = value;
        }

        public String value() {
            return value;
        }
    }

    public SearchCommitPrefetcher(
        ShardId shardId,
        StatelessSharedBlobCacheService cacheService,
        CacheBlobReaderSupplier cacheBlobReaderSupplier,
        FileTimestampResolver fileTimestampResolver,
        RegionTimestampResolver regionTimestampResolver,
        ThreadPool threadPool,
        Executor executor,
        MergeBlobRegionPrefetchRunner mergeBlobRegionPrefetchRunner,
        ClusterSettings clusterSettings,
        SearchCommitPrefetcherDynamicSettings prefetcherDynamicSettings,
        SearchCommitPrefetcherMetrics metrics
    ) {
        this.shardId = shardId;
        this.metrics = metrics;
        this.cacheService = cacheService;
        this.cacheBlobReaderSupplier = cacheBlobReaderSupplier;
        this.fileTimestampResolver = fileTimestampResolver;
        this.regionTimestampResolver = regionTimestampResolver;
        this.executor = executor;
        this.mergeBlobRegionPrefetchRunner = mergeBlobRegionPrefetchRunner;
        this.threadPool = threadPool;
        // we're using a component that manages the dynamic settings needed for the prefetch component because
        // we need it to initialize itself earlier in the node lifecycle
        // see https://github.com/elastic/elasticsearch/issues/133701
        this.prefetcherDynamicSettings = prefetcherDynamicSettings;
        this.prefetchInBackground = clusterSettings.get(BACKGROUND_PREFETCH_ENABLED_SETTING);
        this.prefetchNonUploadedCommits = clusterSettings.get(PREFETCH_NON_UPLOADED_COMMITS_SETTING);
        this.maxBytesToFetchFromIndexingNode = clusterSettings.get(PREFETCH_REQUEST_SIZE_LIMIT_INDEX_NODE_SETTING).getBytes();
        this.forcePrefetch = clusterSettings.get(FORCE_PREFETCH_SETTING);
    }

    public void maybePrefetchLatestCommit(
        NewCommitNotification notification,
        long timeSinceLastSearcherWasAcquiredInMillis,
        ActionListener<PrefetchResult> listener
    ) {
        final ActionListener<PrefetchResult> resultListener = listener.delegateFailureAndWrap((l, result) -> {
            recordPrefetchResult(result, notification.isBatchedCompoundCommitUploaded());
            l.onResponse(result);
        });
        boolean enabled = prefetcherDynamicSettings.prefetchingEnabled();
        if (enabled == false
            // We only want to prefetch commits for shards actively serving searches so skip
            // if no searchers have been acquired for a while.
            || timeSinceLastSearcherWasAcquiredInMillis > prefetcherDynamicSettings.searchIdleTimeInMillis()) {
            logger.debug(
                "{} Skipping prefetch commit notification enabled=[{}], "
                    + "timeSinceLastSearcherWasAcquiredInMillis=[{}], "
                    + "prefetchNonUploadedCommits=[{}], "
                    + "notification=[{}]",
                shardId,
                enabled,
                timeSinceLastSearcherWasAcquiredInMillis,
                prefetchNonUploadedCommits,
                notification
            );
            StatelessCompoundCommit statelessCompoundCommit = notification.compoundCommit();
            // if we skip prefetching we want to mark the term/generation we skipped so when prefetching resumes (say because there are
            // searches in the system and the indices are not idle anymore) we can prefetch the latest commit only (without downloading what
            // could be very large historical commits).
            BlobLocation maxOffsetInCurrentTerm = statelessCompoundCommit.getMaxInternalFilesOffsetInCurrentGeneration();
            if (maxOffsetInCurrentTerm.blob() instanceof BccBlob maxOffsetBccBlob) {
                maxPrefetchedOffset.accumulateAndGet(
                    // update the max prefetched marker at the end of the current generation
                    new BCCPreFetchedOffset(
                        maxOffsetBccBlob.termAndGeneration(),
                        maxOffsetInCurrentTerm.offset() + maxOffsetInCurrentTerm.fileLength()
                    ),
                    (original, candidate) -> original.compareTo(candidate) < 0 ? candidate : original
                );
            }
            resultListener.onResponse(enabled ? PrefetchResult.IDLING : PrefetchResult.DISABLED);
            return;
        }

        if (maxPrefetchedOffset.get().equals(BCCPreFetchedOffset.ZERO)) {
            // if this is the first commit notification we receive, we want to avoid downloading all historical data, and instead just
            // prefetch the data added in the current term.
            BlobLocation minOffsetInCurrentTerm = notification.compoundCommit().getMinInternalFilesOffsetInCurrentGeneration();
            if (minOffsetInCurrentTerm.blob() instanceof BccBlob minOffsetBccBlob) {
                maxPrefetchedOffset.accumulateAndGet(
                    // set the max prefetched marker at the beginning of the current generation, so we download the current generation only,
                    // and completely
                    new BCCPreFetchedOffset(minOffsetBccBlob.termAndGeneration(), minOffsetInCurrentTerm.offset()),
                    (original, candidate) -> original.compareTo(candidate) < 0 ? candidate : original
                );
            }
        }

        // New commits might be served from the indexing nodes, in such cases it might be undesirable to fetch the
        // entire commit from the indexing node as it adds extra load to the indexing nodes.
        if (prefetchNonUploadedCommits == false && notification.latestUploadedBatchedCompoundCommitTermAndGen() == null) {
            logPrefetchCompleted(shardId, notification, 0L, 0L, totalPrefetchedBytes.get());
            resultListener.onResponse(PrefetchResult.SKIPPED);
            return;
        }

        // This gets executed in a transport thread and if the cache needs to evict regions it acquires a lock,
        // just to be on the safe side, we dispatch it into a different thread pool.
        threadPool.generic().execute(ActionRunnable.wrap(resultListener, l -> {
            // If we prefetch in the background the new commit notification would go through and the refresh
            // will be executed concurrently with the prefetching. Otherwise, the refresh won't be executed
            // until the prefetching finishes.
            if (prefetchInBackground) {
                prefetchLatestCommit(notification, PrefetchResult.BACKGROUND, ActionListener.noop());
                l.onResponse(PrefetchResult.BACKGROUND);
            } else {
                prefetchLatestCommit(notification, PrefetchResult.FOREGROUND, l.map(unused -> PrefetchResult.FOREGROUND));
            }
        }));
    }

    private void prefetchLatestCommit(NewCommitNotification notification, PrefetchResult prefetchType, ActionListener<Void> listener) {
        var prefetchedBytes = new AtomicLong(0);
        final var currentMaxPrefetchedOffset = maxPrefetchedOffset.get();
        final long prefetchingStarted = threadPool.relativeTimeInMillis();

        ActionListener<Void> prefetchListener = ActionListener.runBefore(listener, () -> {
            totalPrefetchedBytes.addAndGet(prefetchedBytes.get());
            recordPrefetchDuration(prefetchType, notification.isBatchedCompoundCommitUploaded(), prefetchingStarted);
            logPrefetchCompleted(
                shardId,
                notification,
                threadPool.relativeTimeInMillis() - prefetchingStarted,
                prefetchedBytes.get(),
                totalPrefetchedBytes.get()
            );
        });

        try (RefCountingListener refCountingListener = new RefCountingListener(prefetchListener)) {
            var compoundCommit = notification.compoundCommit();

            // New commit notifications can arrive out of order.
            // When prefetchNonUploadedCommits is false, we still want to trigger
            // prefetching for the latest uploaded BCC as soon as we receive any notification.
            // This ensures timely updates, even if notifications are out of order.
            // The underlying cache handles deduplication, so redundant prefetch requests are safe.
            var maxBCCGenerationToPrefetch = prefetchNonUploadedCommits
                ? notification.batchedCompoundCommitGeneration()
                : notification.latestUploadedBatchedCompoundCommitTermAndGen().generation();

            Map<BccBlob, ByteRange> bccRangesToPrefetch = getPendingRangesToPrefetch(
                currentMaxPrefetchedOffset,
                maxBCCGenerationToPrefetch,
                compoundCommit.commitFiles().values()
            );

            logger.debug("[{}] Missing ranges [{}] for new commit [{}]", shardId, bccRangesToPrefetch, notification);

            Map<Blob, Long> timestampPerBlob = computeTimestampPerBlob(
                compoundCommit,
                bccRangesToPrefetch::containsKey,
                fileTimestampResolver,
                regionTimestampResolver
            );
            assert timestampPerBlob.keySet().containsAll(bccRangesToPrefetch.keySet());

            for (Map.Entry<BccBlob, ByteRange> bccRangeToPrefetch : bccRangesToPrefetch.entrySet()) {
                var blobFile = bccRangeToPrefetch.getKey();
                var rangeToPrefetch = bccRangeToPrefetch.getValue();

                // Skip pre-fetching from indexing nodes when requests exceed one region size.
                //
                // The TransportGetVirtualBatchedCompoundCommitChunkAction on indexing nodes serves
                // byte range requests without data size limits. This works fine for indexing nodes
                // because they use a fixed 4-thread pool (GET_VIRTUAL_BATCHED_COMPOUND_COMMIT_CHUNK_THREAD_POOL),
                // capping memory usage at 4 * region_size.
                //
                // However, search nodes handle responses from TransportGetVirtualBatchedCompoundCommitChunkAction
                // via a scaling executor FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL.
                // When many concurrent pre-fetches occur while disk writes are slow, responses accumulate in memory and
                // can cause OOM errors on search nodes. This is not a problem for the regular read
                // path in the cache since in that case we fetch up to 128k bytes.
                long totalDataToPrefetchInBytes = rangeToPrefetch.length();
                if (blobFile.generation() == notification.batchedCompoundCommitGeneration()
                    && notification.isBatchedCompoundCommitUploaded() == false
                    && totalDataToPrefetchInBytes > maxBytesToFetchFromIndexingNode) {
                    logger.trace(
                        "Skipping prefetch commit [{}] missing ranges [{}] with size [{}] which is over the limit [{}]",
                        compoundCommit,
                        rangeToPrefetch,
                        totalDataToPrefetchInBytes,
                        maxBytesToFetchFromIndexingNode
                    );
                    continue;
                }

                var cacheKey = new FileCacheKey(shardId, blobFile);

                // Determine whether this file's BCC generation is already uploaded based on the notification,
                // rather than the tracker — updateLatestUploadedBcc is intentionally deferred until after
                // prefetch completes so that searches don't see isUploaded=true before the cache is populated.
                // Using the blob store for uploaded files avoids unnecessary load on the indexing node, which
                // has limited bandwidth compared to the object store.
                // TODO: the cache still only allows one filler for a region and if warming started filling a
                // region, a searcher can still incur a partial blob store cache miss wait.
                var latestUploadedTermAndGen = notification.latestUploadedBatchedCompoundCommitTermAndGen();
                var fileIsUploaded = latestUploadedTermAndGen != null
                    && blobFile.termAndGeneration().compareTo(latestUploadedTermAndGen) <= 0;
                var cacheBlobReader = cacheBlobReaderSupplier.getCacheBlobReaderForPreFetching(blobFile, fileIsUploaded);

                final long timestampMillis = timestampPerBlob.get(blobFile);

                // Calculate regions from the full range first, then compute the adjusted range per-region.
                // This avoids Integer.MAX_VALUE truncation for > 2GB blobs.
                var startRegion = cacheService.getRegion(rangeToPrefetch.start());
                var endRegion = cacheService.getEndingRegion(rangeToPrefetch.end());
                for (int region = startRegion; region <= endRegion; region++) {
                    long regionRangeStart = Math.max(cacheService.getRegionStart(region), rangeToPrefetch.start());
                    long regionRangeEnd = Math.min(cacheService.getRegionEnd(region), rangeToPrefetch.end());
                    assert regionRangeEnd > regionRangeStart;
                    // If fetching a range from the indexing node, adjust it for padding and alignment.
                    // If fetching from the blob store, we try to fetch the entire region.
                    var adjustedRangeToPrefetch = cacheBlobReader.getRange(
                        regionRangeStart,
                        Math.toIntExact(regionRangeEnd - regionRangeStart),
                        rangeToPrefetch.end() - regionRangeStart
                    );
                    long maxPrefetchedOffsetInRegion = Math.min(cacheService.getRegionEnd(region), adjustedRangeToPrefetch.end());
                    // TODO: Implement force version that decays entries from level 1 if there's no room in the cache

                    // We cannot simply fetch the region directly because pre-fetching from index nodes introduces specific edge cases:
                    // 1. If the missing gaps are within or equal to the current VBCC size:
                    // - The get VBCC chunk action would return data up to the current VBCC length.
                    // - The tracker would incorrectly assume the region is fully populated.
                    // - If new commits are appended to the VBCC afterward, this assumption becomes invalid.
                    // 2. If the missing gaps extend beyond the current VBCC size:
                    // - The get VBCC chunk action would fail, as the request exceeds the current VBCC boundary.
                    cacheService.fetchRange(
                        cacheKey,
                        region,
                        adjustedRangeToPrefetch,
                        // This could grow over time (i.e. if we prefetch commits from a non-uploaded BCC),
                        // but the cache would size the region to the default region size anyway.
                        totalDataToPrefetchInBytes,
                        new SequentialRangeMissingHandler(
                            this,
                            cacheKey.fileName(),
                            adjustedRangeToPrefetch,
                            cacheBlobReader,
                            () -> writeBuffer.get().clear(),
                            prefetchedBytes::addAndGet,
                            // I/O for pre-warming uses DIRECT_EXECUTOR, meaning the pre-warm thread pool
                            // itself is responsible for fetching data from the blob store.
                            StatelessThreadPools.PREWARM_THREAD_POOL,
                            // If the data is pre-fetched from the indexing node (for non-uploaded BCCs),
                            // these reads would be executed in the fill VBCC thread poll.
                            StatelessThreadPools.FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL
                        ),
                        executor,
                        forcePrefetch,
                        timestampMillis,
                        false,
                        refCountingListener.acquire().map(populated -> {
                            if (populated) {
                                var offsetAfterPopulation = maxPrefetchedOffset.accumulateAndGet(
                                    new BCCPreFetchedOffset(blobFile.termAndGeneration(), maxPrefetchedOffsetInRegion),
                                    (original, candidate) -> original.compareTo(candidate) < 0 ? candidate : original
                                );
                                assert assertMaxPrefetchedOffsetMovesForward(currentMaxPrefetchedOffset, offsetAfterPopulation)
                                    : "maxPrefetchedOffset should move forward after a successful prefetching but it didn't: "
                                        + currentMaxPrefetchedOffset
                                        + " vs "
                                        + offsetAfterPopulation;
                            }
                            return null;
                        })
                    );
                }
            }
        }
    }

    /// Prefetches an uploaded [MergeBlob] from the object store into the cache, so that searches do not hit a cold merged segment
    /// once the shard refreshes onto the commit that contains it.
    public void prefetchMergeBlob(
        MergeBlob mergeBlob,
        long mergeBlobLengthBytes,
        @Nullable TimestampFieldValueRange timestampFieldValueRange,
        ActionListener<Void> listener
    ) {
        assert mergeBlobLengthBytes > 0L : mergeBlobLengthBytes;
        // TODO(merge-blobs) Remaining work (elasticsearch-team#5709):
        // - skip when prefetching is disabled or the shard is search-idle (elasticsearch-team#5711)
        // - add metrics for merge blob prefetching (count, duration, bytes) (note: make sure `CachePopulationReason` is correct)
        // - cancel if shard moves, and/or any scenario where we should abandon warming (make sure logging on cancel is handled)
        // - rename and refactor this class, it no longer prefetches commits only (maybe split out merge blob prefetching)

        final long prefetchingStarted = threadPool.relativeTimeInMillis();
        // fork, because we might be here on a transport thread, more as a precaution to not leave any footguns lying around.
        threadPool.generic().execute(ActionRunnable.wrap(ActionListener.assertOnce(listener), l -> {
            assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);
            final long timestampMillis = regionTimestampResolver.resolveRegionTimestampMillis(
                BlobFileRanges.midpointMillisOrUnknownForCache(timestampFieldValueRange)
            );
            logger.debug(
                "{} prefetching merge blob [{}] of length [{}], timestamp range [{}], region timestamp [{}]",
                shardId,
                mergeBlob,
                mergeBlobLengthBytes,
                timestampFieldValueRange,
                timestampMillis
            );
            final var cacheKey = new FileCacheKey(shardId, mergeBlob);
            // merge blobs are always uploaded in object store
            final var cacheBlobReader = cacheBlobReaderSupplier.getCacheBlobReaderForPreFetching(mergeBlob, true);
            final var prefetchedBytes = new AtomicLong();
            final var completionListener = mergeBlobPrefetchCompletionListener(
                mergeBlob,
                mergeBlobLengthBytes,
                prefetchingStarted,
                prefetchedBytes,
                l
            );
            try (var listeners = new RefCountingListener(completionListener)) {
                // todo(merge-blobs): good duplicate code candidate to put into cacheService?
                final var rangeToPrefetch = ByteRange.of(0L, mergeBlobLengthBytes);
                final var startRegion = cacheService.getRegion(rangeToPrefetch.start());
                final var endRegion = cacheService.getEndingRegion(rangeToPrefetch.end());
                for (int region = startRegion; region <= endRegion; region++) {
                    final var regionRange = ByteRange.of(
                        Math.max(cacheService.getRegionStart(region), rangeToPrefetch.start()),
                        Math.min(cacheService.getRegionEnd(region), rangeToPrefetch.end())
                    );
                    mergeBlobRegionPrefetchRunner.enqueue(regionListener -> {
                        assert ThreadPool.assertCurrentThreadPool(StatelessThreadPools.PREWARM_THREAD_POOL);
                        cacheService.fetchRange(
                            cacheKey,
                            regionRange,
                            cacheBlobReader,
                            this,
                            writeBuffer::get,
                            prefetchedBytes::addAndGet,
                            EsExecutors.DIRECT_EXECUTOR_SERVICE, // already on prewarm thread, fine to continue here
                            StatelessSharedBlobCacheService.RegionFetchScheduler.IMMEDIATE,
                            prefetcherDynamicSettings.forcePrefetchMergeBlobs(),
                            timestampMillis,
                            true,
                            regionListener
                        );
                    }, listeners.acquire());
                }
            }
        }));
    }

    private ActionListener<Void> mergeBlobPrefetchCompletionListener(
        MergeBlob mergeBlob,
        long mergeBlobLengthBytes,
        long prefetchingStarted,
        AtomicLong prefetchedBytes,
        ActionListener<Void> listener
    ) {
        return new ActionListener<>() {
            @Override
            public void onResponse(Void ignored) {
                onCompletion(null);
                listener.onResponse(null);
            }

            @Override
            public void onFailure(Exception e) {
                onCompletion(e);
                listener.onFailure(e);
            }

            private void onCompletion(@Nullable Exception e) {
                // must not throw, so that the listener is always completed
                try {
                    totalPrefetchedMergeBlobBytes.addAndGet(prefetchedBytes.get());
                    // todo(merge-blobs): ignore AlreadyClosedException
                    logger.log(
                        e == null ? Level.DEBUG : Level.INFO,
                        () -> Strings.format(
                            "%s %s merge blob [%s] of length [%d], took [%d ms] and fetched [%s]",
                            shardId,
                            e == null ? "prefetched" : "failed to prefetch",
                            mergeBlob,
                            mergeBlobLengthBytes,
                            threadPool.relativeTimeInMillis() - prefetchingStarted,
                            ByteSizeValue.ofBytes(prefetchedBytes.get())
                        ),
                        e
                    );
                } catch (Exception unexpected) {
                    assert false : unexpected;
                    logger.warn("unexpected exception thrown, ignoring", unexpected);
                }
            }
        };
    }

    private void recordPrefetchResult(PrefetchResult result, boolean uploaded) {
        if (prefetcherDynamicSettings.prefetchMetricsEnabled()) {
            metrics.recordPrefetchResult(result, uploaded);
        }
    }

    private void recordPrefetchDuration(PrefetchResult prefetchType, boolean uploaded, long prefetchingStartedInMillis) {
        if (prefetcherDynamicSettings.prefetchMetricsEnabled()) {
            metrics.recordPrefetchDuration(prefetchType, uploaded, threadPool.relativeTimeInMillis() - prefetchingStartedInMillis);
        }
    }

    private static void logPrefetchCompleted(
        ShardId shardId,
        NewCommitNotification notification,
        long tookMillis,
        long prefetchedBytes,
        long totalPrefetchedBytes
    ) {
        logger.debug(
            () -> Strings.format(
                "%s Prefetching for new commit missing blobs [%s] took [%d] and fetched [%s bytes] %d",
                shardId,
                notification,
                tookMillis,
                ByteSizeValue.ofBytes(prefetchedBytes).getStringRep(),
                totalPrefetchedBytes
            )
        );
    }

    private boolean assertMaxPrefetchedOffsetMovesForward(
        BCCPreFetchedOffset offsetBeforeCachePopulation,
        BCCPreFetchedOffset offsetAfterCachePopulation
    ) {
        if (cacheService.getRegionSize() == cacheService.getRangeSize()) {
            return offsetAfterCachePopulation.compareTo(offsetBeforeCachePopulation) > 0;
        }

        // In most cases region_size == range_size but sometimes in tests the
        // range_size > region_size, meaning that we might end up prefetching
        // the same region more than once (i.e. if the region was evicted after
        // being prefetched).
        assert cacheService.getRangeSize() > cacheService.getRegionSize();
        return offsetAfterCachePopulation.compareTo(offsetBeforeCachePopulation) >= 0;
    }

    // visible for testing
    public long getTotalPrefetchedBytes() {
        return totalPrefetchedBytes.get();
    }

    // visible for testing
    public long getTotalPrefetchedMergeBlobBytes() {
        return totalPrefetchedMergeBlobBytes.get();
    }

    // visible for testing
    public BCCPreFetchedOffset getMaxPrefetchedOffset() {
        return maxPrefetchedOffset.get();
    }

    static Map<BccBlob, ByteRange> getPendingRangesToPrefetch(
        BCCPreFetchedOffset currentMaxPrefetchedOffset,
        long maxBCCTermAndGenToPrefetch,
        Collection<BlobLocation> commitFiles
    ) {
        Map<BccBlob, ByteRange> bccRangesToPrefetch = new HashMap<>();
        for (var blobLocation : commitFiles) {
            if (blobLocation.blob() instanceof BccBlob bccBlob) {
                long blobLocationOffset = blobLocation.offset();
                var bccTermAndGen = bccBlob.termAndGeneration();
                if (currentMaxPrefetchedOffset.precedesOrAt(bccTermAndGen, blobLocationOffset)
                    && bccTermAndGen.generation() <= maxBCCTermAndGenToPrefetch) {
                    bccRangesToPrefetch.compute(bccBlob, (unused, range) -> {
                        long blobLocationEnd = blobLocationOffset + blobLocation.fileLength();
                        if (range == null) {
                            boolean isNewBCC = bccTermAndGen.compareTo(currentMaxPrefetchedOffset.bccTermAndGen()) > 0;
                            var rangeStart = isNewBCC ? 0 : Math.min(currentMaxPrefetchedOffset.offset(), blobLocationOffset);
                            return ByteRange.of(rangeStart, blobLocationEnd);
                        }
                        var extendedRange = ByteRange.of(
                            Math.min(range.start(), blobLocationOffset),
                            Math.max(blobLocationEnd, range.end())
                        );
                        assert range.isSubRangeOf(extendedRange);
                        return extendedRange;
                    });
                }
            }
        }
        return bccRangesToPrefetch;
    }

    /**
     * Computes a single representative data timestamp per blob for the files referenced by the given compound commit. Files
     * internal to the notification's compound commit use that commit's own timestamp; files referenced from other blobs use the timestamp
     * known to the search directory metadata. When a blob holds files from multiple commits, the most recent known timestamp is used as an
     * approximation.
     */
    static Map<Blob, Long> computeTimestampPerBlob(
        StatelessCompoundCommit compoundCommit,
        Predicate<Blob> shouldPrefetchBlob,
        FileTimestampResolver fileTimestampResolver,
        RegionTimestampResolver regionTimestampResolver
    ) {
        final long notificationCommitTimestamp = BlobFileRanges.midpointMillisOrUnknownForCache(
            compoundCommit.getTimestampFieldValueRange()
        );
        final Set<String> internalFiles = compoundCommit.internalFiles();
        final Map<Blob, Long> timestampPerBlob = new HashMap<>();
        for (Map.Entry<String, BlobLocation> commitFile : compoundCommit.commitFiles().entrySet()) {
            Blob blob = commitFile.getValue().blob();
            if (shouldPrefetchBlob.test(blob) == false) {
                continue;
            }
            // This call to fileTimestampResolver has a benign race with searchDirectory. It is possible that the directory is updated
            // midway through iteration.
            String fileName = commitFile.getKey();
            long fileTimestamp = internalFiles.contains(fileName)
                ? notificationCommitTimestamp
                : fileTimestampResolver.getTimestampMillis(fileName);
            timestampPerBlob.merge(blob, fileTimestamp, BlobFileRanges::mostRecentKnownTimestamp);
        }
        // When a blob has no known timestamp of its own, prefer this (triggering) commit's timestamp, then resolve the raw value to a
        // stampable region timestamp.
        timestampPerBlob.replaceAll(
            (blobFile, rawMillis) -> regionTimestampResolver.resolveRegionTimestampMillis(
                BlobFileRanges.firstKnownTimestamp(rawMillis, notificationCommitTimestamp)
            )
        );
        return timestampPerBlob;
    }

    /**
     * Tracks the maximum offset that has been pre-fetched within a Batched Compound Commit (BCC).
     * <p>
     * We need to track this to avoid re-fetching segment files that have already been prefetched.
     * </p>
     * <p>
     * When a new commit is added to a BCC with a higher generation, it may reference files
     * that haven't been prefetched yet. This record helps determine what additional data
     * needs to be fetched.
     * </p>
     *
     * @param bccTermAndGen the primary term and generation of the BCC
     * @param offset the byte offset indicating how far into the blob has been pre-fetched
     */
    public record BCCPreFetchedOffset(PrimaryTermAndGeneration bccTermAndGen, long offset) implements Comparable<BCCPreFetchedOffset> {

        public static final BCCPreFetchedOffset ZERO = new BCCPreFetchedOffset(PrimaryTermAndGeneration.ZERO, Long.MIN_VALUE);

        @Override
        public int compareTo(BCCPreFetchedOffset o) {
            var termGenCmp = bccTermAndGen.compareTo(o.bccTermAndGen);
            if (termGenCmp == 0) {
                return Long.compare(offset, o.offset);
            }
            return termGenCmp;
        }

        /**
         * Checks if this pre-fetched offset precedes the given BCC term/generation and offset.
         * This is useful to determine if a Lucene file stored in a determined BCC has been
         * prefetched already.
         *
         * @param bccTermAndGen the BCC term and generation to compare against
         * @param offset the offset to compare against
         * @return true if this offset precedes the given position, indicating more data needs to be fetched
         */
        boolean precedesOrAt(PrimaryTermAndGeneration bccTermAndGen, long offset) {
            var termAndGenCmp = this.bccTermAndGen.compareTo(bccTermAndGen);
            if (termAndGenCmp == 0) {
                return this.offset <= offset;
            }

            // If a new blob is detected (e.g., after recovery), its files should also be pre-fetched.
            return termAndGenCmp < 0;
        }
    }

    public interface CacheBlobReaderSupplier {
        /**
         * @param blob      the blob containing the file to prefetch
         * @param isUploaded {@code true} when the notification already confirms this file's BCC generation is uploaded; the caller should
         *                   pass this from the notification rather than relying on the upload tracker, which may not yet be updated
         */
        CacheBlobReader getCacheBlobReaderForPreFetching(Blob blob, boolean isUploaded);
    }

    /**
     * Resolves a representative data timestamp (epoch millis) for a Lucene file, keyed by file name, or
     * a negative sentinel value when unknown (temporarily or inexistent).
     */
    @FunctionalInterface
    public interface FileTimestampResolver {
        long getTimestampMillis(String fileName);
    }

    /**
     * Resolves a raw cache-region timestamp (epoch millis or negative sentinel) into a stampable region timestamp.
     */
    @FunctionalInterface
    public interface RegionTimestampResolver {
        long resolveRegionTimestampMillis(long rawMillis);
    }

    public static class PrefetchExecutor implements Executor {
        private final Logger logger = LogManager.getLogger(PrefetchExecutor.class);

        private final int maxRunningTasks;
        private final InstrumentedThrottledTaskRunner<ActionListener<Releasable>> throttledFetchExecutor;

        public PrefetchExecutor(ThreadPool threadPool, MeterRegistry meterRegistry) {
            // Leave room for the recovery and online pre-warming to make progress
            this.maxRunningTasks = threadPool.info(PREWARM_THREAD_POOL).getMax() / 2 + 1;
            this.throttledFetchExecutor = new InstrumentedThrottledTaskRunner<>(
                "search_prefetch",
                maxRunningTasks,
                threadPool.executor(StatelessThreadPools.PREWARM_THREAD_POOL),
                meterRegistry,
                threadPool::relativeTimeInNanos
            );
        }

        public int maxRunningTasks() {
            return maxRunningTasks;
        }

        @Override
        public void execute(Runnable command) {
            throttledFetchExecutor.enqueueTask(new ActionListener<>() {
                @Override
                public void onResponse(Releasable releasable) {
                    try (releasable) {
                        command.run();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    if (command instanceof AbstractRunnable ar) {
                        assert e instanceof EsRejectedExecutionException : e;
                        try {
                            ar.onRejection(e);
                        } catch (Exception unexpected) {
                            assert false : unexpected;
                            logger.warn("unexpected exception thrown, ignoring", unexpected);
                        } finally {
                            ar.onAfter();
                        }
                    } else {
                        logger.warn("Failed to execute search prefetch task", e);
                    }
                }

                @Override
                public String toString() {
                    return command.toString();
                }
            });
        }
    }
}
