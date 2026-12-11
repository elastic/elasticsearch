/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.CacheManifest;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.LazyRangeMissingHandler;
import org.elasticsearch.xpack.stateless.cache.reader.SequentialRangeMissingHandler;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.blobcache.shared.SharedBytes.MAX_BYTES_PER_WRITE;

/**
 * Captures a manifest of the state of this node's shared blob cache, and later reinstates the cache
 * to the state that the manifest describes. Intended for use on search nodes only.
 * <p>
 * This lets a benchmark start every iteration from the same cached data, whatever the previous
 * iteration read or evicted: the driver prepares the cache once, calls {@link #capture}, and then
 * calls {@link #reinstate} before each iteration. Reinstating removes cache entries not mentioned
 * in the manifest and re-downloads entries that may have been evicted since it was captured.
 * Note that the manifest does not record usage counts, so it is most usefully captured before any
 * queries are run.
 * <p>
 * Manifests are kept in memory on the node, and are lost on restart.
 * <p>
 * If the manifest refers to a blob that is no longer available (for example due to merges on the
 * indexing node), reinstating it fails. To ensure a static state, callers should flush all indices
 * and wait for all merges to finish before capturing the manifest.
 * <p>
 * A manifest only describes the node and its shards as they were when it was captured, so
 * reinstating it may not work if the cluster has changed shape in the meantime.
 * <p>
 * Both capture and reinstate expect that the cache is static while they execute - no indexing,
 * merging or querying should be running.
 */
public class BlobCacheManifestService {

    /**
     * The blob cache manifest APIs are only meant for benchmarking, so they are off in release
     * builds unless this is enabled with {@code -Des.blob_cache_manifest_feature_flag_enabled=true}.
     */
    public static final FeatureFlag BLOB_CACHE_MANIFEST_FEATURE_FLAG = new FeatureFlag("blob_cache_manifest");

    private static final ThreadLocal<ByteBuffer> writeBuffer = ThreadLocal.withInitial(() -> {
        assert ThreadPool.assertCurrentThreadPool(
            StatelessThreadPools.PREWARM_THREAD_POOL,
            StatelessThreadPools.FILL_VIRTUAL_BATCHED_COMPOUND_COMMIT_CACHE_THREAD_POOL
        ) : "writeBuffer should only be used in the prewarm or fill vbcc thread pool but used in " + Thread.currentThread().getName();
        return ByteBuffer.allocateDirect(MAX_BYTES_PER_WRITE);
    });

    /**
     * @param shards  the number of shards whose cached regions were recorded
     * @param regions the number of regions recorded
     * @param bytes   the number of cached bytes recorded
     */
    public record CaptureManifestSummary(int shards, int regions, long bytes) {}

    /**
     * @param regionsEvicted    the number of regions evicted because the manifest does not describe them
     * @param rangesDownloaded  the number of manifest ranges for which data was downloaded
     * @param bytesCopied       the number of bytes copied from the object store into the cache
     */
    public record ReinstateManifestSummary(int regionsEvicted, int rangesDownloaded, long bytesCopied) {}

    /**
     * How many failures a failed reinstate keeps as suppressed exceptions, as one missing blob fails
     * every range that is read from it.
     */
    private static final int MAX_REPORTED_FAILURES = 5;

    /**
     * How many manifests a node keeps. Each one is held in memory for as long as the node runs, so
     * the oldest is dropped when another is captured.
     */
    static final int MAX_MANIFESTS = 5;

    private final StatelessSharedBlobCacheService cacheService;
    private final Function<ShardId, BlobStoreCacheDirectory> localShardDirectory;
    private final ThreadPool threadPool;

    // ordered from the oldest manifest to the newest, guarded by itself
    private final Map<String, CacheManifest<FileCacheKey>> manifests = new LinkedHashMap<>();

    public BlobCacheManifestService(StatelessSharedBlobCacheService cacheService, IndicesService indicesService, ThreadPool threadPool) {
        this(cacheService, shardId -> localShardDirectory(indicesService, shardId), threadPool);
    }

    /**
     * @param localShardDirectory gives the directory of a shard that is on this node, or {@code null} for any other shard
     */
    BlobCacheManifestService(
        StatelessSharedBlobCacheService cacheService,
        Function<ShardId, BlobStoreCacheDirectory> localShardDirectory,
        ThreadPool threadPool
    ) {
        this.cacheService = cacheService;
        this.localShardDirectory = localShardDirectory;
        this.threadPool = threadPool;
    }

    /**
     * Captures a manifest of every index. See {@link #capture(String, Set, ActionListener)}.
     */
    public void capture(String name, ActionListener<CaptureManifestSummary> listener) {
        capture(name, null, listener);
    }

    /**
     * Records the populated ranges of every cached region of the shards that are on this node, and
     * keeps the record under {@code name}. An earlier manifest with the same name is replaced. Only
     * the {@value #MAX_MANIFESTS} most recent manifests are kept, so capturing another one drops the
     * oldest.
     * <p>
     * This scans the whole cache, so it runs on a generic thread, not on the calling thread.
     * <p>
     * The listener fails with an {@link IllegalStateException} if a region is still waiting for its
     * data timestamp, as the node is recovering a shard and the cache is not stable yet.
     * <p>
     * Only the regions of the given indices are recorded, and reinstating the manifest only evicts
     * the regions of those indices, unless the cache is full (see {@link #reinstate}). This keeps a
     * manifest valid when other indices change, which matters for indices that commit all the time.
     *
     * @param indices the indices to record, or {@code null} for every index
     */
    public void capture(String name, @Nullable Set<Index> indices, ActionListener<CaptureManifestSummary> listener) {
        threadPool.generic().execute(ActionRunnable.supply(listener, () -> captureManifest(name, indices)));
    }

    private CaptureManifestSummary captureManifest(String name, @Nullable Set<Index> indices) {
        final Map<ShardId, Boolean> shardIsLocal = new HashMap<>();
        final CacheManifest<FileCacheKey> manifest = cacheService.captureManifest(
            indices,
            key -> shardIsLocal.computeIfAbsent(key.shardId(), shardId -> localShardDirectory.apply(shardId) != null)
        );
        keep(name, manifest);
        final Set<ShardId> recordedShards = manifest.regions().keySet().stream().map(FileCacheKey::shardId).collect(Collectors.toSet());
        return new CaptureManifestSummary(recordedShards.size(), manifest.regionCount(), manifest.totalBytes());
    }

    /**
     * Puts the cache back into the state recorded under {@code name}: evicts every region that
     * holds data not described by the manifest, then downloads any manifest ranges that are
     * missing. If the manifest was captured for some indices only, the regions of other indices
     * are not evicted by this. Downloading the missing ranges can still evict them if the cache is
     * full, as nothing keeps room for them: this is meant for controlled circumstances, such as
     * benchmarks, where the cache is large enough for everything. The listener is completed once
     * all of the downloads have finished.
     * <p>
     * The listener fails if a shard of the manifest is no longer on this node, or if a blob cannot
     * be downloaded, for example because it was deleted after the manifest was captured.
     */
    public void reinstate(String name, ActionListener<ReinstateManifestSummary> listener) {
        final CacheManifest<FileCacheKey> manifest;
        synchronized (manifests) {
            manifest = manifests.get(name);
        }
        if (manifest == null) {
            listener.onFailure(
                new ResourceNotFoundException(
                    "no blob cache manifest named [" + name + "]. Only the " + MAX_MANIFESTS + " most recent manifests are kept"
                )
            );
            return;
        }
        // the directories only create blob readers for warming on a generic thread
        threadPool.generic()
            .execute(
                ActionRunnable.wrap(
                    listener,
                    reinstateListener -> new Reinstate(name, manifest, cacheService.evictNotCoveredBy(manifest), reinstateListener).run()
                )
            );
    }

    private void keep(String name, CacheManifest<FileCacheKey> manifest) {
        synchronized (manifests) {
            // capturing a manifest again under the same name makes it the newest
            manifests.remove(name);
            manifests.put(name, manifest);
            while (manifests.size() > MAX_MANIFESTS) {
                final var oldest = manifests.keySet().iterator();
                oldest.next();
                oldest.remove();
            }
        }
    }

    @Nullable
    private static BlobStoreCacheDirectory localShardDirectory(IndicesService indicesService, ShardId shardId) {
        final IndexService indexService = indicesService.indexService(shardId.getIndex());
        final IndexShard shard = indexService == null ? null : indexService.getShardOrNull(shardId.id());
        if (shard == null) {
            return null;
        }
        try {
            return BlobStoreCacheDirectory.unwrapDirectory(shard.store().directory());
        } catch (AlreadyClosedException e) {
            // the shard is closing, so its cache regions are about to be evicted
            return null;
        }
    }

    private class Reinstate {
        private final String name;
        private final CacheManifest<FileCacheKey> manifest;
        private final int regionsEvicted;
        private final ActionListener<ReinstateManifestSummary> listener;
        private final AtomicInteger failedRanges = new AtomicInteger();
        private Exception firstFailure; // guarded by this
        private final AtomicInteger rangesDownloaded = new AtomicInteger();
        private final LongAdder bytesCopied = new LongAdder();

        Reinstate(
            String name,
            CacheManifest<FileCacheKey> manifest,
            int regionsEvicted,
            ActionListener<ReinstateManifestSummary> listener
        ) {
            this.name = name;
            this.manifest = manifest;
            this.regionsEvicted = regionsEvicted;
            this.listener = listener;
        }

        void run() {
            final Executor fetchExecutor = threadPool.executor(StatelessThreadPools.PREWARM_THREAD_POOL);
            try (var refs = new RefCountingRunnable(this::finish)) {
                try {
                    for (var keyRegions : manifest.regions().entrySet()) {
                        final FileCacheKey key = keyRegions.getKey();
                        final CacheBlobReader reader;
                        try {
                            final BlobStoreCacheDirectory directory = localShardDirectory.apply(key.shardId());
                            if (directory == null) {
                                throw new IllegalStateException("shard [" + key.shardId() + "] is no longer on this node");
                            }
                            reader = directory.getCacheBlobReaderForWarming(new BccBlob(key.fileName(), key.primaryTerm()));
                        } catch (Exception e) {
                            recordFailure(e);
                            continue;
                        }
                        for (var regionEntry : keyRegions.getValue().entrySet()) {
                            final int region = regionEntry.getKey();
                            final long regionStart = cacheService.getRegionStart(region);
                            for (ByteRange relativeRange : regionEntry.getValue().populatedByteRanges()) {
                                final ByteRange range = relativeRange.shift(regionStart);
                                cacheService.fetchRange(
                                    key,
                                    region,
                                    range,
                                    (long) (region + 1) * cacheService.getRegionSize(),
                                    new LazyRangeMissingHandler<>(
                                        () -> new SequentialRangeMissingHandler(
                                            this,
                                            key.fileName(),
                                            range,
                                            reader,
                                            () -> writeBuffer.get().clear(),
                                            bytes -> bytesCopied.add(bytes),
                                            StatelessThreadPools.PREWARM_THREAD_POOL
                                        )
                                    ),
                                    fetchExecutor,
                                    // The manifest came from this cache and everything it does not describe was evicted, so there is
                                    // room for every region it needs. Without force, fetching more ranges into a region that took the
                                    // last free slot would be skipped, or would evict a region that the manifest needs.
                                    true,
                                    regionEntry.getValue().timestampMillis(),
                                    true,
                                    ActionListener.releaseAfter(ActionListener.wrap(downloaded -> {
                                        if (downloaded) {
                                            rangesDownloaded.incrementAndGet();
                                        }
                                    }, this::recordFailure), refs.acquire())
                                );
                            }
                        }
                    }
                } catch (Exception e) {
                    // The listener is completed once, by finish, when the references are released. An exception that left this method
                    // would go on to fail the listener a second time.
                    recordFailure(e);
                }
            }
        }

        private synchronized void recordFailure(Exception e) {
            // the number of the failure and the choice of the cause are made under one lock, so the first failure is always the cause
            // and at most MAX_REPORTED_FAILURES - 1 others are kept with it, whatever order the callbacks run in
            final int failures = failedRanges.incrementAndGet();
            if (firstFailure == null) {
                firstFailure = e;
            } else if (failures <= MAX_REPORTED_FAILURES) {
                firstFailure.addSuppressed(e);
            }
        }

        private synchronized Exception firstFailure() {
            return firstFailure;
        }

        private void finish() {
            if (failedRanges.get() > 0) {
                listener.onFailure(
                    new ElasticsearchException(
                        "failed to reinstate blob cache manifest [" + name + "], the cache is only partly reinstated",
                        firstFailure()
                    )
                );
            } else {
                listener.onResponse(new ReinstateManifestSummary(regionsEvicted, rangesDownloaded.get(), bytesCopied.sum()));
            }
        }
    }
}
