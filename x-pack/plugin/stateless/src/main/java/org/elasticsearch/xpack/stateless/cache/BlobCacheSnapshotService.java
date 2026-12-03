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
import org.elasticsearch.core.Nullable;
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
import java.util.TreeSet;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.blobcache.shared.SharedBytes.MAX_BYTES_PER_WRITE;

/**
 * Records the state of this node's shared blob cache and later restores the cache to a recorded state.
 * Intended for use on search nodes only.
 * <p>
 * This lets a benchmark start every iteration from the same cached data, whatever the previous
 * iteration read or evicted: the driver prepares the cache once, calls {@link #snapshot}, and then
 * calls {@link #restore} before each iteration. A restore removes cache entries not mentioned in
 * the manifest and re-downloads entries that may have been evicted since the snapshot was taken.
 * Note that the snapshot does not record or restore usage counts, so it is most usefully taken
 * before any queries are run.
 * <p>
 * Snapshot manifests are kept in memory on the node, and are lost on restart.
 * <p>
 * If the snapshot refers to a blob that is no longer available (for example due to merges on
 * the indexing node), the restore will fail. To ensure a static state, callers should
 * flush all indices and wait for all merges to finish before taking the snapshot.
 * <p>
 * A snapshot only describes the node and its shards as they were when it was taken, so a restore
 * may not work if the cluster has changed shape in the meantime.
 * <p>
 * Both snapshot and restore expect that the cache is static while they execute - no indexing,
 * merging or querying should be running.
 */
public class BlobCacheSnapshotService {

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
    public record SnapshotSummary(int shards, int regions, long bytes) {}

    /**
     * @param regionsEvicted    the number of regions evicted because the snapshot does not describe them
     * @param rangesDownloaded  the number of snapshot ranges for which data was downloaded
     * @param bytesCopied       the number of bytes copied from the object store into the cache
     */
    public record RestoreSummary(int regionsEvicted, int rangesDownloaded, long bytesCopied) {}

    /**
     * How many failures a failed restore keeps as suppressed exceptions, as one missing blob fails every range that is read from it.
     */
    private static final int MAX_REPORTED_FAILURES = 5;

    /**
     * How many snapshots a node keeps. Each one holds a manifest in memory for as long as the node runs, so the oldest is dropped when
     * another is taken.
     */
    static final int MAX_SNAPSHOTS = 5;

    private final StatelessSharedBlobCacheService cacheService;
    private final Function<ShardId, BlobStoreCacheDirectory> localShardDirectory;
    private final ThreadPool threadPool;
    // ordered from the oldest snapshot to the newest, guarded by itself
    private final Map<String, CacheManifest<FileCacheKey>> snapshots = new LinkedHashMap<>();

    public BlobCacheSnapshotService(StatelessSharedBlobCacheService cacheService, IndicesService indicesService, ThreadPool threadPool) {
        this(cacheService, shardId -> localShardDirectory(indicesService, shardId), threadPool);
    }

    /**
     * @param localShardDirectory gives the directory of a shard that is on this node, or {@code null} for any other shard
     */
    BlobCacheSnapshotService(
        StatelessSharedBlobCacheService cacheService,
        Function<ShardId, BlobStoreCacheDirectory> localShardDirectory,
        ThreadPool threadPool
    ) {
        this.cacheService = cacheService;
        this.localShardDirectory = localShardDirectory;
        this.threadPool = threadPool;
    }

    /**
     * Records the populated ranges of every cached region of the shards that are on this node, and
     * keeps the record under {@code name}. An earlier snapshot with the same name is replaced. Only
     * the {@value #MAX_SNAPSHOTS} most recent snapshots are kept, so taking another one drops the
     * oldest.
     * <p>
     * This scans the whole cache, so it runs on a generic thread, not on the calling thread.
     * <p>
     * The listener fails with an {@link IllegalStateException} if a region is still waiting for its
     * data timestamp, as the node is recovering a shard and the cache is not stable yet.
     */
    public void snapshot(String name, ActionListener<SnapshotSummary> listener) {
        threadPool.generic().execute(ActionRunnable.supply(listener, () -> takeSnapshot(name)));
    }

    private SnapshotSummary takeSnapshot(String name) {
        final Map<ShardId, Boolean> shardIsLocal = new HashMap<>();
        final CacheManifest<FileCacheKey> manifest = cacheService.captureManifest(
            key -> shardIsLocal.computeIfAbsent(key.shardId(), shardId -> localShardDirectory.apply(shardId) != null)
        );
        keep(name, manifest);
        final Set<ShardId> recordedShards = manifest.regions().keySet().stream().map(FileCacheKey::shardId).collect(Collectors.toSet());
        return new SnapshotSummary(recordedShards.size(), manifest.regionCount(), manifest.totalBytes());
    }

    /**
     * Puts the cache back into the state recorded under {@code name}: evicts every
     * region that holds data not described by the snapshot, then downloads any snapshot
     * ranges that are missing. The listener is completed once all of the data is in the cache.
     * <p>
     * The listener fails if a shard of the snapshot is no longer on this node. It also fails if
     * a blob cannot be downloaded, for example because it was deleted after the snapshot was taken,
     * or if some of the data is still missing at the end.
     */
    public void restore(String name, ActionListener<RestoreSummary> listener) {
        final CacheManifest<FileCacheKey> manifest;
        synchronized (snapshots) {
            manifest = snapshots.get(name);
        }
        if (manifest == null) {
            listener.onFailure(
                new ResourceNotFoundException(
                    "no blob cache snapshot named [" + name + "]. Only the " + MAX_SNAPSHOTS + " most recent snapshots are kept"
                )
            );
            return;
        }
        // the directories only create blob readers for warming on a generic thread
        threadPool.generic().execute(ActionRunnable.wrap(listener, restoreListener -> {
            final Set<ShardId> missingShards = new TreeSet<>();
            for (FileCacheKey key : manifest.regions().keySet()) {
                if (localShardDirectory.apply(key.shardId()) == null) {
                    missingShards.add(key.shardId());
                }
            }
            if (missingShards.isEmpty() == false) {
                restoreListener.onFailure(
                    new IllegalStateException(
                        "cannot restore blob cache snapshot ["
                            + name
                            + "] because shards "
                            + missingShards
                            + " are no longer on this node. Take a new snapshot after the cluster has changed shape"
                    )
                );
                return;
            }
            new Restore(name, manifest, cacheService.evictNotCoveredBy(manifest), restoreListener).run();
        }));
    }

    private void keep(String name, CacheManifest<FileCacheKey> manifest) {
        synchronized (snapshots) {
            // taking a snapshot again under the same name makes it the newest
            snapshots.remove(name);
            snapshots.put(name, manifest);
            while (snapshots.size() > MAX_SNAPSHOTS) {
                final var oldest = snapshots.keySet().iterator();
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

    private class Restore {
        private final String name;
        private final CacheManifest<FileCacheKey> manifest;
        private final int regionsEvicted;
        private final ActionListener<RestoreSummary> listener;
        private final AtomicInteger failedRanges = new AtomicInteger();
        private Exception firstFailure; // guarded by this
        private final AtomicInteger rangesDownloaded = new AtomicInteger();
        private final LongAdder bytesCopied = new LongAdder();

        Restore(String name, CacheManifest<FileCacheKey> manifest, int regionsEvicted, ActionListener<RestoreSummary> listener) {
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
                                    // The snapshot came from this cache and everything it does not describe was evicted, so there is
                                    // room for every region it needs. Without force, fetching more ranges into a region that took the
                                    // last free slot would be skipped, or would evict a region that the snapshot needs.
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
            final int missingRegions;
            try {
                missingRegions = countMissingRegions();
            } catch (Exception e) {
                // finish runs as the last reference is released, where an exception would be logged and the listener never completed
                listener.onFailure(e);
                return;
            }
            if (failedRanges.get() > 0 || missingRegions > 0) {
                listener.onFailure(
                    new ElasticsearchException(
                        "blob cache restore ["
                            + name
                            + "] is incomplete: ["
                            + failedRanges.get()
                            + "] ranges failed to download and ["
                            + missingRegions
                            + "] regions are still missing data. The cache is only partly restored",
                        firstFailure()
                    )
                );
            } else {
                listener.onResponse(new RestoreSummary(regionsEvicted, rangesDownloaded.get(), bytesCopied.sum()));
            }
        }

        private int countMissingRegions() {
            final CacheManifest<FileCacheKey> current = cacheService.captureManifest(manifest.regions()::containsKey);
            int missing = 0;
            for (var keyRegions : manifest.regions().entrySet()) {
                for (var regionEntry : keyRegions.getValue().entrySet()) {
                    final var present = current.get(keyRegions.getKey(), regionEntry.getKey());
                    final var wanted = regionEntry.getValue();
                    if (present == null
                        || present.covers(wanted.populatedByteRanges()) == false
                        || present.timestampMillis() != wanted.timestampMillis()) {
                        missing++;
                    }
                }
            }
            return missing;
        }
    }
}
