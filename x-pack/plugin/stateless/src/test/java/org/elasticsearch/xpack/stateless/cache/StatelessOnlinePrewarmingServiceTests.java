/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceAlreadyUploadedException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.EvictionPolicy;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cache.reader.MutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.LuceneSegmentsMetadata;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryTestUtils;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;

import static org.elasticsearch.blobcache.shared.SharedBlobCacheServiceTestUtils.randomRegionTimestampMillis;
import static org.elasticsearch.xpack.stateless.commits.BlobLocationTestUtils.createBlobLocation;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StatelessOnlinePrewarmingServiceTests extends ESTestCase {

    @Override
    public String[] tmpPaths() {
        return new String[] { createTempDir().toAbsolutePath().toString() };
    }

    public void testPrewarmingOneOrTowRegionsFromSearchDirectory() throws Exception {
        long primaryTerm = 1L;
        try (FakeStatelessNode fakeNode = createFakeNode(primaryTerm, false)) {
            // randomise a commit of size either less or greater than the size of a cache region
            var indexCommits = fakeNode.generateIndexCommits(randomBoolean() ? 5 : 60);
            int regionSize = fakeNode.sharedCacheService.getRegionSize();
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                regionSize,
                randomIntBetween(0, regionSize)
            );

            for (StatelessCommitRef ref : indexCommits) {
                assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            vbcc.freeze();
            // upload vbcc
            var blobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                blobContainer.writeBlobAtomic(
                    OperationPurpose.INDICES,
                    vbcc.getBlobName(),
                    vbccInputStream,
                    vbcc.getTotalSizeInBytes(),
                    false
                );
            }
            var frozenBcc = vbcc.getFrozenBatchedCompoundCommit();

            // update search directory with latest commit
            fakeNode.searchDirectory.updateCommit(frozenBcc.lastCompoundCommit());

            SharedBlobCacheService.Stats beforeWarmingStats = fakeNode.sharedCacheService.getStats();
            CountDownLatch prewarmLatch = new CountDownLatch(1);
            IndexShard searchShard = mockSearchShard(fakeNode);

            long expectedBytesToWrite = 0L;
            Collection<BlobFileRanges> highestOffsetBlobRanges = fakeNode.searchDirectory.getHighestOffsetSegmentInfos();
            boolean twoRegionsToWarm = false;
            long secondWarmedRegionLength = 0L;
            for (BlobFileRanges highestOffsetBlobRange : highestOffsetBlobRanges) {
                if (highestOffsetBlobRange.fileOffset() + highestOffsetBlobRange.fileLength() > regionSize) {
                    // 2 regions to read
                    secondWarmedRegionLength = Math.min(
                        highestOffsetBlobRange.fileLength() + highestOffsetBlobRange.fileOffset() - regionSize,
                        regionSize
                    );
                    expectedBytesToWrite += regionSize + getAlignedByteRange(0, secondWarmedRegionLength).length();
                    twoRegionsToWarm = true;
                } else {
                    // up to one region to read
                    long lengthToRead = Math.min(regionSize, highestOffsetBlobRange.fileLength() + highestOffsetBlobRange.fileOffset());
                    expectedBytesToWrite += getAlignedByteRange(0, lengthToRead).length();
                }
            }

            fakeNode.onlinePrewarmingService.prewarm(searchShard, new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    prewarmLatch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    prewarmLatch.countDown();
                    fail(e);
                }
            });
            prewarmLatch.await(5, TimeUnit.SECONDS);

            assertThat(fakeNode.sharedCacheService.getStats().writeBytes(), is(expectedBytesToWrite));

            CountDownLatch secondPrewamLatch = new CountDownLatch(1);
            // this should be no-op as we prewarmed the shard already
            fakeNode.onlinePrewarmingService.prewarm(searchShard, new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    secondPrewamLatch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    secondPrewamLatch.countDown();
                    fail(e);
                }
            });
            secondPrewamLatch.await(5, TimeUnit.SECONDS);
            // no more bytes written to the cache
            assertThat(fakeNode.sharedCacheService.getStats().writeBytes(), is(expectedBytesToWrite));

            // let's also check the cache is accessible using the fast path for the ranges we prewarmed
            BlobFileRanges blobRange = highestOffsetBlobRanges.iterator().next();
            FileCacheKey cacheKey = new FileCacheKey(fakeNode.shardId, primaryTerm, blobRange.blobName());
            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile;
            if (twoRegionsToWarm) {
                cacheFile = fakeNode.sharedCacheService.getCacheFile(
                    cacheKey,
                    regionSize + secondWarmedRegionLength,
                    SharedBlobCacheService.CacheMissHandler.NOOP,
                    randomRegionTimestampMillis()
                );
            } else {
                cacheFile = fakeNode.sharedCacheService.getCacheFile(
                    cacheKey,
                    regionSize,
                    SharedBlobCacheService.CacheMissHandler.NOOP,
                    randomRegionTimestampMillis()
                );
            }

            long length = Math.min(regionSize, blobRange.fileLength() + blobRange.fileOffset());
            ByteBuffer testBuffer = ByteBuffer.allocate((int) length);
            // reading the first region should use the fast path
            assertThat(cacheFile.tryRead(testBuffer, 0), equalTo(true));

            if (twoRegionsToWarm) {
                // if we prewarmed it, reading the second region should also be fast
                ByteBuffer secondRegionBuffer = ByteBuffer.allocate((int) secondWarmedRegionLength);
                assertThat(cacheFile.tryRead(secondRegionBuffer, regionSize), equalTo(true));
            }
        }
    }

    public void testPrewarmingFailure() throws Exception {
        long primaryTerm = 1L;
        try (FakeStatelessNode fakeNode = createFakeNode(primaryTerm, true)) {
            var indexCommits = fakeNode.generateIndexCommits(randomBoolean() ? 5 : 60);
            int regionSize = fakeNode.sharedCacheService.getRegionSize();
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                regionSize,
                randomIntBetween(0, regionSize)
            );

            for (StatelessCommitRef ref : indexCommits) {
                assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            vbcc.freeze();
            // upload vbcc
            var blobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                blobContainer.writeBlobAtomic(
                    OperationPurpose.INDICES,
                    vbcc.getBlobName(),
                    vbccInputStream,
                    vbcc.getTotalSizeInBytes(),
                    false
                );
            }
            var frozenBcc = vbcc.getFrozenBatchedCompoundCommit();

            // update search directory with latest commit
            fakeNode.searchDirectory.updateCommit(frozenBcc.lastCompoundCommit());

            CountDownLatch prewarmLatch = new CountDownLatch(1);
            IndexShard searchShard = mockSearchShard(fakeNode);
            fakeNode.onlinePrewarmingService.prewarm(searchShard, new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    prewarmLatch.countDown();
                    fail("expected prewarming to fail");
                }

                @Override
                public void onFailure(Exception e) {
                    prewarmLatch.countDown();
                    assertThat(e, instanceOf(IllegalStateException.class));
                    assertThat(e.getMessage(), is("oh no"));
                }
            });
            prewarmLatch.await(5, TimeUnit.SECONDS);
        }
    }

    public void testOnlinePrewarmingStampsRegions() throws Exception {
        final long primaryTerm = 1L;
        final var capturingPolicy = new TimestampCapturingEvictionPolicy();
        try (FakeStatelessNode fakeNode = createCapturingFakeNode(primaryTerm, capturingPolicy)) {
            final int regionSize = fakeNode.sharedCacheService.getRegionSize();
            final var range = new TimestampFieldValueRange(1000L, 2000L);
            final var siLocation = createBlobLocation(primaryTerm, 1L, 0L, regionSize * 2L);
            BlobStoreCacheDirectoryTestUtils.mergeMetadata(
                fakeNode.searchDirectory,
                Map.of("_0.si", new BlobFileRanges(siLocation, range))
            );
            // Mark the BCC as uploaded so the warming read routes through the (synthetic) object store container.
            fakeNode.searchDirectory.updateLatestUploadedBcc(new PrimaryTermAndGeneration(primaryTerm, 1L));

            IndexShard searchShard = mockSearchShard(fakeNode);
            safeAwait((ActionListener<Void> l) -> fakeNode.onlinePrewarmingService.prewarm(searchShard, l));

            final var cacheKey = new FileCacheKey(fakeNode.shardId, primaryTerm, siLocation.blobName());
            final long expected = BlobFileRanges.midpointMillisOrUnknownForCache(range);
            final var captured = capturingPolicy.capturedTimestamps(cacheKey);
            assertThat("online prewarming should have stamped two regions", captured, hasSize(2));
            assertThat("every online-prewarmed region should carry the per-CC midpoint", captured, everyItem(equalTo(expected)));
        }
    }

    /**
     * The first read of each region fails with a {@link ResourceAlreadyUploadedException}, as if the VBCC had been uploaded after the
     * reader was created. Prewarming retries each region once, so it must succeed, read each region exactly twice, and release the
     * store ref it took for every region.
     */
    public void testPrewarmingRetriesRegionsOnceAndReleasesStoreWhenAlreadyUploaded() throws Exception {
        final var failures = new ScriptedReadFailures(1);
        try (FakeStatelessNode fakeNode = createFakeNodeWithScriptedReadFailures(1L, failures)) {
            final IndexShard searchShard = prepareTwoRegionBlobAndMockShard(fakeNode, 1L);

            safeAwait((ActionListener<Void> l) -> fakeNode.onlinePrewarmingService.prewarm(searchShard, l));

            assertThat("both regions should have been read", failures.readsPerPosition(), hasSize(2));
            assertThat("every region should be read once and retried once", failures.readsPerPosition(), everyItem(equalTo(2)));
            assertStoreFullyReleased(fakeNode);
        }
    }

    /**
     * If the retry also fails with a {@link ResourceAlreadyUploadedException} the failure must reach the caller instead of being retried
     * again, and the store ref and listener slot of every region must still be released.
     */
    public void testPrewarmingDoesNotRetryTwiceAndReleasesStoreWhenRetryAlsoFails() throws Exception {
        final var failures = new ScriptedReadFailures(2);
        try (FakeStatelessNode fakeNode = createFakeNodeWithScriptedReadFailures(1L, failures)) {
            final IndexShard searchShard = prepareTwoRegionBlobAndMockShard(fakeNode, 1L);

            final Exception failure = safeAwaitFailure(Void.class, l -> fakeNode.onlinePrewarmingService.prewarm(searchShard, l));

            assertThat(ExceptionsHelper.unwrap(failure, ResourceAlreadyUploadedException.class), is(notNullValue()));
            assertThat("both regions should have been read", failures.readsPerPosition(), hasSize(2));
            assertThat(
                "every region should be read once and retried once, but not more",
                failures.readsPerPosition(),
                everyItem(equalTo(2))
            );
            assertStoreFullyReleased(fakeNode);
        }
    }

    /**
     * Fails the first {@code failuresPerPosition} reads of each position with a {@link ResourceAlreadyUploadedException} and counts all
     * reads by position. This is needed since the real reader only throws that exception after racing with an upload on an indexing node,
     * which a unit test cannot trigger deterministically.
     */
    private static final class ScriptedReadFailures {
        private final int failuresPerPosition;
        private final Map<Long, AtomicInteger> readsByPosition = new ConcurrentHashMap<>();

        ScriptedReadFailures(int failuresPerPosition) {
            this.failuresPerPosition = failuresPerPosition;
        }

        /** Counts a read of {@code position} and returns whether it should fail. */
        boolean recordReadAndShouldFail(long position) {
            return readsByPosition.computeIfAbsent(position, p -> new AtomicInteger()).incrementAndGet() <= failuresPerPosition;
        }

        /** The number of reads seen for each position. */
        Collection<Integer> readsPerPosition() {
            return readsByPosition.values().stream().map(AtomicInteger::get).toList();
        }
    }

    /**
     * Registers a blob whose segment info ends in its second region, so that online prewarming warms two regions, and marks it uploaded so
     * that reads go through the (synthetic) object store container.
     */
    private static IndexShard prepareTwoRegionBlobAndMockShard(FakeStatelessNode fakeNode, long primaryTerm) {
        final int regionSize = fakeNode.sharedCacheService.getRegionSize();
        final var range = new TimestampFieldValueRange(1000L, 2000L);
        final var siLocation = createBlobLocation(primaryTerm, 1L, 0L, regionSize * 2L);
        BlobStoreCacheDirectoryTestUtils.mergeMetadata(fakeNode.searchDirectory, Map.of("_0.si", new BlobFileRanges(siLocation, range)));
        fakeNode.searchDirectory.updateLatestUploadedBcc(new PrimaryTermAndGeneration(primaryTerm, 1L));
        return mockSearchShard(fakeNode);
    }

    /**
     * Prewarming takes a store ref per region and releases it after completing the region's listener, i.e. possibly after the shard
     * listener has already completed. Closing the store drops the creator's ref, so the store only ends up without references if
     * every ref taken by prewarming was released exactly once.
     */
    private static void assertStoreFullyReleased(FakeStatelessNode fakeNode) throws Exception {
        fakeNode.searchStore.close();
        assertBusy(() -> assertFalse("prewarming leaked a store reference", fakeNode.searchStore.hasReferences()));
    }

    /** A node whose cache blob readers fail and count reads as scripted by {@code failures}. */
    private FakeStatelessNode createFakeNodeWithScriptedReadFailures(long primaryTerm, ScriptedReadFailures failures) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(8))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(128))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(128))
                    .build();
            }

            @Override
            protected SearchDirectory createSearchDirectory(
                StatelessSharedBlobCacheService sharedCacheService,
                ShardId shardId,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker
            ) {
                var failingCacheBlobReaderService = new CacheBlobReaderService(
                    nodeSettings,
                    sharedCacheService,
                    client,
                    threadPool,
                    TestUtils.unmeteredFillCacheMemoryPressure(nodeSettings, threadPool)
                ) {
                    @Override
                    public CacheBlobReader getCacheBlobReader(
                        ShardId shardId,
                        LongFunction<BlobContainer> blobContainer,
                        Blob blob,
                        MutableObjectStoreUploadTracker objectStoreUploadTracker,
                        LongConsumer bytesReadFromObjectStore,
                        LongConsumer bytesReadFromIndexing,
                        BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                        Executor objectStoreFetchExecutor,
                        String fileName,
                        boolean speculativeFill
                    ) {
                        var delegate = cacheBlobReaderService.getCacheBlobReader(
                            shardId,
                            blobContainer,
                            blob,
                            objectStoreUploadTracker,
                            bytesReadFromObjectStore,
                            bytesReadFromIndexing,
                            cachePopulationReason,
                            objectStoreFetchExecutor,
                            fileName,
                            speculativeFill
                        );
                        return new CacheBlobReader() {
                            @Override
                            public ByteRange getRange(long position, int length, long remainingFileLength) {
                                return delegate.getRange(position, length, remainingFileLength);
                            }

                            @Override
                            public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                                if (failures.recordReadAndShouldFail(position)) {
                                    listener.onFailure(new ResourceAlreadyUploadedException("VBCC already uploaded"));
                                } else {
                                    delegate.getRangeInputStream(position, length, listener);
                                }
                            }
                        };
                    }
                };
                return super.createSearchDirectory(sharedCacheService, shardId, failingCacheBlobReaderService, objectStoreUploadTracker);
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                // Return synthetic bytes for any range request so that reads that are not failed populate a cache region.
                return syntheticBytesContainer(innerContainer);
            }
        };
    }

    private FakeStatelessNode createCapturingFakeNode(long primaryTerm, EvictionPolicy<FileCacheKey> capturingPolicy) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(8))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(128))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(128))
                    .build();
            }

            @Override
            protected StatelessSharedBlobCacheService createCacheService(
                NodeEnvironment nodeEnvironment,
                Settings settings,
                ThreadPool threadPool,
                MeterRegistry meterRegistry
            ) {
                return new StatelessSharedBlobCacheService(
                    nodeEnvironment,
                    settings,
                    clusterSettings,
                    threadPool,
                    BlobCacheMetrics.NOOP,
                    capturingPolicy,
                    System::nanoTime,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                ) {};
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                // Return synthetic bytes for any range request so warming actually populates a cache region.
                return syntheticBytesContainer(innerContainer);
            }
        };
    }

    private FakeStatelessNode createFakeNode(long primaryTerm, boolean failingCacheService) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), "8MB")
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), "128KB")
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), "128KB")
                    .build();
            }

            @Override
            protected SearchDirectory createSearchDirectory(
                StatelessSharedBlobCacheService sharedCacheService,
                ShardId shardId,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker
            ) {
                var customCacheBlobReaderService = new CacheBlobReaderService(
                    nodeSettings,
                    sharedCacheService,
                    client,
                    threadPool,
                    TestUtils.unmeteredFillCacheMemoryPressure(nodeSettings, threadPool)
                ) {
                    @Override
                    public CacheBlobReader getCacheBlobReader(
                        ShardId shardId,
                        LongFunction<BlobContainer> blobContainer,
                        Blob blob,
                        MutableObjectStoreUploadTracker objectStoreUploadTracker,
                        LongConsumer bytesReadFromObjectStore,
                        LongConsumer bytesReadFromIndexing,
                        BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                        Executor objectStoreFetchExecutor,
                        String fileName,
                        boolean speculativeFill
                    ) {
                        var originalCacheBlobReader = cacheBlobReaderService.getCacheBlobReader(
                            shardId,
                            blobContainer,
                            blob,
                            // The test expects to go through the blob store always
                            MutableObjectStoreUploadTracker.ALWAYS_UPLOADED,
                            bytesReadFromObjectStore,
                            bytesReadFromIndexing,
                            cachePopulationReason,
                            objectStoreFetchExecutor,
                            fileName,
                            speculativeFill
                        );
                        return new CacheBlobReader() {
                            @Override
                            public ByteRange getRange(long position, int length, long remainingFileLength) {
                                return getAlignedByteRange(position, length);
                            }

                            @Override
                            public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                                originalCacheBlobReader.getRangeInputStream(position, length, listener);
                            }
                        };

                    }
                };
                return super.createSearchDirectory(sharedCacheService, shardId, customCacheBlobReaderService, objectStoreUploadTracker);
            }

            @Override
            protected StatelessSharedBlobCacheService createCacheService(
                NodeEnvironment nodeEnvironment,
                Settings settings,
                ThreadPool threadPool,
                MeterRegistry meterRegistry
            ) {
                if (failingCacheService) {
                    return new StatelessSharedBlobCacheService(
                        nodeEnvironment,
                        settings,
                        threadPool,
                        BlobCacheMetrics.NOOP,
                        clusterService,
                        TestUtils.mockIndicesService(clusterService),
                        new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                    ) {
                        @Override
                        public void maybeFetchRange(
                            FileCacheKey cacheKey,
                            int region,
                            ByteRange range,
                            long blobLength,
                            RangeMissingHandler writer,
                            Executor fetchExecutor,
                            long timestampMillis,
                            boolean awaitPendingFill,
                            ActionListener<Boolean> listener
                        ) {
                            listener.onFailure(new IllegalStateException("oh no"));
                        }
                    };
                }
                return super.createCacheService(nodeEnvironment, settings, threadPool, meterRegistry);
            }
        };
    }

    private static ByteRange getAlignedByteRange(long position, long length) {
        var start = BlobCacheUtils.toPageAlignedSize(Math.max(position - SharedBytes.PAGE_SIZE + 1L, 0L));
        var end = BlobCacheUtils.toPageAlignedSize(position + length);
        return ByteRange.of(start, end);
    }

    private static IndexShard mockSearchShard(FakeStatelessNode node) {
        final IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(node.shardId);
        when(indexShard.store()).thenReturn(node.searchStore);
        when(indexShard.state()).thenReturn(IndexShardState.STARTED);
        return indexShard;
    }

}
