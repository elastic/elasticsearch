/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.SetOnce;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.DefaultEvictionPolicy;
import org.elasticsearch.blobcache.shared.EvictionPolicy;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.support.FilterBlobContainer;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.telemetry.tracing.Tracer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.AbstractWarmingTask;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.SearchRecoveryWaitOutcome;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.WarmSearchBlobRegionTask;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cache.reader.FillCacheMemoryPressure;
import org.elasticsearch.xpack.stateless.cache.reader.IndexingShardCacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.MutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.cache.reader.ObjectStoreCacheBlobReader;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BccUploadMetrics;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.BlobUploadSource;
import org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommitTestUtils;
import org.elasticsearch.xpack.stateless.engine.LuceneSegmentsMetadata;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobCacheIndexInput;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryTestUtils;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.blobcache.common.BlobCacheBufferedIndexInput.BUFFER_SIZE;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheServiceTestUtils.randomRegionTimestampMillis;
import static org.elasticsearch.telemetry.RecordingMeterRegistry.measures;
import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.clusterStateInitializingSearchReplicaWithActivePeer;
import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.initializingSearchReplica;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.NO_RECOVERY_WAIT_TO_CANCEL;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type.INDEXING;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type.INDEXING_BCC_HEADER_PREWARM;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type.INDEXING_EARLY;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type.INDEXING_MERGE;
import static org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type.SEARCH;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SharedBlobCacheWarmingServiceTests extends ESTestCase {

    @Override
    public String[] tmpPaths() {
        // cache requires a single data path
        return new String[] { createTempDir().toAbsolutePath().toString() };
    }

    public void testUploadWarmingSingleRegion() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var indexCommits = fakeNode.generateIndexCommits(between(1, 3));

            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            for (StatelessCommitRef ref : indexCommits) {
                assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            vbcc.freeze();

            assertThat(Math.toIntExact(vbcc.getTotalSizeInBytes()), lessThanOrEqualTo(fakeNode.sharedCacheService.getRegionSize()));

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheBeforeUpload(vbcc, future);
            future.actionGet();

            StatelessSharedBlobCacheService sharedCacheService = fakeNode.sharedCacheService;

            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = sharedCacheService.getCacheFile(
                new FileCacheKey(vbcc.getShardId(), vbcc.getPrimaryTermAndGeneration().primaryTerm(), vbcc.getBlobName()),
                vbcc.getTotalSizeInBytes(),
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );

            ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(vbcc.getTotalSizeInBytes()));
            assertTrue(cacheFile.tryRead(buffer, 0));

            BytesStreamOutput output = new BytesStreamOutput();
            vbcc.getBytesByRange(0, vbcc.getTotalSizeInBytes(), output);

            buffer.flip();
            BytesReference bytesReference = BytesReference.fromByteBuffer(buffer);
            assertEquals(output.bytes(), bytesReference);
        }
    }

    /// The bytes are derived from `seed` rather than kept on heap.
    private static class SeededBlobUploadSource extends AbstractRefCounted implements BlobUploadSource {
        private final ShardId shardId;
        private final MergeBlob blob;
        private final long seed;
        private final int size;

        SeededBlobUploadSource(ShardId shardId, long primaryTerm, long seed, int size) {
            this.shardId = shardId;
            this.blob = new MergeBlob(MergeBlob.blobName(StringHelper.randomId()), primaryTerm);
            this.seed = seed;
            this.size = size;
        }

        byte[] bytes() {
            final var bytes = new byte[size];
            new Random(seed).nextBytes(bytes);
            return bytes;
        }

        @Override
        protected void closeInternal() {}

        @Override
        public ShardId shardId() {
            return shardId;
        }

        @Override
        public Blob blob() {
            return blob;
        }

        @Override
        public long length() {
            return size;
        }

        @Override
        public InputStream openStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean supportsRangedStreams() {
            return false;
        }

        @Override
        public InputStream openRangedStream(long offset, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void getBytesByRange(long offset, long length, OutputStream output) throws IOException {
            output.write(bytes(), Math.toIntExact(offset), Math.toIntExact(length));
        }
    }

    public void testUploadWarmingOfASourceThatIsNotACommit() throws IOException {
        var primaryTerm = randomLongBetween(1, 42);
        try (var fakeNode = createFakeNode(primaryTerm)) {
            final var source = new SeededBlobUploadSource(
                fakeNode.shardId,
                primaryTerm,
                randomLong(),
                between(1, fakeNode.sharedCacheService.getRegionSize())
            );

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheBeforeUpload(source, future);
            safeGet(future);

            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = fakeNode.sharedCacheService.getCacheFile(
                new FileCacheKey(fakeNode.shardId, primaryTerm, source.blob().blobName()),
                source.length(),
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );
            ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(source.length()));
            assertTrue(cacheFile.tryRead(buffer, 0));
            assertArrayEquals(source.bytes(), buffer.array());
        }
    }

    public void testUploadWarmingOfAnEmptySourceDoesNothing() throws IOException {
        var primaryTerm = randomLongBetween(1, 42);
        try (var fakeNode = createFakeNode(primaryTerm)) {
            final var source = new SeededBlobUploadSource(fakeNode.shardId, primaryTerm, randomLong(), 0);

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheBeforeUpload(source, future);
            safeGet(future);
        }
    }

    public void testUploadWarmingMultiRegionCommit() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var indexCommits = fakeNode.generateIndexCommits(between(60, 80));

            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            for (StatelessCommitRef ref : indexCommits) {
                assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            vbcc.freeze();
            long totalSize = vbcc.getTotalSizeInBytes();
            int regionSize = fakeNode.sharedCacheService.getRegionSize();
            assertThat(Math.toIntExact(totalSize), greaterThan(regionSize));

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheBeforeUpload(vbcc, future);
            future.actionGet();

            StatelessSharedBlobCacheService sharedCacheService = fakeNode.sharedCacheService;

            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = sharedCacheService.getCacheFile(
                new FileCacheKey(vbcc.getShardId(), vbcc.getPrimaryTermAndGeneration().primaryTerm(), vbcc.getBlobName()),
                totalSize,
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );

            // Verify all regions are warmed
            int endingRegion = sharedCacheService.getEndingRegion(totalSize);
            for (int region = 0; region <= endingRegion; region++) {
                long regionStart = (long) region * regionSize;
                int regionLength = Math.toIntExact(Math.min(regionSize, totalSize - regionStart));
                ByteBuffer buffer = ByteBuffer.allocate(regionLength);
                assertTrue("region " + region + " should be cached", cacheFile.tryRead(buffer, regionStart));

                BytesStreamOutput output = new BytesStreamOutput();
                vbcc.getBytesByRange(regionStart, regionLength, output);

                buffer.flip();
                BytesReference bytesReference = BytesReference.fromByteBuffer(buffer);
                assertEquals("region " + region + " data mismatch", output.bytes(), bytesReference);
            }
        }
    }

    public void testUploadWarmingRespectsMaxPrewarmSizeSetting() throws IOException {
        var primaryTerm = 1;
        int maxPrewarmRegions = randomIntBetween(2, 4);

        // Test 1: maxPrewarmSize limits how many regions are warmed
        try (
            var fakeNode = createFakeNodeWithUploadPrewarmMaxSize(primaryTerm, ByteSizeValue.ofBytes((long) maxPrewarmRegions * 64 * 1024))
        ) {
            int regionSize = fakeNode.sharedCacheService.getRegionSize();
            long maxPrewarmSizeBytes = (long) maxPrewarmRegions * regionSize;

            var indexCommits = fakeNode.generateIndexCommits(between(60, 80));
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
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
            while (vbcc.getTotalSizeInBytes() <= maxPrewarmSizeBytes + regionSize) {
                indexCommits = fakeNode.generateIndexCommits(between(20, 40));
                for (StatelessCommitRef ref : indexCommits) {
                    assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
                }
            }
            vbcc.freeze();

            long totalSize = vbcc.getTotalSizeInBytes();
            int warmableEndRegion = fakeNode.sharedCacheService.getEndingRegion(maxPrewarmSizeBytes);
            int totalEndRegion = fakeNode.sharedCacheService.getEndingRegion(totalSize);
            assertThat("VBCC should span more regions than the prewarm limit", totalEndRegion, greaterThan(warmableEndRegion));

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheBeforeUpload(vbcc, future);
            future.actionGet();

            StatelessSharedBlobCacheService sharedCacheService = fakeNode.sharedCacheService;
            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = sharedCacheService.getCacheFile(
                new FileCacheKey(vbcc.getShardId(), vbcc.getPrimaryTermAndGeneration().primaryTerm(), vbcc.getBlobName()),
                totalSize,
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );

            // Regions within the prewarm limit should be warmed with correct data
            for (int region = 0; region <= warmableEndRegion; region++) {
                long regionStart = (long) region * regionSize;
                int regionLength = Math.toIntExact(Math.min(regionSize, totalSize - regionStart));
                ByteBuffer buffer = ByteBuffer.allocate(regionLength);
                assertTrue("region " + region + " should be cached", cacheFile.tryRead(buffer, regionStart));

                BytesStreamOutput output = new BytesStreamOutput();
                vbcc.getBytesByRange(regionStart, regionLength, output);
                buffer.flip();
                assertEquals("region " + region + " data mismatch", output.bytes(), BytesReference.fromByteBuffer(buffer));
            }

            // Regions beyond the prewarm limit should NOT be warmed
            for (int region = warmableEndRegion + 1; region <= totalEndRegion; region++) {
                long regionStart = (long) region * regionSize;
                int regionLength = Math.toIntExact(Math.min(regionSize, totalSize - regionStart));
                ByteBuffer buffer = ByteBuffer.allocate(regionLength);
                assertFalse("region " + region + " should NOT be cached", cacheFile.tryRead(buffer, regionStart));
            }
        }

        // Test 2: Everything is warmed when maxPrewarmSize exceeds the VBCC size
        try (var fakeNode = createFakeNodeWithUploadPrewarmMaxSize(primaryTerm, ByteSizeValue.ofMb(8))) {
            int regionSize = fakeNode.sharedCacheService.getRegionSize();

            var indexCommits = fakeNode.generateIndexCommits(between(60, 80));
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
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
            while (vbcc.getTotalSizeInBytes() <= regionSize) {
                indexCommits = fakeNode.generateIndexCommits(between(20, 40));
                for (StatelessCommitRef ref : indexCommits) {
                    assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
                }
            }
            vbcc.freeze();

            long totalSize = vbcc.getTotalSizeInBytes();
            int totalEndRegion = fakeNode.sharedCacheService.getEndingRegion(totalSize);
            assertThat(totalEndRegion, greaterThan(0));

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheBeforeUpload(vbcc, future);
            future.actionGet();

            StatelessSharedBlobCacheService sharedCacheService = fakeNode.sharedCacheService;
            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = sharedCacheService.getCacheFile(
                new FileCacheKey(vbcc.getShardId(), vbcc.getPrimaryTermAndGeneration().primaryTerm(), vbcc.getBlobName()),
                totalSize,
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );

            // ALL regions should be warmed with correct data
            for (int region = 0; region <= totalEndRegion; region++) {
                long regionStart = (long) region * regionSize;
                int regionLength = Math.toIntExact(Math.min(regionSize, totalSize - regionStart));
                ByteBuffer buffer = ByteBuffer.allocate(regionLength);
                assertTrue("region " + region + " should be cached", cacheFile.tryRead(buffer, regionStart));

                BytesStreamOutput output = new BytesStreamOutput();
                vbcc.getBytesByRange(regionStart, regionLength, output);
                buffer.flip();
                assertEquals("region " + region + " data mismatch", output.bytes(), BytesReference.fromByteBuffer(buffer));
            }
        }
    }

    public void testReadReferencedCompoundCommitsFromCacheAfterSearchShardWarming() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        // very small cache region and cache range sizes in order to verify independent cache prefetching calls
        // for the individual CC headers inside BCC blobs (we need to avoid that the first cache prefetch populates everything)
        long regionSizeInBytes = SharedBytes.PAGE_SIZE * randomLongBetween(1, 3);
        long rangeSizeInBytes = regionSizeInBytes + SharedBytes.PAGE_SIZE * randomFrom(0L, 1L, 2L);
        AtomicBoolean isObjectStoreAccessible = new AtomicBoolean(true);
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                recordingMeterRegistry
            ) {
                @Override
                protected Settings nodeSettings() {
                    Settings settings = super.nodeSettings();
                    return Settings.builder()
                        .put(settings)
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4))
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(rangeSizeInBytes))
                        .put(
                            SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(),
                            ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE)
                        )
                        .build();
                }

                @Override
                protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                    return new CacheBlobReaderService(
                        nodeSettings,
                        cacheService,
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
                            LongConsumer totalBytesReadFromObjectStore,
                            LongConsumer totalBytesReadFromIndexing,
                            BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                            Executor objectStoreFetchExecutor,
                            String fileName,
                            boolean speculativeFill
                        ) {
                            return new ObjectStoreCacheBlobReader(
                                blobContainer.apply(blob.primaryTerm()),
                                blob.blobName(),
                                cacheService.getRangeSize(),
                                objectStoreFetchExecutor
                            ) {
                                @Override
                                public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                                    if (isObjectStoreAccessible.get() == false) {
                                        listener.onFailure(new Exception("Unexpected invocation after cache population"));
                                    } else {
                                        super.getRangeInputStream(position, length, listener);
                                    }
                                }
                            };
                        }
                    };
                }
            }
        ) {
            int bccCount = randomIntBetween(1, 16);
            Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();
            VirtualBatchedCompoundCommit vbcc = null;
            for (int i = 0; i < bccCount; i++) {
                var indexCommits = fakeNode.generateIndexCommits(
                    randomIntBetween(1, 16),
                    randomBoolean(),
                    randomBoolean(),
                    generation -> {}
                );
                vbcc = new VirtualBatchedCompoundCommit(
                    fakeNode.shardId,
                    fakeNode.indexingStore.directory(),
                    "fake-node-id",
                    primaryTerm,
                    indexCommits.get(0).getGeneration(),
                    fileName -> uploadedBlobLocations.get(fileName),
                    ESTestCase::randomNonNegativeLong,
                    fakeNode.sharedCacheService.getRegionSize(),
                    randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
                );
                for (StatelessCommitRef ref : indexCommits) {
                    assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
                }
                vbcc.freeze();
                // upload vbcc
                var indexBlobContainer = fakeNode.getShardContainer();
                try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                    indexBlobContainer.writeBlobAtomic(
                        OperationPurpose.INDICES,
                        vbcc.getBlobName(),
                        vbccInputStream,
                        vbcc.getTotalSizeInBytes(),
                        true
                    );
                }
                uploadedBlobLocations.putAll(vbcc.lastCompoundCommit().commitFiles());
            }
            var lastCommit = vbcc.getFrozenBatchedCompoundCommit().lastCompoundCommit();
            fakeNode.searchDirectory.updateCommit(lastCommit);
            // test harness to be able to call `warmingService.warmSearchCacheOffline`
            var indexShard = mockIndexShard(fakeNode);
            PlainActionFuture<Void> refillCacheCompletionListener = new PlainActionFuture<>();
            fakeNode.warmingService.warmSearchCacheOffline(
                indexShard,
                lastCommit,
                fakeNode.searchDirectory,
                mock(WarmingRatioProvider.class),
                null,
                NO_RECOVERY_WAIT_TO_CANCEL,
                refillCacheCompletionListener
            );
            safeGet(refillCacheCompletionListener);
            // make the object store inaccessible
            isObjectStoreAccessible.set(false);
            // this read should be served up entirely from the cache
            PlainActionFuture<Void> readReferencedCommitsListener = new PlainActionFuture<>();
            ObjectStoreService.readReferencedCompoundCommitsUsingCache(
                lastCommit.commitFiles(),
                null,
                fakeNode.searchDirectory,
                randomFrom(IOContext.DEFAULT, BlobCacheIndexInput.WARMING),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                referencedCC -> {},
                (blobFile, bccSize) -> {},
                readReferencedCommitsListener
            );
            safeGet(readReferencedCommitsListener);
        }
    }

    public void testPrefetchRegionZeroOfReferencedBccBlobsBeforeHeaderReads() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        long regionSizeInBytes = ByteSizeValue.ofKb(256).getBytes();
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                recordingMeterRegistry
            ) {
                @Override
                protected Settings nodeSettings() {
                    Settings settings = super.nodeSettings();
                    return Settings.builder()
                        .put(settings)
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4))
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .put(
                            SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(),
                            ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE)
                        )
                        .build();
                }

                @Override
                protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                    StatelessSharedBlobCacheService cacheService,
                    ThreadPool threadPool,
                    TelemetryProvider telemetryProvider,
                    ClusterSettings clusterSettings,
                    WarmingRatioProvider warmingRatioProvider,
                    SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
                ) {
                    return new SharedBlobCacheWarmingService(
                        cacheService,
                        threadPool,
                        telemetryProvider(recordingMeterRegistry),
                        clusterSettings,
                        searchRecoveryTimeoutCalculationService
                    );
                }
            }
        ) {
            BatchedCompoundCommit latestBcc = uploadBccs(fakeNode, primaryTerm, randomIntBetween(2, 3));

            var lastCommit = latestBcc.lastCompoundCommit();
            final Set<BccBlob> lastCommitBlobFiles = new HashSet<>();
            for (Blob blob : lastCommit.getBlobs()) {
                // TODO(merge-blobs) Ignoring merge blobs here until the feature is fully supported
                if (blob instanceof BccBlob bccBlob) {
                    lastCommitBlobFiles.add(bccBlob);
                }
            }

            assertThat(lastCommitBlobFiles.toString(), lastCommitBlobFiles.size(), greaterThan(1));
            var directory = IndexBlobStoreCacheDirectory.unwrapDirectory(fakeNode.indexingDirectory);
            var indexShard = mockIndexShard(fakeNode);

            PlainActionFuture<Void> warmFuture = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheForBCCHeadersRead(indexShard, directory, lastCommitBlobFiles, warmFuture);
            safeGet(warmFuture);
            assertWarmingDurationMetricRecorded(
                recordingMeterRegistry,
                Map.of(
                    "es_primary_shard",
                    true,
                    "es_prewarming_type",
                    SharedBlobCacheWarmingService.Type.INDEXING_BCC_HEADER_PREWARM.name(),
                    SharedBlobCacheWarmingService.WARMING_TYPE_ATTRIBUTE_KEY,
                    "region0PreWarm"
                )
            );

            PlainActionFuture<Void> readReferencedCommitsListener = new PlainActionFuture<>();
            ObjectStoreService.readReferencedCompoundCommitsUsingCache(
                lastCommit.commitFiles(),
                latestBcc,
                directory,
                IOContext.DEFAULT,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                referencedCC -> {},
                (blobFile, bccSize) -> {},
                readReferencedCommitsListener
            );
            safeGet(readReferencedCommitsListener);

            // Ensure that all the referenced Commit headers can be read without cache misses
            assertThat(fakeNode.sharedCacheService.getStats().missCount(), equalTo(0L));
        }
    }

    public void testByteRangeWarmingForBCCAndVBCC() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        // very small cache region, cache range sizes, and vbcc get chunk size, in order to verify independent cache prefetching calls
        long regionSizeInBytes = SharedBytes.PAGE_SIZE * randomLongBetween(1, 3);
        long vbccGetSizeInBytes = SharedBytes.PAGE_SIZE * randomLongBetween(1, 3);
        long rangeSizeInBytes = regionSizeInBytes + SharedBytes.PAGE_SIZE * randomFrom(0L, 1L, 2L);
        final List<VirtualBatchedCompoundCommit> vbccs = new ArrayList<>();
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                new RecordingMeterRegistry()
            ) {
                @Override
                protected Settings nodeSettings() {
                    Settings settings = super.nodeSettings();
                    return Settings.builder()
                        .put(settings)
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4))
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(rangeSizeInBytes))
                        .put(
                            CacheBlobReaderService.TRANSPORT_BLOB_READER_CHUNK_SIZE_SETTING.getKey(),
                            ByteSizeValue.ofBytes(vbccGetSizeInBytes)
                        )
                        .put(
                            SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(),
                            ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE)
                        )
                        .build();
                }

                @Override
                protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                    return new CacheBlobReaderService(
                        nodeSettings,
                        cacheService,
                        client,
                        threadPool,
                        TestUtils.unmeteredFillCacheMemoryPressure(nodeSettings, threadPool)
                    ) {
                        @Override
                        protected CacheBlobReader getIndexingShardCacheBlobReader(
                            ShardId shardId,
                            PrimaryTermAndGeneration primaryTermAndGeneration,
                            String preferredNodeId
                        ) {
                            return new IndexingShardCacheBlobReader(
                                shardId,
                                primaryTermAndGeneration,
                                clusterService.localNode().getId(),
                                client,
                                TRANSPORT_BLOB_READER_CHUNK_SIZE_SETTING.get(nodeSettings),
                                threadPool
                            ) {
                                // we need to override this because the {@link TransportGetVirtualBatchedCompoundCommitChunkAction}
                                // communication between the search and the indexing nodes is not mocked in the {@link FakeStatelessNode}
                                @Override
                                public void getVirtualBatchedCompoundCommitChunk(
                                    final PrimaryTermAndGeneration virtualBccTermAndGen,
                                    final long offset,
                                    final int length,
                                    final String preferredNodeId,
                                    final ActionListener<ReleasableBytesReference> listener
                                ) {
                                    // we only expect the VBCC fetch for the second BCC, as the first one is served from the blobstore
                                    assertEquals(vbccs.get(1).getPrimaryTermAndGeneration(), virtualBccTermAndGen);
                                    int finalLength = Math.min(length, Math.toIntExact(vbccs.get(1).getTotalSizeInBytes() - offset));
                                    var bytesStreamOutput = new BytesStreamOutput(finalLength);
                                    threadPool.executor(StatelessThreadPools.GET_VIRTUAL_BATCHED_COMPOUND_COMMIT_CHUNK_THREAD_POOL)
                                        .execute(() -> {
                                            ActionListener.run(listener, l -> {
                                                vbccs.get(1).getBytesByRange(offset, finalLength, bytesStreamOutput);
                                                l.onResponse(
                                                    new ReleasableBytesReference(bytesStreamOutput.bytes(), bytesStreamOutput::close)
                                                );
                                            });
                                        });
                                }
                            };
                        }
                    };
                }
            }
        ) {
            Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();
            // 2 BCCs (only the first one is uploaded)
            for (int i = 0; i < 2; i++) {
                var indexCommits = fakeNode.generateIndexCommits(randomIntBetween(1, 10), false);
                VirtualBatchedCompoundCommit vbcc = new VirtualBatchedCompoundCommit(
                    fakeNode.shardId,
                    fakeNode.indexingStore.directory(),
                    "fake-node-id",
                    primaryTerm,
                    indexCommits.get(0).getGeneration(),
                    fileName -> uploadedBlobLocations.get(fileName),
                    ESTestCase::randomNonNegativeLong,
                    fakeNode.sharedCacheService.getRegionSize(),
                    randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
                );
                do {
                    appendCommitsToVbcc(vbcc, fakeNode.searchDirectory, indexCommits);
                    // warming is not concerned with region 0, so we need BCCs larger than 1 region for this test
                    if (vbcc.getTotalSizeInBytes() > regionSizeInBytes) {
                        break;
                    }
                    indexCommits = fakeNode.generateIndexCommits(randomIntBetween(1, 10), false);
                } while (true);
                vbcc.freeze();
                vbccs.add(vbcc);
                // upload the first vbcc only
                if (i == 0) {
                    var indexBlobContainer = fakeNode.getShardContainer();
                    try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                        indexBlobContainer.writeBlobAtomic(
                            OperationPurpose.INDICES,
                            vbcc.getBlobName(),
                            vbccInputStream,
                            vbcc.getTotalSizeInBytes(),
                            true
                        );
                    }
                    BlobStoreCacheDirectoryTestUtils.updateLatestUploadedBcc(fakeNode.searchDirectory, vbcc.primaryTermAndGeneration());
                    BlobStoreCacheDirectoryTestUtils.updateLatestCommitInfo(
                        fakeNode.searchDirectory,
                        vbcc.lastCompoundCommit().primaryTermAndGeneration(),
                        fakeNode.clusterService.localNode().getId()
                    );
                    uploadedBlobLocations.putAll(vbcc.lastCompoundCommit().commitFiles());
                }
            }
            final var indexShard = mockSearchShard(fakeNode);

            for (var vbcc : vbccs) {
                // make sure cache is clean
                fakeNode.sharedCacheService.forceEvict(ignore -> true);
                // random offset to warm up to (exclusive), must be beyond the first region and should not exceed the total vbcc length
                var endOffset = randomLongBetween(regionSizeInBytes + 1, vbcc.getTotalSizeInBytes());
                // warm the range after the first region and the offset
                PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
                // warm up to the endOffset (exclusive)
                fakeNode.warmingService.warmBlobOffsets(
                    indexShard,
                    fakeNode.searchDirectory,
                    Map.of(
                        new BccBlob(vbcc.getBlobName(), vbcc.getPrimaryTermAndGeneration()),
                        SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(endOffset, vbcc.getTotalSizeInBytes())
                    ),
                    NO_RECOVERY_WAIT_TO_CANCEL,
                    warmListener
                );
                safeGet(warmListener);
                List<ByteRange> testRanges = randomList(16, 16, () -> {
                    long start = randomLongBetween(regionSizeInBytes, endOffset - 1);
                    // end is exclusive for byte ranges
                    long end = randomLongBetween(start + 1, endOffset);
                    return ByteRange.of(start, end);
                });
                ByteBuffer tempBuffer = ByteBuffer.allocate((int) regionSizeInBytes);
                for (var testRange : testRanges) {
                    SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = fakeNode.sharedCacheService.getCacheFile(
                        new FileCacheKey(indexShard.shardId(), primaryTerm, vbcc.getBlobName()),
                        vbcc.getTotalSizeInBytes(),
                        new SharedBlobCacheService.CacheMissHandler() {
                            @Override
                            public Releasable record(long bytes) {
                                throw new AssertionError("this should not happen, this represents a test failure");
                            }

                            @Override
                            public SharedBlobCacheService.CacheMissHandler copy() {
                                return this;
                            }
                        },
                        randomRegionTimestampMillis()
                    );
                    // this read should be served up from the warmed cache
                    var read = cacheFile.populateAndRead(
                        testRange,
                        testRange,
                        (SharedBlobCacheService.RangeAvailableHandler) (channel, channelPos, relativePos, length) -> {
                            // assert that what's read from the cache matches the vbcc contents
                            tempBuffer.clear();
                            tempBuffer.limit(length);
                            channel.read(tempBuffer, channelPos);
                            tempBuffer.flip();
                            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload((int) testRange.start() + relativePos, length)) {
                                byte[] vbccBytes = vbccInputStream.readAllBytes();
                                var vbccBuffer = ByteBuffer.wrap(vbccBytes);
                                var compare = vbccBuffer.compareTo(tempBuffer);
                                assertThat(compare, equalTo(0));
                            }
                            return length;
                        },
                        (SharedBlobCacheService.RangeMissingHandler) (
                            channel,
                            channelPos,
                            streamFactory,
                            relativePos,
                            length,
                            progressUpdater,
                            completionListener) -> {
                            throw new AssertionError("this should not happen, this represents a test failure");
                        },
                        "_na_"
                    );
                    assertThat((long) read, equalTo(testRange.end() - testRange.start()));
                }
            }
        }
    }

    public void testWarmByteRangeIsThrottled() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        // pick small cache geometry so a single vbcc spans many regions, producing many populate tasks for the throttle to coordinate
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long rangeSizeInBytes = regionSizeInBytes;

        final AtomicInteger inFlightReads = new AtomicInteger();
        final AtomicInteger maxConcurrentReads = new AtomicInteger();
        final AtomicInteger totalReads = new AtomicInteger();
        final SetOnce<String> trackedBlobName = new SetOnce<>();

        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(rangeSizeInBytes))
                    // ratio 0.0 → throttle limit clamped to 1, so at most one populate task can read at a time
                    .put(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING.getKey(), 0.0)
                    .put(
                        SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(),
                        ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE)
                    )
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length) throws IOException {
                        if (blobName.equals(trackedBlobName.get()) == false) {
                            return super.readBlob(purpose, blobName, position, length);
                        }
                        int n = inFlightReads.incrementAndGet();
                        maxConcurrentReads.accumulateAndGet(n, Math::max);
                        totalReads.incrementAndGet();
                        // brief delay so concurrent reads, if allowed, can overlap and be observed
                        safeSleep(20);
                        InputStream delegate;
                        try {
                            delegate = super.readBlob(purpose, blobName, position, length);
                        } catch (RuntimeException | IOException e) {
                            inFlightReads.decrementAndGet();
                            throw e;
                        }
                        return new FilterInputStream(delegate) {
                            private final AtomicBoolean closed = new AtomicBoolean();

                            @Override
                            public void close() throws IOException {
                                if (closed.compareAndSet(false, true)) {
                                    try {
                                        super.close();
                                    } finally {
                                        inFlightReads.decrementAndGet();
                                    }
                                }
                            }
                        };
                    }
                };
            }
        }) {
            // build a vbcc that spans many regions so the byte-range fetch produces multiple populate tasks
            Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();
            var indexCommits = fakeNode.generateIndexCommits(randomIntBetween(8, 16), false);
            VirtualBatchedCompoundCommit vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                fileName -> uploadedBlobLocations.get(fileName),
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            do {
                appendCommitsToVbcc(vbcc, fakeNode.searchDirectory, indexCommits);
                if (vbcc.getTotalSizeInBytes() > regionSizeInBytes * 8L) {
                    break;
                }
                indexCommits = fakeNode.generateIndexCommits(randomIntBetween(8, 16), false);
            } while (true);
            vbcc.freeze();

            // upload the vbcc to the blob store so warming reads from it
            var indexBlobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                indexBlobContainer.writeBlobAtomic(
                    OperationPurpose.INDICES,
                    vbcc.getBlobName(),
                    vbccInputStream,
                    vbcc.getTotalSizeInBytes(),
                    true
                );
            }
            BlobStoreCacheDirectoryTestUtils.updateLatestUploadedBcc(fakeNode.searchDirectory, vbcc.primaryTermAndGeneration());
            BlobStoreCacheDirectoryTestUtils.updateLatestCommitInfo(
                fakeNode.searchDirectory,
                vbcc.lastCompoundCommit().primaryTermAndGeneration(),
                fakeNode.clusterService.localNode().getId()
            );
            uploadedBlobLocations.putAll(vbcc.lastCompoundCommit().commitFiles());

            // start counting reads only for the vbcc blob, after upload, to avoid noise from setup
            trackedBlobName.set(vbcc.getBlobName());

            final var indexShard = mockSearchShard(fakeNode);

            BccBlob bccBlob = new BccBlob(vbcc.getBlobName(), vbcc.getPrimaryTermAndGeneration());
            PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
            fakeNode.warmingService.warmBlobOffsets(
                indexShard,
                fakeNode.searchDirectory,
                Map.of(
                    bccBlob,
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(vbcc.getTotalSizeInBytes(), vbcc.getTotalSizeInBytes())
                ),
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmListener
            );
            safeGet(warmListener);

            // throttle limit is clamped to 1, so we should never see more than one fetch from the blob store at a time
            assertThat(maxConcurrentReads.get(), lessThanOrEqualTo(1));
            // sanity: the warming actually exercised the path enough to make the upper bound meaningful
            assertThat(totalReads.get(), greaterThan(1));
            assertThat(inFlightReads.get(), equalTo(0));
        }
    }

    /**
     * Verifies that {@link SharedBlobCacheWarmingService.AbstractWarmer.WarmSearchBlobByteRangeTask} ensures fair interleaving of
     * page reads across concurrently warmed files, both with and without warming the early regions first.
     * <p>
     * Without warming the early regions first, the per-file {@link org.elasticsearch.common.util.concurrent.ThrottledTaskRunner}
     * provides the fairness: without it, all pages of the first file would flood the central queue before any page of
     * the second file could enter, causing the second file's early regions to miss the warming timeout. With the
     * per-file runner (limit 1), the central queue interleaves pages from both files so each file gets its early
     * regions cached promptly.
     */
    public void testWarmByteRangePerFileFairness() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long rangeSizeInBytes = regionSizeInBytes;

        // Blob names for the two files we will warm concurrently.
        final long generationA = 1L;
        final long generationB = 2L;
        final String blobNameA = BccBlob.blobNameFromGeneration(generationA);
        final String blobNameB = BccBlob.blobNameFromGeneration(generationB);

        // Track blob-store reads in arrival order (reads are serialised by the central throttle, so no lock needed,
        // but CopyOnWriteArrayList avoids any visibility concern with the assertion thread).
        final List<String> readOrder = Collections.synchronizedList(new ArrayList<>());

        // Each outer WarmSearchBlobByteRangeTask counts down once after its fetchRange() call returns, i.e. after it has
        // submitted the first page of its file to the central queue. readBlob() awaits this latch before returning
        // so that B's first task is guaranteed to be in the central queue before A's first read completes.
        final CountDownLatch outerTasksDone = new CountDownLatch(2);
        // Both with and without warming the early regions first the files must interleave: with the per-file runner when disabled,
        // and with the order of the offsets of the regions when enabled
        final boolean earlyRegionsFirst = randomBoolean();

        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(
                        SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING.getKey(),
                        earlyRegionsFirst
                    )
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(8))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(rangeSizeInBytes))
                    // ratio 0.0 → central throttle limit clamped to 1 (serial reads), making the interleaving order deterministic
                    .put(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING.getKey(), 0.0)
                    .put(
                        SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(),
                        ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE)
                    )
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length) throws IOException {
                        if (blobName.equals(blobNameA) || blobName.equals(blobNameB)) {
                            readOrder.add(blobName);
                            // Block until both files' outer tasks have returned from fetchRange(), guaranteeing that
                            // the second file's first page task is already in the central queue when this read
                            // completes. After the first read the latch is at 0 and subsequent awaits return
                            // immediately.
                            safeAwait(outerTasksDone);
                        }
                        return super.readBlob(purpose, blobName, position, length);
                    }
                };
            }

            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider,
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                ) {
                    @Override
                    protected void scheduleWarmingTask(AbstractWarmingTask warmTask) {
                        // Wrap the task so that after its onResponse() returns (i.e. after fetchRange() has
                        // submitted the file's first page to the central queue) the latch counts down.
                        super.scheduleWarmingTask(new AbstractWarmingTask(warmTask.type, warmTask.position) {
                            @Override
                            public void onResponse(Releasable releasable) {
                                warmTask.onResponse(releasable);
                                outerTasksDone.countDown();
                            }

                            @Override
                            public void onFailure(Exception e) {
                                warmTask.onFailure(e);
                            }
                        });
                    }
                };
            }
        }) {
            // Write two raw blobs of identical content; each spans several cache regions.
            int regionsPerFile = 5;
            long blobSize = (long) regionsPerFile * regionSizeInBytes;
            byte[] data = new byte[Math.toIntExact(blobSize)];
            random().nextBytes(data);

            var shardContainer = fakeNode.getShardContainer();
            shardContainer.writeBlobAtomic(OperationPurpose.INDICES, blobNameA, new ByteArrayInputStream(data), blobSize, true);
            shardContainer.writeBlobAtomic(OperationPurpose.INDICES, blobNameB, new ByteArrayInputStream(data), blobSize, true);

            // Mark both blobs as uploaded so the cache-blob-reader routes reads through the object store.
            var latestTermAndGen = new PrimaryTermAndGeneration(primaryTerm, generationB);
            BlobStoreCacheDirectoryTestUtils.updateLatestUploadedBcc(fakeNode.searchDirectory, latestTermAndGen);

            var blobFileA = new BccBlob(blobNameA, new PrimaryTermAndGeneration(primaryTerm, generationA));
            var blobFileB = new BccBlob(blobNameB, new PrimaryTermAndGeneration(primaryTerm, generationB));

            final var indexShard = mockSearchShard(fakeNode);

            PlainActionFuture<Void> warmFuture = new PlainActionFuture<>();
            fakeNode.warmingService.warmBlobOffsets(
                indexShard,
                fakeNode.searchDirectory,
                Map.of(
                    blobFileA,
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(blobSize, blobSize),
                    blobFileB,
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(blobSize, blobSize)
                ),
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmFuture
            );
            safeGet(warmFuture);

            // Both blobs must have been read.
            assertThat("expected reads from blob A", readOrder.contains(blobNameA), is(true));
            assertThat("expected reads from blob B", readOrder.contains(blobNameB), is(true));

            // With the per-file runner, or with the ordered runner when warming the early regions first, reads from the two files
            // interleave: each file's first region must be read before the other file's last region. Without them the central queue
            // drains all of A's pages before any of B's, so firstB >= lastA and these assertions would fail.
            int firstA = readOrder.indexOf(blobNameA);
            int firstB = readOrder.indexOf(blobNameB);
            int lastA = readOrder.lastIndexOf(blobNameA);
            int lastB = readOrder.lastIndexOf(blobNameB);
            assertThat(
                "reads must interleave (earlyRegionsFirst="
                    + earlyRegionsFirst
                    + "): first read of B before last read of A; readOrder="
                    + readOrder,
                firstB,
                lessThan(lastA)
            );
            assertThat(
                "reads must interleave (earlyRegionsFirst="
                    + earlyRegionsFirst
                    + "): first read of A before last read of B; readOrder="
                    + readOrder,
                firstA,
                lessThan(lastB)
            );
        }
    }

    /// The region 0 of a later recovery is read before the region 1 of an earlier one, rather than after all of its regions.
    public void testRegion0OfLaterRecoveryIsReadBeforeRegion1OfEarlierRecovery() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long blobSize = 4 * regionSizeInBytes;
        final String earlierBlob = BccBlob.blobNameFromGeneration(1);
        final String laterBlob = BccBlob.blobNameFromGeneration(2);
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        final var reads = Collections.synchronizedList(new ArrayList<String>());
        final var earlierRegion0ReadStarted = new CountDownLatch(1);
        final var releaseEarlierRegion0Read = new CountDownLatch(1);

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                earlyRegionsFirstOneRegionAtATimeSettings(),
                capturedTasks,
                (name, position) -> {
                    reads.add(name + "@" + position);
                    if (name.equals(earlierBlob) && position == 0) {
                        earlierRegion0ReadStarted.countDown();
                        safeAwait(releaseEarlierRegion0Read);
                    }
                }
            )
        ) {
            try {
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 1, blobSize);
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 2, blobSize);
                final var indexShard = mockSearchShard(fakeNode);

                final var earlierFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 1, blobSize);
                capturedTasks.remove().onResponse(() -> {});
                safeAwait(earlierRegion0ReadStarted);

                // the earlier region 0 holds the only slot, so the regions of both blobs are queued when it is released
                final var laterFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 2, blobSize);
                capturedTasks.remove().onResponse(() -> {});
                releaseEarlierRegion0Read.countDown();
                safeGet(earlierFuture);
                safeGet(laterFuture);

                final int laterRegion0 = reads.indexOf(laterBlob + "@0");
                final int earlierRegion1 = reads.indexOf(earlierBlob + "@" + regionSizeInBytes);
                assertThat("later region 0 was not read; reads=" + reads, laterRegion0, greaterThanOrEqualTo(0));
                assertThat("earlier region 1 must be read after later region 0; reads=" + reads, earlierRegion1, greaterThan(laterRegion0));
            } finally {
                releaseEarlierRegion0Read.countDown();
            }
        }
    }

    /**
     * While the reads of a blob are blocked, the task that warms its byte range has released its slot only if the early regions are warmed
     * first, so that the blobs of newer recoveries do not wait for a slot behind the blobs that are being warmed. Otherwise it holds the
     * slot until the whole range is warmed. In both cases the slot is released once the warming is done.
     */
    public void testWarmByteRangeTaskSlotWhileReadsAreBlocked() throws Exception {
        final boolean earlyRegionsFirst = randomBoolean();
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long generation = 1L;
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        // the reads are blocked until the test has checked whether the slot was released
        final var readsMayProceed = new CountDownLatch(1);

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                earlyRegionsFirstSetting(earlyRegionsFirst),
                capturedTasks,
                (name, position) -> safeAwait(readsMayProceed)
            )
        ) {
            try {
                final long blobSize = 5 * regionSizeInBytes;
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, generation, blobSize);
                final var warmFuture = requestWarmingOfWholeBccBlob(fakeNode, mockSearchShard(fakeNode), primaryTerm, generation, blobSize);

                final var slotReleased = new CountDownLatch(1);
                capturedTasks.remove().onResponse(slotReleased::countDown);

                assertThat("the warming is not done while the reads are blocked", warmFuture.isDone(), is(false));
                assertThat(
                    earlyRegionsFirst
                        ? "the slot must be released once the fetches are submitted"
                        : "the slot must be held until the whole range is warmed",
                    slotReleased.getCount() == 0,
                    equalTo(earlyRegionsFirst)
                );

                readsMayProceed.countDown();
                safeGet(warmFuture);
                // the slot is released after the listener of the task is completed, so wait for it
                safeAwait(slotReleased);
            } finally {
                // release the blocked reads even if an assertion above failed, so that closing the node does not wait on stuck fetch
                // threads and bury the original failure under latch timeouts or interrupted reads
                readsMayProceed.countDown();
            }
        }
    }

    /**
     * When the early regions are warmed first (queue ordered by blobOffset), a blob that got its slot is counted as running until
     * it is warmed, even if its regions wait in the ordered runner, while the metrics of the ordered runner only count the regions that
     * are being fetched as running, and the regions that wait for their turn as queued.
     */
    public void testOrderedRunnerMetricsWhenWarmingEarlyRegionsFirst() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long blobSize = 3 * regionSizeInBytes;
        final String firstBlob = BccBlob.blobNameFromGeneration(1);
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        final var meterRegistry = new RecordingMeterRegistry();
        final String thirdBlob = BccBlob.blobNameFromGeneration(3);
        final var firstBlobRegion0ReadStarted = new CountDownLatch(1);
        final var releaseFirstBlobRegion0Read = new CountDownLatch(1);
        final var thirdBlobReadStarted = new CountDownLatch(1);
        final var releaseThirdBlobRead = new CountDownLatch(1);

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                // the ordered runner fetches one region at a time, so the regions of the second blob wait behind the first blob
                earlyRegionsFirstOneRegionAtATimeSettings(),
                capturedTasks,
                (name, position) -> {
                    if (name.equals(firstBlob) && position == 0) {
                        firstBlobRegion0ReadStarted.countDown();
                        safeAwait(releaseFirstBlobRegion0Read);
                    } else if (name.equals(thirdBlob)) {
                        thirdBlobReadStarted.countDown();
                        safeAwait(releaseThirdBlobRead);
                    }
                },
                meterRegistry
            )
        ) {
            try {
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 1, blobSize);
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 2, blobSize);
                final var indexShard = mockSearchShard(fakeNode);

                final var firstFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 1, blobSize);
                final var secondFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 2, blobSize);
                assertThat(enqueuedBlobs(meterRegistry), equalTo(2L));
                assertThat(runningBlobs(meterRegistry), equalTo(0L));
                assertThat(runningRegions(meterRegistry), equalTo(0L));
                assertThat(queuedRegions(meterRegistry), equalTo(0L));

                // the first blob gets its slot, and its first region is being read, which holds the only slot of the ordered runner, while
                // its other 2 regions wait
                capturedTasks.remove().onResponse(() -> {});
                safeAwait(firstBlobRegion0ReadStarted);
                assertThat(enqueuedBlobs(meterRegistry), equalTo(1L));
                assertThat(runningBlobs(meterRegistry), equalTo(1L));
                assertThat(runningRegions(meterRegistry), equalTo(1L));
                assertThat(queuedRegions(meterRegistry), equalTo(2L));

                // the second blob gets its slot and submits its 3 regions, but none of them can be fetched yet: the blob is running, but
                // none of its regions is
                capturedTasks.remove().onResponse(() -> {});
                assertThat(enqueuedBlobs(meterRegistry), equalTo(0L));
                assertThat(runningBlobs(meterRegistry), equalTo(2L));
                assertThat(runningRegions(meterRegistry), equalTo(1L));
                assertThat(queuedRegions(meterRegistry), equalTo(5L));

                releaseFirstBlobRegion0Read.countDown();
                safeGet(firstFuture);
                safeGet(secondFuture);
                // the blob metrics are updated before the listeners are completed, so they are already back to zero
                assertThat(enqueuedBlobs(meterRegistry), equalTo(0L));
                assertThat(runningBlobs(meterRegistry), equalTo(0L));
                assertThat(queuedRegions(meterRegistry), equalTo(0L));
                assertThat(
                    measurementsTotal(
                        meterRegistry,
                        InstrumentType.LONG_COUNTER,
                        SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_DONE_TOTAL_METRIC
                    ),
                    equalTo(2L)
                );

                // The slot of a region is released after the listener of its blob is completed, so the slots of the last regions of the
                // blobs above may not be released yet. As the ordered runner fetches one region at a time, the only region of a third blob
                // is read once they are, and then it is the only running region.
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 3, regionSizeInBytes);
                final var thirdFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 3, regionSizeInBytes);
                capturedTasks.remove().onResponse(() -> {});
                safeAwait(thirdBlobReadStarted);
                assertThat(runningRegions(meterRegistry), equalTo(1L));
                assertThat(queuedRegions(meterRegistry), equalTo(0L));
                releaseThirdBlobRead.countDown();
                safeGet(thirdFuture);
                assertThat(enqueuedBlobs(meterRegistry), equalTo(0L));
                assertThat(runningBlobs(meterRegistry), equalTo(0L));
                assertThat(queuedRegions(meterRegistry), equalTo(0L));
                // the slot of the last region is released after the listener of its blob is completed, so it may not be released yet
                assertBusy(() -> assertThat(runningRegions(meterRegistry), equalTo(0L)));
                assertThat(
                    meterRegistry.getRecorder()
                        .getMeasurements(
                            InstrumentType.LONG_HISTOGRAM,
                            "es.throttled_task_runner.warm_byte_range_ordered.tasks.queue.latency.histogram"
                        ),
                    not(empty())
                );
            } finally {
                releaseFirstBlobRegion0Read.countDown();
                releaseThirdBlobRead.countDown();
            }
        }
    }

    /**
     * The regions that are still waiting in the ordered runner when the store closes are not fetched, but they still leave the runner,
     * so the runner is drained, and the blobs are still counted as done.
     */
    public void testRegionsAreNotFetchedWhenStoreClosesWhileTheyWaitInOrderedRunner() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long blobSize = 3 * regionSizeInBytes;
        final String firstBlob = BccBlob.blobNameFromGeneration(1);
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        final var meterRegistry = new RecordingMeterRegistry();
        final var reads = Collections.synchronizedList(new ArrayList<String>());
        final var firstBlobRegion0ReadStarted = new CountDownLatch(1);
        final var releaseFirstBlobRegion0Read = new CountDownLatch(1);

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                // the ordered runner fetches one region at a time, so all the other regions wait behind the region 0 of the first blob
                earlyRegionsFirstOneRegionAtATimeSettings(),
                capturedTasks,
                (name, position) -> {
                    reads.add(name + "@" + position);
                    if (name.equals(firstBlob) && position == 0) {
                        firstBlobRegion0ReadStarted.countDown();
                        safeAwait(releaseFirstBlobRegion0Read);
                    }
                },
                meterRegistry
            )
        ) {
            try {
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 1, blobSize);
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 2, blobSize);
                final var indexShard = mockSearchShard(fakeNode);

                final var firstFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 1, blobSize);
                final var secondFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 2, blobSize);
                capturedTasks.remove().onResponse(() -> {});
                safeAwait(firstBlobRegion0ReadStarted);
                // the second blob is not cancelled yet when it gets its slot, so its regions are queued
                capturedTasks.remove().onResponse(() -> {});
                assertThat(runningBlobs(meterRegistry), equalTo(2L));
                assertThat(runningRegions(meterRegistry), equalTo(1L));
                assertThat(queuedRegions(meterRegistry), equalTo(5L));

                // when the queued regions leave the runner they are cancelled
                fakeNode.searchStore.close();
                releaseFirstBlobRegion0Read.countDown();
                safeGet(firstFuture);
                safeGet(secondFuture);

                assertThat("only the region that was being fetched when the store closed is read", reads, contains(firstBlob + "@0"));
                assertThat(runningBlobs(meterRegistry), equalTo(0L));
                assertThat(queuedRegions(meterRegistry), equalTo(0L));
                assertThat(
                    measurementsTotal(
                        meterRegistry,
                        InstrumentType.LONG_COUNTER,
                        SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_DONE_TOTAL_METRIC
                    ),
                    equalTo(2L)
                );
                assertBusy(() -> assertThat(runningRegions(meterRegistry), equalTo(0L)));
            } finally {
                releaseFirstBlobRegion0Read.countDown();
            }
        }
    }

    private static long enqueuedBlobs(RecordingMeterRegistry meterRegistry) {
        return measurementsTotal(
            meterRegistry,
            InstrumentType.LONG_UP_DOWN_COUNTER,
            SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC
        );
    }

    /// The number of regions being fetched, as reported by the metrics of the ordered runner of the fetches of the regions
    private static long runningRegions(RecordingMeterRegistry meterRegistry) {
        return orderedRunnerGauge(meterRegistry, "running.current");
    }

    /// The number of regions waiting for their turn to be fetched, as reported by the metrics of the ordered runner of the fetches of the
    /// regions
    private static long queuedRegions(RecordingMeterRegistry meterRegistry) {
        return orderedRunnerGauge(meterRegistry, "queue.size");
    }

    private static long orderedRunnerGauge(RecordingMeterRegistry meterRegistry, String name) {
        // the gauges are async, so they only record a measurement when they are collected, and every collection records a new one. The
        // recorder is not reset, as that would also reset the measurements of the counters of the blobs.
        meterRegistry.getRecorder().collect();
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, "es.throttled_task_runner.warm_byte_range_ordered.tasks." + name)
            .getLast()
            .getLong();
    }

    private static long runningBlobs(RecordingMeterRegistry meterRegistry) {
        return measurementsTotal(
            meterRegistry,
            InstrumentType.LONG_UP_DOWN_COUNTER,
            SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_RUNNING_CURRENT_METRIC
        );
    }

    public void testWarmByteRangeTaskFailureFailsWarmingAndReleasesItsSlot() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long blobSize = 3 * regionSizeInBytes;
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        final var failure = new IOException("simulated blob read failure");

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                earlyRegionsFirstSetting(randomBoolean()),
                capturedTasks,
                (name, position) -> {
                    throw failure;
                }
            )
        ) {
            writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 1, blobSize);
            final var warmFuture = requestWarmingOfWholeBccBlob(fakeNode, mockSearchShard(fakeNode), primaryTerm, 1, blobSize);

            final var slotReleased = new CountDownLatch(1);
            capturedTasks.remove().onResponse(slotReleased::countDown);

            assertThat(causedBy(expectThrows(AssertionError.class, () -> safeGet(warmFuture)), failure), is(true));
            safeAwait(slotReleased);
        }
    }

    /**
     * An allocated cache region cannot be evicted until it is fetched. When the early regions are warmed first, the work of the
     * regions waits in the ordered runner before the regions are allocated, so a blob with more regions than the cache has is warmed
     * without failing with "no free region found": the regions that are done are evicted to make room for the next ones.
     */
    public void testWarmingEarlyRegionsFirstOfBlobWithMoreRegionsThanTheCacheHas() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final int cacheRegions = 4;
        final long generation = 1L;
        final String blobName = BccBlob.blobNameFromGeneration(generation);

        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING.getKey(), true)
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(cacheRegions * regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    // ratio 0.0 → the ordered runner allows one region at a time
                    .put(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING.getKey(), 0.0)
                    .build();
            }
        }) {
            final long blobSize = 3L * cacheRegions * regionSizeInBytes;
            writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, generation, blobSize);

            final var indexShard = mockSearchShard(fakeNode);

            final PlainActionFuture<Void> warmFuture = new PlainActionFuture<>();
            fakeNode.warmingService.warmBlobOffsets(
                indexShard,
                fakeNode.searchDirectory,
                Map.of(
                    new BccBlob(blobName, new PrimaryTermAndGeneration(primaryTerm, generation)),
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(blobSize, blobSize)
                ),
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmFuture
            );
            // fails with "no free region found" if all the regions of the blob are allocated at once
            safeGet(warmFuture);
        }
    }

    /// Regions still queued in the ordered runner when the recovery is cancelled are skipped rather than fetched.
    public void testRegionsQueuedInTheOrderedRunnerAreNotFetchedOnceCancelled() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long blobSize = 5 * regionSizeInBytes;
        final String blobName = BccBlob.blobNameFromGeneration(1);
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        final var reads = Collections.synchronizedList(new ArrayList<String>());
        final var region0ReadStarted = new CountDownLatch(1);
        final var releaseRegion0Read = new CountDownLatch(1);

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                earlyRegionsFirstOneRegionAtATimeSettings(),
                capturedTasks,
                (name, position) -> {
                    reads.add(name + "@" + position);
                    if (position == 0) {
                        region0ReadStarted.countDown();
                        safeAwait(releaseRegion0Read);
                    }
                }
            )
        ) {
            try {
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 1, blobSize);
                // mocked because a real shard would need a full recovery in flight to accept a cancellation request
                final var indexShard = mockSearchShard(fakeNode);
                final var recoveryCancelled = new AtomicBoolean();

                final var warmFuture = requestWarmingOfWholeBccBlob(fakeNode, indexShard, primaryTerm, 1, blobSize, recoveryCancelled::get);
                capturedTasks.remove().onResponse(() -> {});
                safeAwait(region0ReadStarted);

                recoveryCancelled.set(true);
                releaseRegion0Read.countDown();

                safeGet(warmFuture);
                assertThat(reads, equalTo(List.of(blobName + "@0")));
            } finally {
                releaseRegion0Read.countDown();
            }
        }
    }

    /// Checks that cancelling a recovery that waits on warming stops that warming, with the real wiring: the test only calls
    /// [SharedBlobCacheWarmingService#warmCacheForSearchShardRecovery], which starts the warming and registers the recovery's wait on it.
    ///
    /// The cancellation is delivered the way `IndexShard#requestRecoveryCancellation` does: the flag is set, then
    /// [SharedBlobCacheWarmingService#onRecoveryCancellationRequested] runs. After it the recovery resumes at once, and the warming reads
    /// nothing more from the object store: of the offline warming only the region read that was already running completes. The wait is
    /// recorded as `RECOVERY_CANCELLED`.
    ///
    /// The test fails if `warmCacheForSearchShardRecovery` gives the warming a different "recovery cancelled" signal than the one that
    /// the wait sets.
    public void testWarmCacheForSearchShardRecoveryStopsWarmingWhenCancellationIsRequested() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long blobSize = 5 * regionSizeInBytes;
        final var bccBlob = new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(primaryTerm, 1));
        final var capturedTasks = new LinkedBlockingQueue<AbstractWarmingTask>();
        final var reads = Collections.synchronizedList(new ArrayList<String>());
        final var region0ReadStarted = new CountDownLatch(1);
        final var releaseRegion0Read = new CountDownLatch(1);
        final var meterRegistry = new RecordingMeterRegistry();

        try (
            var fakeNode = newCapturingWarmingNode(
                primaryTerm,
                regionSizeInBytes,
                earlyRegionsFirstOneRegionAtATimeSettings(),
                capturedTasks,
                (name, position) -> {
                    reads.add(name + "@" + position);
                    if (position == 0) {
                        region0ReadStarted.countDown();
                        safeAwait(releaseRegion0Read);
                    }
                },
                meterRegistry
            )
        ) {
            try {
                writeRandomBccBlobAndMarkUploaded(fakeNode, primaryTerm, 1, blobSize);
                // another search copy of the shard is active, so the recovery waits on the warming
                final var state = clusterStateInitializingSearchReplicaWithActivePeer("idx");
                // mocked because a real shard would need a full recovery in flight to accept a cancellation request
                final var indexShard = SearchRecoveryWarmingTestUtils.mockIndexShard(
                    initializingSearchReplica(state, new ShardId("idx", IndexMetadata.INDEX_UUID_NA_VALUE, 0))
                );
                when(indexShard.store()).thenReturn(fakeNode.searchStore);
                when(indexShard.state()).thenReturn(IndexShardState.RECOVERING);
                final var commit = TestUtils.getCommitWithInternalFilesReplicatedRanges(
                    fakeNode.shardId,
                    bccBlob,
                    fakeNode.node.getEphemeralId(),
                    0,
                    fakeNode.sharedCacheService.getRegionSize()
                );

                final var shardOpenReady = new PlainActionFuture<Void>();
                final var recoveryResumed = new PlainActionFuture<Void>();
                fakeNode.warmingService.warmCacheForSearchShardRecovery(
                    () -> state,
                    indexShard,
                    commit,
                    fakeNode.searchDirectory,
                    mock(WarmingRatioProvider.class),
                    Map.of(bccBlob, SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(blobSize, blobSize)),
                    SourceShardWarmingInfo.NOT_REQUESTED,
                    shardOpenReady,
                    recoveryResumed
                );
                assertFalse("the recovery must wait on the warming", recoveryResumed.isDone());

                // Let the offline warming start, and hold its first region read: the regions behind it are queued.
                final var offlineWarmingTask = capturedTasks.stream()
                    .filter(SharedBlobCacheWarmingService.AbstractWarmer.WarmSearchBlobByteRangeTask.class::isInstance)
                    .findFirst()
                    .orElseThrow();
                assertTrue(capturedTasks.remove(offlineWarmingTask));
                offlineWarmingTask.onResponse(() -> {});
                safeAwait(region0ReadStarted);

                // the way IndexShard#requestRecoveryCancellation delivers it: the flag is set, then the hook runs
                when(indexShard.isRecoveryCancellationRequested()).thenReturn(true);
                fakeNode.warmingService.onRecoveryCancellationRequested(indexShard);
                safeGet(recoveryResumed);

                // Let the held read finish, and let all the tasks that were held back run: they must skip their work.
                releaseRegion0Read.countDown();
                for (var task : capturedTasks) {
                    task.onResponse(() -> {});
                }

                // The warm duration is recorded once all the warming is done. It takes the outcome of the wait.
                assertBusy(() -> assertThat(searchRecoveryWarmDurations(meterRegistry), hasSize(1)));
                final var warmDuration = searchRecoveryWarmDurations(meterRegistry).getFirst();
                assertThat(
                    warmDuration.attributes(),
                    hasEntry(
                        SharedBlobCacheWarmingService.SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY,
                        SearchRecoveryWaitOutcome.RECOVERY_CANCELLED.name()
                    )
                );
                assertThat("regions queued after the cancellation were fetched", reads, equalTo(List.of(bccBlob.blobName() + "@0")));
            } finally {
                releaseRegion0Read.countDown();
            }
        }
    }

    private static Settings earlyRegionsFirstSetting(boolean enabled) {
        return Settings.builder()
            .put(SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING.getKey(), enabled)
            .build();
    }

    /// Early regions first, with the ordered runner fetching one region at a time (ratio 0.0)
    private static Settings earlyRegionsFirstOneRegionAtATimeSettings() {
        return Settings.builder()
            .put(earlyRegionsFirstSetting(true))
            .put(SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING.getKey(), 0.0)
            .build();
    }

    /// A node whose warming tasks are captured instead of scheduled, so that the test decides when they run. `onRead` is called before
    /// every blob read, and may block or throw.
    private FakeStatelessNode newCapturingWarmingNode(
        long primaryTerm,
        long regionSizeInBytes,
        Settings extraSettings,
        Queue<AbstractWarmingTask> capturedTasks,
        CheckedBiConsumer<String, Long, IOException> onRead
    ) throws IOException {
        return newCapturingWarmingNode(primaryTerm, regionSizeInBytes, extraSettings, capturedTasks, onRead, null);
    }

    /// Same as above, and if `meterRegistry` is not null, the metrics of the warming service are recorded in it.
    private FakeStatelessNode newCapturingWarmingNode(
        long primaryTerm,
        long regionSizeInBytes,
        Settings extraSettings,
        Queue<AbstractWarmingTask> capturedTasks,
        CheckedBiConsumer<String, Long, IOException> onRead,
        RecordingMeterRegistry meterRegistry
    ) throws IOException {
        return new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            meterRegistry
        ) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(8))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(extraSettings)
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public InputStream readBlob(OperationPurpose purpose, String name, long position, long length) throws IOException {
                        onRead.accept(name, position);
                        return super.readBlob(purpose, name, position, length);
                    }
                };
            }

            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    meterRegistry == null ? telemetryProvider : telemetryProvider(meterRegistry),
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                ) {
                    @Override
                    protected void scheduleWarmingTask(AbstractWarmingTask warmTask) {
                        capturedTasks.add(warmTask);
                    }
                };
            }
        };
    }

    private static void writeRandomBccBlobAndMarkUploaded(FakeStatelessNode fakeNode, long primaryTerm, long generation, long blobSize)
        throws IOException {
        final byte[] data = new byte[Math.toIntExact(blobSize)];
        random().nextBytes(data);
        fakeNode.getShardContainer()
            .writeBlobAtomic(
                OperationPurpose.INDICES,
                BccBlob.blobNameFromGeneration(generation),
                new ByteArrayInputStream(data),
                blobSize,
                true
            );
        // reads of a blob are routed through the object store only once it is marked as uploaded
        BlobStoreCacheDirectoryTestUtils.updateLatestUploadedBcc(
            fakeNode.searchDirectory,
            new PrimaryTermAndGeneration(primaryTerm, generation)
        );
    }

    private static IndexShard mockSearchShard(FakeStatelessNode node) {
        final var indexShard = mock(IndexShard.class);
        when(indexShard.store()).thenReturn(node.searchStore);
        when(indexShard.shardId()).thenReturn(node.shardId);
        return indexShard;
    }

    /// Requests warming of the whole of a single BCC blob, and returns the future that completes when it is warmed. On a node that
    /// captures its warming tasks, the warming only runs once the test runs the captured task.
    private static PlainActionFuture<Void> requestWarmingOfWholeBccBlob(
        FakeStatelessNode node,
        IndexShard indexShard,
        long primaryTerm,
        long generation,
        long blobSize
    ) {
        return requestWarmingOfWholeBccBlob(node, indexShard, primaryTerm, generation, blobSize, NO_RECOVERY_WAIT_TO_CANCEL);
    }

    /// Same, with the signal that the recovery the warming is part of was cancelled, which makes the warming stop early.
    private static PlainActionFuture<Void> requestWarmingOfWholeBccBlob(
        FakeStatelessNode node,
        IndexShard indexShard,
        long primaryTerm,
        long generation,
        long blobSize,
        BooleanSupplier recoveryCancelled
    ) {
        final var future = new PlainActionFuture<Void>();
        node.warmingService.warmBlobOffsets(
            indexShard,
            node.searchDirectory,
            Map.of(
                new BccBlob(BccBlob.blobNameFromGeneration(generation), new PrimaryTermAndGeneration(primaryTerm, generation)),
                SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(blobSize, blobSize)
            ),
            recoveryCancelled,
            future
        );
        return future;
    }

    /**
     * Verifies that the store ref acquired at the start of warmCache is released as soon as all warming tasks are
     * enqueued, not held until the tasks complete. This matters because a queued-but-not-yet-run task must not
     * prevent shard closure: after a search-recovery timeout the shard may need to close and re-assign while
     * background warming tasks are still sitting in the queue.
     */
    public void testStoreRefReleasedBeforeTaskExecution() throws Exception {
        long primaryTerm = randomLongBetween(1, 10);
        var capturedTasks = new ArrayList<ActionListener<Releasable>>();

        try (var node = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(2))
                    .put(
                        SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(),
                        ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE * 4L)
                    )
                    .build();
            }

            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider,
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                ) {
                    @Override
                    protected void scheduleWarmingTask(AbstractWarmingTask task) {
                        capturedTasks.add(task);
                    }
                };
            }
        }) {
            long generation = randomLongBetween(3, 42);
            var blobFile = new BccBlob(BccBlob.blobNameFromGeneration(generation), new PrimaryTermAndGeneration(primaryTerm, generation));
            // A commit with a handful of files; no real blob data needed — tasks are intercepted before execution
            var commit = TestUtils.getCommitWithInternalFilesReplicatedRanges(
                node.shardId,
                blobFile,
                node.node.getEphemeralId(),
                0,
                node.sharedCacheService.getRegionSize()
            );

            var indexShard = mock(IndexShard.class);
            when(indexShard.store()).thenReturn(node.searchStore);
            when(indexShard.shardId()).thenReturn(node.shardId);
            when(indexShard.state()).thenReturn(IndexShardState.RECOVERING);
            when(indexShard.routingEntry()).thenReturn(
                TestShardRouting.newShardRouting(node.shardId, node.node.getId(), true, ShardRoutingState.INITIALIZING)
            );

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            node.warmingService.warmSearchCacheAndTimeIt(
                indexShard,
                commit,
                node.searchDirectory,
                mock(WarmingRatioProvider.class),
                Map.of(), // don't do any warming besides the regular shard recovery kind: FakeStatelessNode has no BCC blob data
                () -> {},
                SubscribableListener.newSucceeded(Map.of()),
                NO_RECOVERY_WAIT_TO_CANCEL,
                future
            );

            // All tasks are enqueued (captured) but none has run yet.
            assertThat("expect at least one warming task to be enqueued", capturedTasks.isEmpty(), is(false));
            assertFalse("warmSearchCacheAndTimeIt listener must not have fired while tasks are still pending", future.isDone());

            // Closing the store releases the self-ref. If warming still held a ref, hasReferences() would
            // remain true. With the fix the store ref is released in the finally block, so the store
            // closes fully here.
            node.searchStore.close();
            assertFalse("store ref must be released before tasks execute, not held until they complete", node.searchStore.hasReferences());

            // Drain captured tasks: store is now closing so isCancelled() = true → tasks skip all blob reads
            // and release their listener chain, which eventually fires the warmSearchCacheAndTimeIt listener.
            for (var task : capturedTasks) {
                task.onResponse(() -> {});
            }
            safeGet(future);
        }
    }

    public void testOfflineWarmingTasksSkippedOnceRecoveryIsCancelled() throws Exception {
        runWarmingCancellationTest(false);
    }

    public void testHeaderFooterWarmingTasksSkippedOnceRecoveryIsCancelled() throws Exception {
        runWarmingCancellationTest(true);
    }

    private void runWarmingCancellationTest(boolean headerFooterWarming) throws Exception {
        final long primaryTerm = randomLongBetween(1, 10);
        final var capturedTasks = new ArrayList<ActionListener<Releasable>>();
        final var readBlobCalls = new AtomicInteger();
        // cancellation must be honoured whether or not the early regions are warmed first
        final boolean earlyRegionsFirst = randomBoolean();

        try (var node = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                final var settings = Settings.builder()
                    .put(super.nodeSettings())
                    .put(
                        SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_EARLY_REGIONS_FIRST_ENABLED_SETTING.getKey(),
                        earlyRegionsFirst
                    )
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(9))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE));
                return settings.build();
            }

            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider,
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                ) {
                    // Capture tasks instead of submitting them so we control when they run relative to the cancellation request.
                    @Override
                    protected void scheduleWarmingTask(AbstractWarmingTask task) {
                        capturedTasks.add(task);
                    }
                };
            }

            @Override
            protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                // Always use the object-store reader so that warming reads go through the (counting) blob container.
                return new CacheBlobReaderService(
                    nodeSettings,
                    cacheService,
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
                        LongConsumer totalBytesReadFromObjectStore,
                        LongConsumer totalBytesReadFromIndexing,
                        BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                        Executor objectStoreFetchExecutor,
                        String fileName,
                        boolean speculativeFill
                    ) {
                        return new ObjectStoreCacheBlobReader(
                            blobContainer.apply(blob.primaryTerm()),
                            blob.blobName(),
                            cacheService.getRangeSize(),
                            objectStoreFetchExecutor
                        );
                    }
                };
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                // Serve synthetic bytes so that warming succeeds without a real blob, and count the reads so that we can tell whether
                // any warming task actually ran.
                return new FilterBlobContainer(FakeStatelessNode.syntheticBytesContainer(innerContainer)) {
                    @Override
                    public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length) throws IOException {
                        readBlobCalls.incrementAndGet();
                        return super.readBlob(purpose, blobName, position, length);
                    }

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }
                };
            }
        }) {
            // The shard is mocked because a real IndexShard would need a full recovery in flight to accept a cancellation request.
            final var indexShard = mock(IndexShard.class);
            when(indexShard.store()).thenReturn(node.searchStore);
            when(indexShard.shardId()).thenReturn(node.shardId);
            // Stands for the signal that the wait of the recovery on this warming ended because the recovery was cancelled.
            final var recoveryCancelled = new AtomicBoolean();

            final PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
            if (headerFooterWarming) {
                when(indexShard.state()).thenReturn(IndexShardState.RECOVERING);
                when(indexShard.routingEntry()).thenReturn(
                    TestShardRouting.newShardRouting(node.shardId, node.node.getId(), true, ShardRoutingState.INITIALIZING)
                );
                final long generation = randomLongBetween(3, 42);
                final var commit = TestUtils.getCommitWithInternalFilesReplicatedRanges(
                    node.shardId,
                    new BccBlob(BccBlob.blobNameFromGeneration(generation), new PrimaryTermAndGeneration(primaryTerm, generation)),
                    node.node.getEphemeralId(),
                    0,
                    node.sharedCacheService.getRegionSize()
                );
                node.warmingService.warmCacheForShardOpen(
                    SEARCH,
                    indexShard,
                    commit,
                    node.searchDirectory,
                    false,
                    recoveryCancelled::get,
                    warmListener
                );
                assertThat(capturedTasks, not(empty()));
            } else {
                final int numBlobs = randomIntBetween(1, 5);
                final Map<BccBlob, SharedBlobCacheWarmingService.WarmTarget> warmTargets = new HashMap<>();
                for (int i = 0; i < numBlobs; i++) {
                    final long gen = i + 1L;
                    warmTargets.put(
                        new BccBlob(BccBlob.blobNameFromGeneration(gen), new PrimaryTermAndGeneration(primaryTerm, gen)),
                        SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(randomLongBetween(1, 1024), 1024)
                    );
                }
                node.warmingService.warmBlobOffsets(indexShard, node.searchDirectory, warmTargets, recoveryCancelled::get, warmListener);
                assertThat(capturedTasks, hasSize(numBlobs));
            }
            assertFalse("listener must not fire while tasks are pending", warmListener.isDone());

            // The store stays open: only the recovery's cancellation is signalled.
            recoveryCancelled.set(true);
            for (var task : capturedTasks) {
                task.onResponse(() -> {});
            }

            safeGet(warmListener);
            assertThat("no blob should be read once the recovery is cancelled", readBlobCalls.get(), equalTo(0));
        }
    }

    public void testPopulateCacheWithSharedSourceInputStreamFactory() throws Exception {

        var actualRangeInputStreamPosition = new SetOnce<Long>();
        var actualRangeInputStreamLength = new SetOnce<Integer>();
        final long primaryTerm = randomLongBetween(10, 42);

        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                recordingMeterRegistry
            ) {
                @Override
                protected Settings nodeSettings() {
                    Settings settings = super.nodeSettings();
                    return Settings.builder()
                        .put(settings)
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(512))
                        // range size must match region size to avoid warming going outside the blob size/region size.
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(512))
                        .put(SharedBlobCacheWarmingService.PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING.getKey(), randomBoolean())
                        .build();
                }

                @Override
                protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                    return new CacheBlobReaderService(
                        nodeSettings,
                        cacheService,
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
                            LongConsumer totalBytesReadFromObjectStore,
                            LongConsumer totalBytesReadFromIndexing,
                            BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                            Executor objectStoreFetchExecutor,
                            String fileName,
                            boolean speculativeFill
                        ) {
                            return new ObjectStoreCacheBlobReader(
                                blobContainer.apply(blob.primaryTerm()),
                                blob.blobName(),
                                cacheService.getRangeSize(),
                                objectStoreFetchExecutor
                            ) {
                                @Override
                                protected InputStream getRangeInputStream(long position, int length) throws IOException {
                                    actualRangeInputStreamPosition.set(position);
                                    actualRangeInputStreamLength.set(length);
                                    return super.getRangeInputStream(position, length);
                                }
                            };
                        }
                    };
                }
            }
        ) {
            var indexCommits = fakeNode.generateIndexCommits(randomIntBetween(10, 20));

            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            for (StatelessCommitRef ref : indexCommits) {
                assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            vbcc.freeze();

            // ensure that everything fits single region
            assertThat(Math.toIntExact(vbcc.getTotalSizeInBytes()), lessThan(fakeNode.sharedCacheService.getRegionSize()));

            // upload vbcc
            var indexBlobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                indexBlobContainer.writeBlobAtomic(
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

            // test harness to be able to call `warmingService.warmSearchCacheAndTimeIt`
            var indexShard = mockIndexShard(fakeNode);

            // read disjoint ranges of BCC into cache effectively creating cache holes
            var cacheKey = new FileCacheKey(indexShard.shardId(), primaryTerm, vbcc.getBlobName());
            SharedBlobCacheService<FileCacheKey>.CacheFile cacheFile = fakeNode.sharedCacheService.getCacheFile(
                cacheKey,
                vbcc.getTotalSizeInBytes(),
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );

            var writeBuffer = ByteBuffer.allocate(8192);
            for (int start = SharedBytes.PAGE_SIZE; start < vbcc.getTotalSizeInBytes() - SharedBytes.PAGE_SIZE; start += 2
                * SharedBytes.PAGE_SIZE) {
                var range = ByteRange.of(start, start + SharedBytes.PAGE_SIZE);
                String resourceDescription = vbcc.getBlobName();
                long bytesRead = cacheFile.populateAndRead(
                    range,
                    range,
                    (channel, channelPos, relativePos, length) -> length,
                    (channel, channelPos, streamFactory, relativePos, length, progressUpdater, completionListener) -> {
                        var shardContainer = fakeNode.getShardContainer();
                        try (
                            var in = shardContainer.readBlob(
                                OperationPurpose.INDICES,
                                resourceDescription,
                                range.start() + relativePos,
                                length
                            )
                        ) {
                            SharedBytes.copyToCacheFileAligned(channel, in, channelPos, progressUpdater, writeBuffer.clear());
                        }
                        ActionListener.completeWith(completionListener, () -> null);
                    },
                    resourceDescription
                );
                assertThat(bytesRead, equalTo((long) SharedBytes.PAGE_SIZE));
            }

            ByteBuffer testBuffer = ByteBuffer.allocate((int) vbcc.getTotalSizeInBytes());
            // there is no continues data in cache since there are cache holes
            assertThat(cacheFile.tryRead(testBuffer, 0), equalTo(false));

            // re-populate cache and fill holes
            PlainActionFuture<Void> refillCacheCompletionListener = new PlainActionFuture<>();
            fakeNode.warmingService.warmSearchCacheAndTimeIt(
                indexShard,
                frozenBcc.lastCompoundCommit(),
                fakeNode.searchDirectory,
                mock(WarmingRatioProvider.class),
                null,
                () -> {},
                SubscribableListener.newSucceeded(Map.of()),
                NO_RECOVERY_WAIT_TO_CANCEL,
                refillCacheCompletionListener
            );
            safeGet(refillCacheCompletionListener);

            // Assert that the whole bcc is cached, which implies the absence of cache holes.
            // Both `warmCacheForShardOpen` (`ShardWarmer`) and `warmSearchCacheOffline` (`readReferencedCompoundCommitsUsingCache`)
            // target region 0 of the single-region bcc concurrently. Whichever runs first claims all gaps in the full
            // region with a single range fetch (`[0, regionSize)`), and the other sees those gaps already claimed and
            // does not issue a second object-store read. Note that `readReferencedCompoundCommitsUsingCache` only waits
            // for commit-header bytes to be populated (see `CacheFile#populate`), whereas `ShardWarmer` uses
            // `awaitPendingFills = true` for `Type.SEARCH` and waits for the full claimed region to finish filling.
            assertBusy(() -> assertThat(cacheFile.tryRead(testBuffer.clear(), 0), equalTo(true)));
            // check that position and length were set only once
            assertThat(actualRangeInputStreamPosition.get(), equalTo(0L));
            assertThat(actualRangeInputStreamLength.get(), equalTo(fakeNode.sharedCacheService.getRegionSize()));
            List<Measurement> measurements = fakeNode.meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_COUNTER, "es.blob_cache.miss_that_triggered_read.total");
            Measurement first = measurements.getFirst();
            assertThat(first.attributes().get("file_extension"), is("other"));
            assertThat(first.value(), is(1L));
        }
    }

    public void testOnlyTheFirstRegionIsLoadedWhenReplicatedContentIsPresent() throws IOException {
        var primaryTerm = 1;
        var cacheSize = ByteSizeValue.ofMb(10L);
        var regionSize = ByteSizeValue.ofBytes((long) randomIntBetween(1, 3) * 2 * SharedBytes.PAGE_SIZE);
        try (
            var node = new FakeStatelessNode(
                TestEnvironment::newEnvironment,
                settings -> new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings)),
                xContentRegistry(),
                primaryTerm
            ) {
                @Override
                protected Settings nodeSettings() {
                    return Settings.builder()
                        .put(super.nodeSettings())
                        .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir())
                        .putList(Environment.PATH_DATA_SETTING.getKey(), createTempDir().toAbsolutePath().toString())
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
                        .put(SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(), regionSize)
                        .put(StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
                        .build();
                }
            }
        ) {
            final var primaryTermAndGeneration = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomLongBetween(3, 42));
            final var blobFile = new BccBlob(
                BccBlob.blobNameFromGeneration(primaryTermAndGeneration.generation()),
                primaryTermAndGeneration
            );

            var commit = TestUtils.getCommitWithInternalFilesReplicatedRanges(
                node.shardId,
                blobFile,
                node.node.getEphemeralId(),
                0,
                regionSize.getBytes()
            );

            var blobFileRanges = BlobFileRanges.computeBlobFileRanges(true, commit, 0, commit.internalFiles());
            node.indexingDirectory.getBlobStoreCacheDirectory().updateMetadata(blobFileRanges, randomNonNegativeLong());

            final PlainActionFuture<Void> future = new PlainActionFuture<>();
            node.warmingService.warmCacheForShardOpen(
                INDEXING,
                mockIndexShard(node),
                commit,
                node.indexingDirectory.getBlobStoreCacheDirectory(),
                false,
                NO_RECOVERY_WAIT_TO_CANCEL,
                future
            );
            safeGet(future);

            SharedBlobCacheService.Stats stats = node.sharedCacheService.getStats();
            assertThat(stats.writeCount(), equalTo(0L));
            assertThat(stats.missCount(), equalTo(0L));
        }
    }

    public void testMinimizedRange() throws Exception {
        final long rangeSize = ByteSizeValue.ofMb(between(1, 16)).getBytes();
        final long stepSize = rangeSize / 4;
        try (var node = createFakeNodeForMinimisingRange(rangeSize, stepSize)) {
            final IndexShard indexShard = mockIndexShard(node);
            final var termAndGen = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomLongBetween(3, 42));
            // Test file located on each quarter
            for (int i = 1; i <= 4; i++) {
                Mockito.clearInvocations(node.sharedCacheService);
                node.sharedCacheService.forceEvict(ignore -> true);
                final int region = between(1, 10);
                final long fileLength = randomLongBetween(1, 100);
                final long rangeStart = region * rangeSize;
                final long offset = randomLongBetween(stepSize * (i - 1), stepSize * i - fileLength) + rangeStart;
                final long minimizedEnd = rangeStart + stepSize * i;
                final var blobLocation = new BlobLocation(
                    new BccBlob(BccBlob.blobNameFromGeneration(termAndGen.generation()), termAndGen),
                    offset,
                    fileLength
                );
                final var commit = new StatelessCompoundCommit(
                    node.shardId,
                    termAndGen,
                    1L,
                    node.node.getEphemeralId(),
                    Map.of("file", blobLocation),
                    0,
                    Set.of(),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                );

                // Warm the cache and verify the range is fetched with minimization as expected
                final PlainActionFuture<Void> future = new PlainActionFuture<>();
                node.warmingService.warmCacheForShardOpen(
                    randomFrom(Type.values()),
                    indexShard,
                    commit,
                    node.indexingDirectory.getBlobStoreCacheDirectory(),
                    false,
                    NO_RECOVERY_WAIT_TO_CANCEL,
                    future
                );
                safeGet(future);
                verify(node.sharedCacheService).maybeFetchRange(
                    any(),
                    eq(region),
                    eq(ByteRange.of(rangeStart, minimizedEnd)),
                    anyLong(),
                    any(),
                    any(),
                    anyLong(),
                    anyBoolean(),
                    anyActionListener()
                );

                // Data should be available in the cache
                final var cacheFile = node.sharedCacheService.getCacheFile(
                    new FileCacheKey(node.shardId, blobLocation.primaryTerm(), blobLocation.blobName()),
                    minimizedEnd,
                    SharedBlobCacheService.CacheMissHandler.NOOP,
                    randomRegionTimestampMillis()
                );
                assertTrue(cacheFile.tryRead(ByteBuffer.allocate(Math.toIntExact(minimizedEnd - rangeStart)), rangeStart));
            }
        }
    }

    // proves that range minimization is not effective when warming (for recovery) locations inside the first cache region
    public void testWarmFirstRegionInFullEvenWithMinimizedRange() throws Exception {
        final long rangeSize = ByteSizeValue.ofMb(between(1, 16)).getBytes();
        final long stepSize = rangeSize / 4;
        try (var node = createFakeNodeForMinimisingRange(rangeSize, stepSize)) {
            final IndexShard indexShard = mockIndexShard(node);
            final var termAndGen = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomLongBetween(3, 42));

            final long fileLength = randomLongBetween(1, rangeSize);
            final long offset = randomLongBetween(0, rangeSize - fileLength);
            final var blobLocation = new BlobLocation(
                new BccBlob(BccBlob.blobNameFromGeneration(termAndGen.generation()), termAndGen),
                offset,
                fileLength
            );
            final var commit = new StatelessCompoundCommit(
                node.shardId,
                termAndGen,
                1L,
                node.node.getEphemeralId(),
                Map.of("file", blobLocation),
                0,
                Set.of(),
                0L,
                InternalFilesReplicatedRanges.EMPTY,
                Map.of(),
                null
            );

            // Warm the cache and verify the range is fetched with minimization as expected
            final PlainActionFuture<Void> future = new PlainActionFuture<>();
            node.warmingService.warmCacheForShardOpen(
                randomValueOtherThanMany(t -> t.skipsWarmingForRegion0Locations, () -> randomFrom(Type.values())),
                indexShard,
                commit,
                node.indexingDirectory.getBlobStoreCacheDirectory(),
                false,
                NO_RECOVERY_WAIT_TO_CANCEL,
                future
            );
            safeGet(future);
            verify(node.sharedCacheService).maybeFetchRange(
                any(),
                eq(0),// Always fully warm up region 0
                eq(ByteRange.of(0, rangeSize)),
                anyLong(),
                any(),
                any(),
                anyLong(),
                anyBoolean(),
                anyActionListener()
            );

            // Data should be available in the cache
            final var cacheFile = node.sharedCacheService.getCacheFile(
                new FileCacheKey(node.shardId, blobLocation.primaryTerm(), blobLocation.blobName()),
                rangeSize,
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );
            assertTrue(cacheFile.tryRead(ByteBuffer.allocate(Math.toIntExact(rangeSize)), 0));
        }
    }

    /**
     * Only search warming asks the cache to wait for a range that another caller is already filling. Search shard recovery resumes when
     * warming reports done, so reporting done for bytes that are still in flight resumes recovery against a partially warm cache. The
     * other warming types are not a precondition for anything, so they stay fire-and-forget.
     */
    public void testOnlySearchWarmingAwaitsPendingFills() throws Exception {
        final long rangeSize = ByteSizeValue.ofMb(between(1, 16)).getBytes();
        final long stepSize = rangeSize / 4;
        try (var node = createFakeNodeForMinimisingRange(rangeSize, stepSize)) {
            final IndexShard indexShard = mockIndexShard(node);
            final var termAndGen = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomLongBetween(3, 42));
            for (Type type : List.of(SEARCH, randomValueOtherThan(SEARCH, () -> randomFrom(Type.values())))) {
                Mockito.clearInvocations(node.sharedCacheService);
                node.sharedCacheService.forceEvict(ignore -> true);
                // keep the location out of region 0 so that every warming type schedules work for it
                final int region = between(1, 10);
                final long fileLength = randomLongBetween(1, 100);
                final long offset = region * rangeSize + randomLongBetween(0, stepSize - fileLength);
                final var commit = new StatelessCompoundCommit(
                    node.shardId,
                    termAndGen,
                    1L,
                    node.node.getEphemeralId(),
                    Map.of(
                        "file",
                        new BlobLocation(
                            new BccBlob(BccBlob.blobNameFromGeneration(termAndGen.generation()), termAndGen),
                            offset,
                            fileLength
                        )
                    ),
                    0,
                    Set.of(),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                );

                final PlainActionFuture<Void> future = new PlainActionFuture<>();
                node.warmingService.warmCacheForShardOpen(
                    type,
                    indexShard,
                    commit,
                    node.indexingDirectory.getBlobStoreCacheDirectory(),
                    false,
                    NO_RECOVERY_WAIT_TO_CANCEL,
                    future
                );
                safeGet(future);

                verify(node.sharedCacheService).maybeFetchRange(
                    any(),
                    eq(region),
                    any(),
                    anyLong(),
                    any(),
                    any(),
                    anyLong(),
                    eq(type == SEARCH),
                    anyActionListener()
                );
            }
        }
    }

    public void testIdLookupPreWarming() throws Exception {
        final boolean preWarmEnabled = usually();
        final boolean preWarmRequested = usually();
        final boolean shouldPreWarmForIdLookup = preWarmEnabled && preWarmRequested;
        final long regionSize = SharedBytes.PAGE_SIZE;

        try (var node = createFakeNodeForPreWarming(ByteSizeValue.ofMb(4), regionSize, SharedBytes.PAGE_SIZE, preWarmEnabled)) {
            final IndexShard indexShard = mockIndexShard(node);
            final var termAndGen = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomLongBetween(3, 42));
            final var blobFile = new BccBlob(BccBlob.blobNameFromGeneration(termAndGen.generation()), termAndGen);

            final Map<String, BlobLocation> commitFiles = new HashMap<>();
            long currentOffset = regionSize;
            for (var fileName : List.of("_0_0.tim", "_0_0.tip", "_0_ES87BloomFilter_0.bfi", "_1_Lucene90_0.dvd")) {
                final var length = randomLongBetween(10_000, 200_000);
                commitFiles.put(fileName, new BlobLocation(blobFile, currentOffset, length));
                currentOffset += length;
            }

            final var commit = new StatelessCompoundCommit(
                node.shardId,
                termAndGen,
                1L,
                node.node.getEphemeralId(),
                commitFiles,
                0,
                Set.of(),
                0L,
                InternalFilesReplicatedRanges.EMPTY,
                Map.of(),
                null
            );

            // Warm the cache with INDEXING_EARLY or INDEXING type and preWarmForIdLookup=true
            final PlainActionFuture<Void> future = new PlainActionFuture<>();
            node.warmingService.warmCacheForShardOpen(
                randomFrom(INDEXING_EARLY, INDEXING),
                indexShard,
                commit,
                node.indexingDirectory.getBlobStoreCacheDirectory(),
                preWarmRequested,
                NO_RECOVERY_WAIT_TO_CANCEL,
                future
            );
            safeGet(future);

            final var cacheFile = node.sharedCacheService.getCacheFile(
                new FileCacheKey(node.shardId, blobFile.primaryTerm(), blobFile.blobName()),
                currentOffset,
                SharedBlobCacheService.CacheMissHandler.NOOP,
                randomRegionTimestampMillis()
            );

            // For each file, verify the expected caching behavior based on shouldPreWarmForIdLookup.
            // When shouldPreWarmForIdLookup:
            // .tip/.bfi: fully cached
            // .tim/.dvd: header = 1024
            // When disabled:
            // all files: header = 1024 only
            for (var entry : commitFiles.entrySet()) {
                var fileName = entry.getKey();
                var loc = entry.getValue();
                var ext = LuceneFilesExtensions.fromFile(fileName);
                boolean shouldBeFullyWarmed = shouldPreWarmForIdLookup
                    && (ext == LuceneFilesExtensions.TIP || ext == LuceneFilesExtensions.BFI);

                if (shouldBeFullyWarmed) {
                    // All regions of the file should be cached
                    int startRegion = node.sharedCacheService.getRegion(loc.offset());
                    int endRegion = node.sharedCacheService.getEndingRegion(loc.offset() + loc.fileLength());
                    for (int r = startRegion; r <= endRegion; r++) {
                        long rStart = (long) r * regionSize;
                        long readStart = Math.max(rStart, loc.offset());
                        long readEnd = Math.min(rStart + regionSize, loc.offset() + loc.fileLength());
                        assertTrue(
                            fileName + " region " + r + " should be cached (fully warmed)",
                            cacheFile.tryRead(ByteBuffer.allocate(Math.toIntExact(readEnd - readStart)), readStart)
                        );
                    }
                } else {
                    // Only the header portion (BUFFER_SIZE) should be cached.
                    int startRegion = node.sharedCacheService.getRegion(loc.offset());
                    int lastHeaderRegion = node.sharedCacheService.getEndingRegion(loc.offset() + BUFFER_SIZE);
                    // All regions covering the header should be cached
                    for (int r = startRegion; r <= lastHeaderRegion; r++) {
                        long rStart = (long) r * regionSize;
                        long readStart = Math.max(rStart, loc.offset());
                        long readEnd = Math.min(rStart + regionSize, loc.offset() + loc.fileLength());
                        assertTrue(
                            fileName + " header region " + r + " should be cached",
                            cacheFile.tryRead(ByteBuffer.allocate(Math.toIntExact(readEnd - readStart)), readStart)
                        );
                    }
                    // The region immediately after the header should NOT be cached, but we must skip
                    // any region covered by the footer (which may start one region before the file's last region
                    // when the 16-byte Lucene footer straddles a region boundary).
                    int firstUncachedRegion = lastHeaderRegion + 1;
                    // footer occupies [fileLength - footerLength, fileLength); use its start region as the guard
                    int footerStartRegion = node.sharedCacheService.getRegion(loc.offset() + loc.fileLength() - CodecUtil.footerLength());
                    if (firstUncachedRegion < footerStartRegion) {
                        long uncachedRegionStart = (long) firstUncachedRegion * regionSize;
                        assertFalse(
                            fileName + " region " + firstUncachedRegion + " (after header) should NOT be cached",
                            cacheFile.tryRead(ByteBuffer.allocate(Math.toIntExact(regionSize)), uncachedRegionStart)
                        );
                    }
                }
            }
        }
    }

    private FakeStatelessNode createFakeNodeForMinimisingRange(long rangeSize, long stepSize) throws IOException {
        return createFakeNodeForPreWarming(ByteSizeValue.ofBytes(2L * rangeSize), rangeSize, stepSize, false);
    }

    private FakeStatelessNode createFakeNodeForPreWarming(
        ByteSizeValue cacheSize,
        long rangeSize,
        long stepSize,
        boolean preWarmForIdLookupEnabled
    ) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                Settings settings = super.nodeSettings();
                return Settings.builder()
                    .put(settings)
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(rangeSize))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(rangeSize))
                    .put(SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(), ByteSizeValue.ofBytes(stepSize))
                    .put(SharedBlobCacheWarmingService.PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING.getKey(), preWarmForIdLookupEnabled)
                    .build();
            }

            @Override
            protected StatelessSharedBlobCacheService createCacheService(
                NodeEnvironment nodeEnvironment,
                Settings settings,
                ThreadPool threadPool,
                MeterRegistry meterRegistry
            ) {
                return spy(super.createCacheService(nodeEnvironment, settings, threadPool, meterRegistry));
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return syntheticBytesContainer(innerContainer);
            }
        };
    }

    /**
     * End-to-end: {@link FillCacheMemoryPressure} bounds bytes held by in-flight warming reads. Fetches are captured before they
     * produce bytes, so admitted bytes equal what real warming would hold in heap; the budget must never be exceeded, later reads
     * must queue, and warming must still complete as fetches are released slowly.
     */
    public void testWarmingReadsAreBoundedByFillMemoryBudget() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        // small regions → commits span many regions → many distinct fetches
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE * 2;
        // fits at most two full-region fetches; larger than any single fetch so the oversized-grant rule never fires
        final long fillLimitBytes = regionSizeInBytes * 2 + SharedBytes.PAGE_SIZE;

        // built in createCacheBlobReaderService (needs the node's thread pool)
        final var pressureRef = new AtomicReference<FillCacheMemoryPressure>();
        // only enabled around warmCache; earlier reads (e.g. updateCommit header) flow through untouched
        final var gateFetches = new AtomicBoolean(false);
        final BlockingQueue<Runnable> capturedFetches = new LinkedBlockingQueue<>();

        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(16))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .build();
            }

            @Override
            protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                var pressure = new FillCacheMemoryPressure(
                    Settings.builder()
                        .put(FillCacheMemoryPressure.FILL_BYTES_LIMIT.getKey(), ByteSizeValue.ofBytes(fillLimitBytes))
                        .build(),
                    MeterRegistry.NOOP,
                    threadPool
                );
                pressureRef.set(pressure);
                return new CacheBlobReaderService(nodeSettings, cacheService, client, threadPool, pressure) {
                    @Override
                    protected CacheBlobReader getObjectStoreCacheBlobReader(
                        BlobContainer blobContainer,
                        String blobName,
                        long cacheRangeSize,
                        Executor fetchExecutor
                    ) {
                        return new ObjectStoreCacheBlobReader(blobContainer, blobName, cacheRangeSize, fetchExecutor) {
                            @Override
                            public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                                // reached only after the pressure admits the read, so captured-but-unreleased fetches
                                // hold budget exactly like in-flight bytes would hold heap in production
                                if (gateFetches.get()) {
                                    capturedFetches.add(() -> super.getRangeInputStream(position, length, listener));
                                } else {
                                    super.getRangeInputStream(position, length, listener);
                                }
                            }
                        };
                    }
                };
            }
        }) {
            final FillCacheMemoryPressure pressure = pressureRef.get();
            assertNotNull(pressure);
            Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();
            var indexCommits = fakeNode.generateIndexCommits(12, false);
            VirtualBatchedCompoundCommit vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                fileName -> uploadedBlobLocations.get(fileName),
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (StatelessCommitRef ref : indexCommits) {
                // skip replicated internal content: small files would otherwise be served from the region-0 header, not fetched
                assertTrue(vbcc.appendCommit(ref, false, LuceneSegmentsMetadata.EMPTY));
            }
            vbcc.freeze();
            var indexBlobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                indexBlobContainer.writeBlobAtomic(
                    OperationPurpose.INDICES,
                    vbcc.getBlobName(),
                    vbccInputStream,
                    vbcc.getTotalSizeInBytes(),
                    true
                );
            }
            uploadedBlobLocations.putAll(vbcc.lastCompoundCommit().commitFiles());
            // sanity: data must span enough regions that the budget is actually contended
            assertThat(vbcc.getTotalSizeInBytes(), greaterThan(fillLimitBytes * 2));
            var lastCommit = vbcc.getFrozenBatchedCompoundCommit().lastCompoundCommit();
            fakeNode.searchDirectory.updateCommit(lastCommit);
            // mark the vbcc uploaded so the switching reader routes to the (gated) object-store reader
            BlobStoreCacheDirectoryTestUtils.updateLatestUploadedBcc(fakeNode.searchDirectory, vbcc.primaryTermAndGeneration());
            var indexShard = mockIndexShard(fakeNode);

            var frozenBcc = vbcc.getFrozenBatchedCompoundCommit();

            gateFetches.set(true);
            PlainActionFuture<Void> warmFuture = new PlainActionFuture<>();
            // Force caching of entire BCC file to ensure we hit the memory limit of FillCacheMemoryPressure.
            fakeNode.warmingService.warmSearchCacheOffline(
                indexShard,
                lastCommit,
                fakeNode.searchDirectory,
                mock(WarmingRatioProvider.class),
                Map.of(
                    vbcc.getFrozenBatchedCompoundCommit().toBccBlob(),
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(
                        frozenBcc.calculateBccBlobLength(),
                        frozenBcc.calculateBccBlobLength()
                    )
                ),
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmFuture
            );

            // phase 1: nothing released yet → budget is binding (admitted bytes at limit, later reads queued)
            assertBusy(() -> assertThat(pressure.getWaiterCount(), greaterThan(0)));
            assertThat(pressure.getCurrentBytes(), lessThanOrEqualTo(fillLimitBytes));

            // phase 2: release fetches one at a time; the invariant must hold at every step, and warming must complete
            int releasedFetches = 0;
            while (true) {
                Runnable fetch = capturedFetches.poll(warmFuture.isDone() ? 200 : 10_000, TimeUnit.MILLISECONDS);
                if (fetch == null) {
                    assertTrue("warming stalled: no fetch captured within timeout and warming incomplete", warmFuture.isDone());
                    break;
                }
                assertThat(pressure.getCurrentBytes(), lessThanOrEqualTo(fillLimitBytes));
                fetch.run();
                releasedFetches++;
            }
            gateFetches.set(false);
            safeGet(warmFuture);
            assertThat("expected the budget to serialize more fetches than it admits at once", releasedFetches, greaterThan(2));
            // streams close on fill threads after the cache write, so the last releases can trail the warming future
            assertBusy(() -> {
                assertThat(pressure.getCurrentBytes(), equalTo(0L));
                assertThat(pressure.getWaiterCount(), equalTo(0));
            });
        }
    }

    private static IndexShard mockIndexShard(FakeStatelessNode node) {
        final IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(node.shardId);
        when(indexShard.store()).thenReturn(node.indexingStore);
        when(indexShard.state()).thenReturn(IndexShardState.RECOVERING);
        when(indexShard.routingEntry()).thenReturn(
            TestShardRouting.newShardRouting(node.shardId, node.node.getId(), true, ShardRoutingState.INITIALIZING)
        );
        return indexShard;
    }

    private FakeStatelessNode createFakeNodeWithUploadPrewarmMaxSize(long primaryTerm, ByteSizeValue maxPrewarmSize) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                Settings settings = super.nodeSettings();
                return Settings.builder()
                    .put(settings)
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), "8MB")
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), "64KB")
                    .put(SharedBlobCacheWarmingService.UPLOAD_PREWARM_MAX_SIZE_SETTING.getKey(), maxPrewarmSize)
                    .build();
            }
        };
    }

    /**
     * Check that offline (recovery) warming stamps the live cache region with the per-blob timestamp supplied in the
     * {@link SharedBlobCacheWarmingService.WarmTarget}.
     */
    public void testOfflineWarmingStampsRegions() throws Exception {
        final long primaryTerm = randomLongBetween(1, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final var capturingPolicy = new TimestampCapturingEvictionPolicy();
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            FakeStatelessNode fakeNode = createCacheCapturingFakeNode(
                primaryTerm,
                regionSizeInBytes,
                capturingPolicy,
                recordingMeterRegistry
            )
        ) {
            // Build a VBCC larger than a single region and upload it to the blob store.
            var indexCommits = fakeNode.generateIndexCommits(randomIntBetween(1, 10), false);
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            do {
                appendCommitsToVbcc(vbcc, fakeNode.searchDirectory, indexCommits);
                if (vbcc.getTotalSizeInBytes() > regionSizeInBytes) {
                    break;
                }
                indexCommits = fakeNode.generateIndexCommits(randomIntBetween(1, 10), false);
            } while (true);
            vbcc.freeze();

            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                fakeNode.getShardContainer()
                    .writeBlobAtomic(OperationPurpose.INDICES, vbcc.getBlobName(), vbccInputStream, vbcc.getTotalSizeInBytes(), true);
            }
            BlobStoreCacheDirectoryTestUtils.updateLatestUploadedBcc(fakeNode.searchDirectory, vbcc.primaryTermAndGeneration());
            BlobStoreCacheDirectoryTestUtils.updateLatestCommitInfo(
                fakeNode.searchDirectory,
                vbcc.lastCompoundCommit().primaryTermAndGeneration(),
                fakeNode.clusterService.localNode().getId()
            );

            final var indexShard = mockSearchShard(fakeNode);

            final var blobFile = new BccBlob(vbcc.getBlobName(), vbcc.getPrimaryTermAndGeneration());
            final long knownTimestamp = randomLongBetween(1, Long.MAX_VALUE);
            PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
            fakeNode.warmingService.warmBlobOffsets(
                indexShard,
                fakeNode.searchDirectory,
                Map.of(
                    blobFile,
                    new SharedBlobCacheWarmingService.WarmTarget(vbcc.getTotalSizeInBytes(), vbcc.getTotalSizeInBytes(), knownTimestamp)
                ),
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmListener
            );
            safeGet(warmListener);
            assertWarmingDurationMetricRecorded(
                recordingMeterRegistry,
                Map.of(
                    "es_prewarming_type",
                    SharedBlobCacheWarmingService.Type.SEARCH.name(),
                    SharedBlobCacheWarmingService.WARMING_TYPE_ATTRIBUTE_KEY,
                    "offline"
                )
            );

            final var cacheKey = new FileCacheKey(fakeNode.shardId, primaryTerm, vbcc.getBlobName());
            final var captured = capturingPolicy.capturedTimestamps(cacheKey);
            assertThat("offline warming should have stamped at least one region", captured, not(empty()));
            assertThat(
                "every offline-warmed region should carry the provided per-blob timestamp",
                captured,
                everyItem(equalTo(knownTimestamp))
            );
        }
    }

    public void testOfflineWarmingRatioAndBytesMetrics() throws Exception {
        final long primaryTerm = randomLongBetween(1, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long cacheSizeBytes = ByteSizeValue.ofMb(9).getBytes();
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                recordingMeterRegistry
            ) {
                @Override
                protected Settings nodeSettings() {
                    return Settings.builder()
                        .put(super.nodeSettings())
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(cacheSizeBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .build();
                }

                @Override
                protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                    StatelessSharedBlobCacheService cacheService,
                    ThreadPool threadPool,
                    TelemetryProvider telemetryProvider,
                    ClusterSettings clusterSettings,
                    WarmingRatioProvider warmingRatioProvider,
                    SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
                ) {
                    return new SharedBlobCacheWarmingService(
                        cacheService,
                        threadPool,
                        telemetryProvider(recordingMeterRegistry),
                        clusterSettings,
                        searchRecoveryTimeoutCalculationService
                    );
                }

                @Override
                protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                    // Always use the object-store reader so warming proceeds through the blob container (not the indexing path).
                    return new CacheBlobReaderService(
                        nodeSettings,
                        cacheService,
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
                            LongConsumer totalBytesReadFromObjectStore,
                            LongConsumer totalBytesReadFromIndexing,
                            BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                            Executor objectStoreFetchExecutor,
                            String fileName,
                            boolean speculativeFill
                        ) {
                            return new ObjectStoreCacheBlobReader(
                                blobContainer.apply(blob.primaryTerm()),
                                blob.blobName(),
                                cacheService.getRangeSize(),
                                objectStoreFetchExecutor
                            );
                        }
                    };
                }

                @Override
                public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                    // Serve synthetic bytes for any ranged read so the warming succeeds without a real blob in the object store.
                    return FakeStatelessNode.syntheticBytesContainer(innerContainer);
                }
            }
        ) {
            final var indexShard = mockSearchShard(fakeNode);

            record WarmTarget(BccBlob blobFile, long endOffset, long blobSize) {
                double ratio() {
                    return (double) endOffset / blobSize;
                }
            }
            final int numBlobs = randomIntBetween(1, 3);
            final List<WarmTarget> blobSpecs = new ArrayList<>(numBlobs);
            for (int i = 0; i < numBlobs; i++) {
                final long gen = i + 1L;
                final long blobSize = randomLongBetween(1, 1024 * 1024);
                final long warmEndOffset = randomLongBetween(1, blobSize);
                blobSpecs.add(
                    new WarmTarget(
                        new BccBlob(BccBlob.blobNameFromGeneration(gen), new PrimaryTermAndGeneration(primaryTerm, gen)),
                        warmEndOffset,
                        blobSize
                    )
                );
            }

            final Map<BccBlob, SharedBlobCacheWarmingService.WarmTarget> warmTargets = new HashMap<>();
            for (var spec : blobSpecs) {
                warmTargets.put(
                    spec.blobFile(),
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(spec.endOffset(), spec.blobSize())
                );
            }
            PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
            fakeNode.warmingService.warmBlobOffsets(
                indexShard,
                fakeNode.searchDirectory,
                warmTargets,
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmListener
            );
            safeGet(warmListener);

            List<Measurement> measurements = recordingMeterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_RATIO_METRIC);
            assertThat(measurements, hasSize(numBlobs));

            for (var blobSpec : blobSpecs) {
                assertThat(
                    measurements.stream()
                        .filter(
                            measurement -> Double.compare(measurement.getDouble(), blobSpec.ratio()) == 0
                                && measurement.attributes()
                                    .get(BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY)
                                    .equals(BccUploadMetrics.bccSizeBucket(blobSpec.blobSize()))
                        )
                        .count(),
                    is(1L)
                );
            }

            // requested bytes counter: one measurement per blob with the requested range length and BCC size bucket label
            List<Measurement> requestedBytesMeasurements = recordingMeterRegistry.getRecorder()
                .getMeasurements(
                    InstrumentType.LONG_COUNTER,
                    SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_REQUESTED_BYTES_TOTAL_METRIC
                );
            assertThat(requestedBytesMeasurements, hasSize(numBlobs));
            Comparator<Map.Entry<Long, String>> byValueThenBucket = Comparator.<Map.Entry<Long, String>, Long>comparing(Map.Entry::getKey)
                .thenComparing(Map.Entry::getValue);
            assertThat(
                requestedBytesMeasurements.stream()
                    .map(m -> Map.entry(m.getLong(), m.attributes().get(BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY).toString()))
                    .sorted(byValueThenBucket)
                    .toList(),
                equalTo(
                    blobSpecs.stream()
                        .map(spec -> Map.entry(spec.endOffset(), BccUploadMetrics.bccSizeBucket(spec.blobSize())))
                        .sorted(byValueThenBucket)
                        .toList()
                )
            );

            // page-aligned bytes counter: one measurement per blob carrying the warmer-type label
            List<Measurement> pageAlignedBytesMeasurements = recordingMeterRegistry.getRecorder()
                .getMeasurements(
                    InstrumentType.LONG_COUNTER,
                    SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_PAGE_ALIGNED_BYTES_TOTAL_METRIC
                );
            assertThat(pageAlignedBytesMeasurements, hasSize(numBlobs));
            for (var measurement : pageAlignedBytesMeasurements) {
                assertThat(
                    measurement.attributes(),
                    equalTo(
                        Map.of(
                            "prewarming_type",
                            SharedBlobCacheWarmingService.Type.SEARCH.name(),
                            "es_prewarming_type",
                            SharedBlobCacheWarmingService.Type.SEARCH.name(),
                            SharedBlobCacheWarmingService.WARMING_TYPE_ATTRIBUTE_KEY,
                            "offline"
                        )
                    )
                );
            }
            assertThat(
                pageAlignedBytesMeasurements.stream().mapToLong(Measurement::getLong).sorted().boxed().toList(),
                equalTo(
                    blobSpecs.stream()
                        .mapToLong(spec -> BlobCacheUtils.roundUpToAlignedSize(spec.endOffset(), SharedBytes.PAGE_SIZE))
                        .sorted()
                        .boxed()
                        .toList()
                )
            );
        }
    }

    public void testWarmSearchBlobByteRangeTaskMetrics() throws Exception {
        final long primaryTerm = randomLongBetween(1, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long cacheSizeBytes = ByteSizeValue.ofMb(9).getBytes();
        final int numBlobs = randomIntBetween(2, 5);
        final var capturedTasks = new ArrayList<AbstractWarmingTask>();
        final var readBlocker = new CountDownLatch(1);
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                recordingMeterRegistry
            ) {
                @Override
                protected Settings nodeSettings() {
                    return Settings.builder()
                        .put(super.nodeSettings())
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(cacheSizeBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                        .build();
                }

                @Override
                protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                    StatelessSharedBlobCacheService cacheService,
                    ThreadPool threadPool,
                    TelemetryProvider telemetryProvider,
                    ClusterSettings clusterSettings,
                    WarmingRatioProvider warmingRatioProvider,
                    SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
                ) {
                    return new SharedBlobCacheWarmingService(
                        cacheService,
                        threadPool,
                        telemetryProvider(recordingMeterRegistry),
                        clusterSettings,
                        searchRecoveryTimeoutCalculationService
                    ) {
                        // Capture tasks instead of submitting them so we control exactly when each starts.
                        @Override
                        protected void scheduleWarmingTask(AbstractWarmingTask task) {
                            capturedTasks.add(task);
                        }
                    };
                }

                @Override
                protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
                    // Always use the object-store reader so warming proceeds through the blob container.
                    return new CacheBlobReaderService(
                        nodeSettings,
                        cacheService,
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
                            LongConsumer totalBytesReadFromObjectStore,
                            LongConsumer totalBytesReadFromIndexing,
                            BlobCacheMetrics.CachePopulationReason cachePopulationReason,
                            Executor objectStoreFetchExecutor,
                            String fileName,
                            boolean speculativeFill
                        ) {
                            return new ObjectStoreCacheBlobReader(
                                blobContainer.apply(blob.primaryTerm()),
                                blob.blobName(),
                                cacheService.getRangeSize(),
                                objectStoreFetchExecutor
                            );
                        }
                    };
                }

                @Override
                public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                    // Stall every readBlob until readBlocker is released so that tasks remain in
                    // the running state long enough for us to assert the non-zero counter value.
                    return new FilterBlobContainer(FakeStatelessNode.syntheticBytesContainer(innerContainer)) {
                        @Override
                        public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length)
                            throws IOException {
                            safeAwait(readBlocker);
                            return super.readBlob(purpose, blobName, position, length);
                        }

                        @Override
                        protected BlobContainer wrapChild(BlobContainer child) {
                            return child;
                        }
                    };
                }
            }
        ) {
            final var indexShard = mockSearchShard(fakeNode);

            final Map<BccBlob, SharedBlobCacheWarmingService.WarmTarget> warmTargets = new HashMap<>();
            for (int i = 0; i < numBlobs; i++) {
                final long gen = i + 1L;
                final long blobSize = randomLongBetween(1, 1024 * 1024);
                final long endOffset = randomLongBetween(1, blobSize);
                warmTargets.put(
                    new BccBlob(BccBlob.blobNameFromGeneration(gen), new PrimaryTermAndGeneration(primaryTerm, gen)),
                    SharedBlobCacheWarmingService.WarmTarget.withUnknownTimestamp(endOffset, blobSize)
                );
            }

            PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
            fakeNode.warmingService.warmBlobOffsets(
                indexShard,
                fakeNode.searchDirectory,
                warmTargets,
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmListener
            );

            // warmBlobOffsets schedules tasks synchronously, so all numBlobs tasks are already captured.
            // No task has started yet: enqueued == numBlobs, running == 0.
            int enqueuedCount = numBlobs;
            assertThat(capturedTasks.size(), equalTo(enqueuedCount));
            assertThat(
                "enqueued must equal number of blobs before any task starts",
                measurementsTotal(
                    recordingMeterRegistry,
                    InstrumentType.LONG_UP_DOWN_COUNTER,
                    SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC
                ),
                equalTo((long) enqueuedCount)
            );

            // Execute the captured tasks. onResponse calls deque() synchronously (enqueued-=1, running+=1),
            // then dispatches the actual reads asynchronously. readBlocker keeps those reads stalled,
            // so the running counter stays elevated until we release it.
            int runningCount = 0;
            for (var task : capturedTasks) {
                task.onResponse(() -> {});
                assertThat(
                    measurementsTotal(
                        recordingMeterRegistry,
                        InstrumentType.LONG_UP_DOWN_COUNTER,
                        SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_RUNNING_CURRENT_METRIC
                    ),
                    equalTo((long) ++runningCount)
                );
                assertThat(
                    "enqueued must equal number of blobs before any task starts",
                    measurementsTotal(
                        recordingMeterRegistry,
                        InstrumentType.LONG_UP_DOWN_COUNTER,
                        SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC
                    ),
                    equalTo((long) --enqueuedCount)
                );
            }

            // Unblock all reads; tasks complete and counters return to zero.
            readBlocker.countDown();
            safeGet(warmListener);

            assertThat(
                "enqueued must return to zero after all tasks complete",
                measurementsTotal(
                    recordingMeterRegistry,
                    InstrumentType.LONG_UP_DOWN_COUNTER,
                    SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_ENQUEUED_CURRENT_METRIC
                ),
                equalTo(0L)
            );
            assertThat(
                "running must return to zero after all tasks complete",
                measurementsTotal(
                    recordingMeterRegistry,
                    InstrumentType.LONG_UP_DOWN_COUNTER,
                    SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_RUNNING_CURRENT_METRIC
                ),
                equalTo(0L)
            );
            assertThat(
                "done counter must equal the number of warmed blobs",
                recordingMeterRegistry.getRecorder()
                    .getMeasurements(
                        InstrumentType.LONG_COUNTER,
                        SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_BCC_BLOBS_DONE_TOTAL_METRIC
                    )
                    .stream()
                    .mapToLong(Measurement::getLong)
                    .sum(),
                equalTo((long) numBlobs)
            );
        }
    }

    private static long measurementsTotal(RecordingMeterRegistry registry, InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name).stream().mapToLong(Measurement::getLong).sum();
    }

    public void testShardRecoveryWarmingPropagatesTimestamp() throws Exception {
        final long primaryTerm = randomLongBetween(1, 42);
        final long regionSizeInBytes = SharedBytes.PAGE_SIZE;
        final long knownTimestamp = randomLongBetween(1, Long.MAX_VALUE);
        final Map<CapturedRegion, Long> capturedTimestamps = new ConcurrentHashMap<>();
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            FakeStatelessNode fakeNode = createMaybeFetchRangeCapturingFakeNode(
                primaryTerm,
                regionSizeInBytes,
                capturedTimestamps,
                recordingMeterRegistry
            )
        ) {
            var indexCommits = fakeNode.generateIndexCommitsWithoutCompoundFiles(randomIntBetween(1, 5));
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            // Mirror recovery: build the BCC first, then a single updateCommit with file ranges.
            for (StatelessCommitRef statelessCommitRef : indexCommits) {
                assertTrue(vbcc.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            vbcc.freeze();

            final StatelessCompoundCommit lastCommit = vbcc.getFrozenBatchedCompoundCommit().lastCompoundCommit();
            final var timestampRange = new TimestampFieldValueRange(knownTimestamp, knownTimestamp);
            final Map<String, BlobFileRanges> timestampOverride = new HashMap<>();
            // Artificially stamp every file in the recovered commit with the same known timestamp so we can assert deterministically.
            for (var entry : lastCommit.commitFiles().entrySet()) {
                timestampOverride.put(entry.getKey(), new BlobFileRanges(entry.getValue(), timestampRange));
            }
            fakeNode.searchDirectory.updateCommit(lastCommit, timestampOverride);

            final IndexShard indexShard = mockIndexShard(fakeNode);
            final PlainActionFuture<Void> warmListener = new PlainActionFuture<>();
            // warmCacheForShardOpen(SEARCH) runs only the ShardWarmer recovery prewarming, which warms region 0 of every segment via
            // maybeFetchRange (the call we capture).
            fakeNode.warmingService.warmCacheForShardOpen(
                SEARCH,
                indexShard,
                lastCommit,
                fakeNode.searchDirectory,
                false,
                NO_RECOVERY_WAIT_TO_CANCEL,
                warmListener
            );
            safeGet(warmListener);
            assertWarmingDurationMetricRecorded(
                recordingMeterRegistry,
                Map.of(
                    "es_primary_shard",
                    true,
                    "es_prewarming_type",
                    SharedBlobCacheWarmingService.Type.SEARCH.name(),
                    SharedBlobCacheWarmingService.WARMING_TYPE_ATTRIBUTE_KEY,
                    "headerFooter"
                )
            );

            assertFalse("ShardWarmer recovery prewarming should have warmed at least one region", capturedTimestamps.isEmpty());
            for (var entry : capturedTimestamps.entrySet()) {
                assertThat(
                    "ShardWarmer-warmed blob " + entry.getKey() + " should be fetched with the per-CC timestamp",
                    entry.getValue(),
                    equalTo(knownTimestamp)
                );
            }
        }
    }

    record CapturedRegion(FileCacheKey key, int region) {}

    private FakeStatelessNode createMaybeFetchRangeCapturingFakeNode(
        long primaryTerm,
        long regionSizeInBytes,
        Map<CapturedRegion, Long> capturedTimestamps,
        RecordingMeterRegistry recordingMeterRegistry
    ) throws IOException {
        return new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            recordingMeterRegistry
        ) {
            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider(recordingMeterRegistry),
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                );
            }

            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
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
                    new DefaultEvictionPolicy<>(),
                    System::nanoTime,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                ) {
                    @Override
                    public void maybeFetchRange(
                        FileCacheKey cacheKey,
                        int region,
                        ByteRange range,
                        long blobLength,
                        SharedBlobCacheService.RangeMissingHandler writer,
                        Executor fetchExecutor,
                        long timestampMillis,
                        boolean awaitPendingFill,
                        ActionListener<Boolean> listener
                    ) {
                        // Capture the timestamp the ShardWarmer passes for this region and short-circuit, so no real region fill happens
                        capturedTimestamps.put(new CapturedRegion(cacheKey, region), timestampMillis);
                        listener.onResponse(false);
                    }
                };
            }
        };
    }

    private FakeStatelessNode createCacheCapturingFakeNode(
        long primaryTerm,
        long regionSizeInBytes,
        EvictionPolicy<FileCacheKey> capturingPolicy,
        RecordingMeterRegistry recordingMeterRegistry
    ) throws IOException {
        return new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            recordingMeterRegistry
        ) {
            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider(recordingMeterRegistry),
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                );
            }

            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), "2MB")
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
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
        };
    }

    private FakeStatelessNode createFakeNode(long primaryTerm) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                Settings settings = super.nodeSettings();
                return Settings.builder()
                    .put(settings)
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), "2MB")
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), "64KB")
                    .build();
            }
        };
    }

    private void appendCommitsToVbcc(
        VirtualBatchedCompoundCommit virtualBatchedCompoundCommit,
        SearchDirectory searchDirectory,
        List<StatelessCommitRef> commits
    ) {
        for (StatelessCommitRef statelessCommitRef : commits) {
            assertTrue(virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            var pendingCompoundCommits = VirtualBatchedCompoundCommitTestUtils.getPendingStatelessCompoundCommits(
                virtualBatchedCompoundCommit
            );
            StatelessCompoundCommit latestCommit = pendingCompoundCommits.get(pendingCompoundCommits.size() - 1);
            searchDirectory.updateCommit(latestCommit);
        }
    }

    private static TelemetryProvider telemetryProvider(MeterRegistry meterRegistry) {
        return new TelemetryProvider() {
            @Override
            public Tracer getTracer() {
                return Tracer.NOOP;
            }

            @Override
            public MeterRegistry getMeterRegistry() {
                return meterRegistry;
            }

            @Override
            public HttpServerInstrumentation getHttpServerInstrumentation() {
                return HttpServerInstrumentation.NOOP;
            }

            @Override
            public void attemptFlush() {}
        };
    }

    private static void assertWarmingDurationMetricRecorded(RecordingMeterRegistry meterRegistry, Map<String, Object> expectedLabels) {
        List<Measurement> measurements = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_DURATION_METRIC);
        assertThat(measurements, hasSize(1));
        Measurement measurement = measurements.get(0);
        assertThat(measurement.getDouble(), greaterThanOrEqualTo(0.0));
        assertThat(measurement.attributes(), equalTo(expectedLabels));
    }

    /// The search recovery warm durations recorded so far, one per recovery whose warming has finished
    private static List<Measurement> searchRecoveryWarmDurations(RecordingMeterRegistry meterRegistry) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARM_DURATION_METRIC);
    }

    public void testMergeWarmingRecordsDurationMetric() throws Exception {
        final long primaryTerm = randomLongBetween(1, 42);
        RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
        try (
            var fakeNode = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                null
            ) {
                @Override
                protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                    StatelessSharedBlobCacheService cacheService,
                    ThreadPool threadPool,
                    TelemetryProvider telemetryProvider,
                    ClusterSettings clusterSettings,
                    WarmingRatioProvider warmingRatioProvider,
                    SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
                ) {
                    return new SharedBlobCacheWarmingService(
                        cacheService,
                        threadPool,
                        telemetryProvider(recordingMeterRegistry),
                        clusterSettings,
                        searchRecoveryTimeoutCalculationService
                    );
                }
            }
        ) {
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            fakeNode.warmingService.warmCacheMerge(
                "test-merge",
                fakeNode.shardId,
                fakeNode.indexingStore,
                List.of(),
                fileName -> null,
                () -> false,
                future
            );
            safeGet(future);
            assertWarmingDurationMetricRecorded(
                recordingMeterRegistry,
                Map.of(
                    "es_prewarming_type",
                    SharedBlobCacheWarmingService.Type.INDEXING_MERGE.name(),
                    SharedBlobCacheWarmingService.WARMING_TYPE_ATTRIBUTE_KEY,
                    "merge"
                )
            );

            // page-aligned bytes counter carries the warmer-type label (value is 0 since no files are warmed)
            List<Measurement> pageAlignedBytesMeasurements = recordingMeterRegistry.getRecorder()
                .getMeasurements(
                    InstrumentType.LONG_COUNTER,
                    SharedBlobCacheWarmingService.BLOB_CACHE_WARMING_PAGE_ALIGNED_BYTES_TOTAL_METRIC
                );
            assertThat(pageAlignedBytesMeasurements, hasSize(1));
            assertThat(pageAlignedBytesMeasurements.get(0).getLong(), equalTo(0L));
            assertThat(
                pageAlignedBytesMeasurements.get(0).attributes(),
                equalTo(
                    Map.of(
                        "prewarming_type",
                        SharedBlobCacheWarmingService.Type.INDEXING_MERGE.name(),
                        "es_prewarming_type",
                        SharedBlobCacheWarmingService.Type.INDEXING_MERGE.name(),
                        SharedBlobCacheWarmingService.WARMING_TYPE_ATTRIBUTE_KEY,
                        "merge"
                    )
                )
            );
        }
    }

    public void testAbstractWarmingTaskComparison() {
        var highPriorityTypes = Set.of(Type.INDEXING_BCC_HEADER_PREWARM, Type.INDEXING_EARLY, Type.INDEXING);
        var normalPriorityTypes = Arrays.stream(Type.values()).collect(Collectors.toSet());
        normalPriorityTypes.remove(Type.INDEXING_MERGE);
        normalPriorityTypes.removeAll(highPriorityTypes);

        var queue = new PriorityQueue<MyTask>();

        var task1 = new MyTask(randomFrom(normalPriorityTypes), 500);
        queue.add(task1);
        var task2 = new MyTask(randomFrom(normalPriorityTypes), randomLongBetween(0, 499));
        queue.add(task2);
        var task3 = new MyTask(randomFrom(normalPriorityTypes), randomLongBetween(501, Long.MAX_VALUE));
        queue.add(task3);
        var task4 = new MyTask(Type.INDEXING_MERGE, randomLongBetween(1, Long.MAX_VALUE));
        queue.add(task4);
        var task5 = new MyTask(Type.INDEXING_MERGE, 0);
        queue.add(task5);
        // We don't explicitly handle overflow in position.
        var task6 = new MyTask(randomFrom(normalPriorityTypes), randomLongBetween(Long.MIN_VALUE, -1));
        queue.add(task6);
        var task7 = new MyTask(randomFrom(highPriorityTypes), randomLongBetween(1, Long.MAX_VALUE));
        queue.add(task7);
        var task8 = new MyTask(randomFrom(highPriorityTypes), 0);
        queue.add(task8);

        assertEquals(
            List.of(task8, task7, task6, task2, task1, task3, task5, task4),
            Stream.generate(queue::poll).takeWhile(Objects::nonNull).toList()
        );
    }

    private static WarmSearchBlobRegionTask regionFetch(Type type, long blobOffset, long position) {
        return new WarmSearchBlobRegionTask(type, blobOffset, position, regionListener -> {}, ActionListener.noop());
    }

    /**
     * The fetches of the regions of the byte range warming tasks wait in an ordered runner. The fetch of a region at the start of its blob
     * goes before the fetch of a region deeper in a blob, whichever blob it is, and otherwise it keeps its submission order, so files
     * interleave. The fetch of a higher priority type goes first whatever its blob offset.
     */
    public void testWarmByteRangeRegionFetchesAreOrderedByBlobOffsetThenSubmission() {
        final var type = randomFrom(Type.SEARCH, Type.INDEXING_MERGE);
        final var fetches = List.of(
            regionFetch(type, 4096, 1),
            regionFetch(type, 0, 2),
            regionFetch(type, 0, 3),
            regionFetch(type, 1024, 4),
            regionFetch(Type.INDEXING, Long.MAX_VALUE, 5)
        );
        final var queue = new PriorityQueue<>(shuffledList(fetches));

        assertThat(
            Stream.generate(queue::poll).takeWhile(Objects::nonNull).toList(),
            equalTo(List.of(fetches.get(4), fetches.get(1), fetches.get(2), fetches.get(3), fetches.get(0)))
        );
    }

    /// A task that does not override the blob offset has a blob offset of 0, so it ties with a region fetch at the start of its blob,
    /// and they are then ordered by position, while a region fetch deeper in a blob goes after it whatever its position.
    public void testDefaultBlobOffsetOfWarmingTaskTiesWithRegionFetchAtBlobStart() {
        final var type = randomFrom(Type.SEARCH, Type.INDEXING_MERGE);
        final var task = new MyTask(type, 2);
        final var earlierRegionFetch = regionFetch(type, 0, 1);
        final var laterRegionFetch = regionFetch(type, 0, 3);
        final var deeperRegionFetch = regionFetch(type, 1024, 0);

        final var queue = new PriorityQueue<>(shuffledList(task, earlierRegionFetch, laterRegionFetch, deeperRegionFetch));

        assertThat(
            Stream.generate(queue::poll).takeWhile(Objects::nonNull).toList(),
            equalTo(List.of(earlierRegionFetch, task, laterRegionFetch, deeperRegionFetch))
        );
    }

    private static WarmSearchBlobRegionTask recordingFetch(List<String> events, Consumer<ActionListener<Boolean>> regionFetch) {
        return new WarmSearchBlobRegionTask(
            randomFrom(Type.values()),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            regionFetch,
            ActionListener.wrap(fetched -> events.add("listener " + fetched), e -> events.add("listener failed " + e.getMessage()))
        );
    }

    /// The listener is completed before the slot is released, so the next region cannot start before this one's result is recorded.
    public void testWarmSearchBlobRegionTaskReleasesItsSlotAfterCompletingItsListener() {
        final var events = new ArrayList<String>();
        final boolean fetched = randomBoolean();
        final var fetch = recordingFetch(events, regionListener -> {
            events.add("fetch");
            regionListener.onResponse(fetched);
        });

        fetch.onResponse(() -> events.add("released"));

        assertThat(events, equalTo(List.of("fetch", "listener " + fetched, "released")));
    }

    public void testWarmSearchBlobRegionTaskReleasesItsSlotWhenTheRegionFetchFails() {
        final var events = new ArrayList<String>();
        final var fetch = recordingFetch(events, regionListener -> regionListener.onFailure(new IOException("fetch failed")));

        fetch.onResponse(() -> events.add("released"));

        assertThat(events, equalTo(List.of("listener failed fetch failed", "released")));
    }

    public void testWarmSearchBlobRegionTaskCompletesItsListenerWhenItCouldNotBeRun() {
        final var events = new ArrayList<String>();
        final var fetch = recordingFetch(events, regionListener -> events.add("fetch"));

        fetch.onFailure(new EsRejectedExecutionException("rejected"));

        assertThat(events, equalTo(List.of("listener failed rejected")));
    }

    public void testPrioritizationOfWarmingTasks() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                Settings settings = super.nodeSettings();
                return Settings.builder()
                    .put(settings)
                    // Override to be able to block the thread pool easily.
                    .put("stateless.stateless_prewarm_thread_pool.core", 1)
                    .put("stateless.stateless_prewarm_thread_pool.max", 1)
                    .build();
            }
        }) {

            var warmingService = fakeNode.warmingService;

            // We want to force the warming tasks that we assert on to go into the queue of the task runner.
            // That way we'll verify their order in the queue.
            // The number of concurrent tasks in the rask runner is one more than the max number of threads in the pool
            // so to control the scheduling we need two tasks.

            // This task occupies the first available slot in the task runner.
            var taskRunnerLatch1 = new CountDownLatch(1);
            var taskRunnerBlocker1 = new AbstractWarmingTask(INDEXING, 1) {
                @Override
                public void onResponse(Releasable releasable) {
                    try (releasable) {
                        safeAwait(taskRunnerLatch1);
                    }
                }

                @Override
                public void onFailure(Exception e) {}
            };
            warmingService.scheduleWarmingTask(taskRunnerBlocker1);

            // This task occupies the second and last available slot in the task runner.
            var taskRunnerLatch2 = new CountDownLatch(1);
            var taskRunnerBlocker2 = new AbstractWarmingTask(INDEXING, 1) {
                @Override
                public void onResponse(Releasable releasable) {
                    try (releasable) {
                        safeAwait(taskRunnerLatch2);
                    }
                }

                @Override
                public void onFailure(Exception e) {}
            };
            warmingService.scheduleWarmingTask(taskRunnerBlocker2);

            // Now we can submit warming tasks with different priorities which will be added
            // to the task runner queue.

            var indexCommits = fakeNode.generateIndexCommitsWithoutCompoundFiles(randomIntBetween(1, 5));
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            appendCommitsToVbcc(vbcc, fakeNode.searchDirectory, indexCommits);
            vbcc.freeze();

            var indexBlobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                indexBlobContainer.writeBlobAtomic(
                    OperationPurpose.INDICES,
                    vbcc.getBlobName(),
                    vbccInputStream,
                    vbcc.getTotalSizeInBytes(),
                    true
                );
            }

            StatelessCompoundCommit lastCommit = vbcc.getFrozenBatchedCompoundCommit().lastCompoundCommit();
            Map.Entry<String, BlobLocation> someFile = lastCommit.commitFiles().entrySet().stream().findFirst().get();

            // Merge warming is submitted first but will be executed last.
            SegmentInfo info = new SegmentInfo(
                fakeNode.indexingDirectory,
                Version.LATEST,
                Version.LATEST,
                "_segment1",
                Integer.MAX_VALUE,
                false,
                false,
                null,
                Map.of(),
                new byte[16],
                Map.of(),
                null
            );
            info.setFiles(List.of(someFile.getKey()));
            var segmentCommitInfo = new SegmentCommitInfo(info, 0, 0, -1L, -1L, -1L, new byte[16]);

            var mergeWarmFuture = new PlainActionFuture<Void>();
            warmingService.warmCacheMerge(
                "test-merge",
                fakeNode.shardId,
                fakeNode.indexingStore,
                List.of(segmentCommitInfo),
                fileName -> someFile.getValue(),
                () -> false,
                mergeWarmFuture
            );

            IndexShard indexShard = mockIndexShard(fakeNode);
            var nonMergeWarmListener = SubscribableListener.<Void>newForked(
                l -> warmingService.warmCacheForShardOpen(
                    randomValueOtherThanMany(t -> t == Type.INDEXING_MERGE || t == SEARCH, () -> randomFrom(Type.values())),
                    indexShard,
                    lastCommit,
                    fakeNode.indexingDirectory.getBlobStoreCacheDirectory(),
                    false,
                    NO_RECOVERY_WAIT_TO_CANCEL,
                    l
                )
            );

            nonMergeWarmListener.addListener(new ActionListener<>() {
                @Override
                public void onResponse(Void o) {
                    // This should be executed before releasing a slot in the task runner
                    // so this should be always false.
                    assertFalse(mergeWarmFuture.isDone());
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e);
                }
            });

            // This completes the `taskRunnerBlocker1` which means there is now one free
            // slot in the task runner.
            // Now the head task of the queue will be executed.
            taskRunnerLatch1.countDown();

            // Once we unblock the thread pool, we expect the task that is executed first to have correct priority.
            safeAwait(nonMergeWarmListener);

            taskRunnerLatch2.countDown();
            safeGet(mergeWarmFuture);
        }
    }

    public void testCancellationOfMergeWarmingTasks() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                Settings settings = super.nodeSettings();
                return Settings.builder()
                    .put(settings)
                    // Override to be able to block the thread pool easily.
                    .put("stateless.stateless_prewarm_thread_pool.core", 1)
                    .put("stateless.stateless_prewarm_thread_pool.max", 1)
                    // Ensure there are free regions in the cache to execute warming.
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), "2MB")
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), "64KB")
                    .build();
            }
        }) {
            var warmingService = fakeNode.warmingService;

            var indexCommits = fakeNode.generateIndexCommitsWithoutCompoundFiles(randomIntBetween(1, 5));
            var vbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "fake-node-id",
                primaryTerm,
                indexCommits.get(0).getGeneration(),
                (v) -> null,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            appendCommitsToVbcc(vbcc, fakeNode.searchDirectory, indexCommits);
            vbcc.freeze();

            var indexBlobContainer = fakeNode.getShardContainer();
            try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                indexBlobContainer.writeBlobAtomic(
                    OperationPurpose.INDICES,
                    vbcc.getBlobName(),
                    vbccInputStream,
                    vbcc.getTotalSizeInBytes(),
                    true
                );
            }

            StatelessCompoundCommit lastCommit = vbcc.getFrozenBatchedCompoundCommit().lastCompoundCommit();
            Map.Entry<String, BlobLocation> someFile = lastCommit.commitFiles().entrySet().stream().findFirst().get();

            SegmentInfo info = new SegmentInfo(
                fakeNode.indexingDirectory,
                Version.LATEST,
                Version.LATEST,
                "_segment1",
                Integer.MAX_VALUE,
                false,
                false,
                null,
                Map.of(),
                new byte[16],
                Map.of(),
                null
            );
            info.setFiles(List.of(someFile.getKey()));
            var segmentCommitInfo = new SegmentCommitInfo(info, 0, 0, -1L, -1L, -1L, new byte[16]);

            var threadPoolBlocker = new CountDownLatch(1);
            fakeNode.threadPool.executor(StatelessThreadPools.PREWARM_THREAD_POOL).submit(() -> safeAwait(threadPoolBlocker));

            var mergeWarmFuture = new PlainActionFuture<Void>();
            warmingService.warmCacheMerge(
                "test-merge",
                fakeNode.shardId,
                fakeNode.indexingStore,
                List.of(segmentCommitInfo),
                fileName -> someFile.getValue(),
                () -> true, // merge is cancelled
                mergeWarmFuture
            );

            // Warming is complete even though the prewarm thread pool is blocked.
            safeGet(mergeWarmFuture);

            threadPoolBlocker.countDown();
        }
    }

    public void testMergeWarmingSchedulesOneTaskPerRegion() throws IOException {
        assertMergeWarmingSchedulesOneTaskPerRegion(
            primaryTerm -> new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(primaryTerm, 1))
        );
    }

    /**
     * Files of a merged segment can be stored in a {@link MergeBlob}: warming them for a merge must not assume the blob is {@link BccBlob}
     */
    public void testMergeWarmingSchedulesOneTaskPerRegionForMergeBlob() throws IOException {
        assertMergeWarmingSchedulesOneTaskPerRegion(primaryTerm -> new MergeBlob(MergeBlob.blobName(StringHelper.randomId()), primaryTerm));
    }

    private void assertMergeWarmingSchedulesOneTaskPerRegion(LongFunction<Blob> blobSupplier) throws IOException {
        var primaryTerm = 1;
        var warmingTasks = new ArrayList<AbstractWarmingTask>();
        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider,
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                ) {
                    @Override
                    protected void scheduleWarmingTask(AbstractWarmingTask task) {
                        warmingTasks.add(task);
                        super.scheduleWarmingTask(task);
                    }
                };
            }
        }) {
            var fileName = "_segment1.si";
            var segmentInfo = new SegmentInfo(
                fakeNode.indexingDirectory,
                Version.LATEST,
                Version.LATEST,
                "_segment1",
                Integer.MAX_VALUE,
                false,
                false,
                null,
                Map.of(),
                new byte[16],
                Map.of(),
                null
            );
            segmentInfo.setFiles(List.of(fileName));
            var segmentCommitInfo = new SegmentCommitInfo(segmentInfo, 0, 0, -1L, -1L, -1L, new byte[16]);

            int regionCount = randomIntBetween(2, 5);
            var blobLocation = new BlobLocation(
                blobSupplier.apply(primaryTerm),
                0,
                (long) regionCount * fakeNode.sharedCacheService.getRegionSize()
            );
            var mergeWarmFuture = new PlainActionFuture<Void>();
            fakeNode.warmingService.warmCacheMerge(
                "test-merge",
                fakeNode.shardId,
                fakeNode.indexingStore,
                List.of(segmentCommitInfo),
                ignored -> blobLocation,
                () -> false,
                mergeWarmFuture
            );
            assertThat(warmingTasks, hasSize(regionCount));
            safeGet(mergeWarmFuture);
        }
    }

    /**
     * The header read waits on the range claimed by the region 0 prewarm, so it fails when that fill fails, as any read waiting on a
     * range filled by someone else would.
     */
    public void testBccHeaderReadFailsWhenTheRegion0PrewarmFillingItsRangeFails() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        final var failure = new IOException("simulated prewarm failure");
        final UnaryOperator<BlobContainer> failReadsOnThePrewarmPool = container -> new FilterBlobContainer(container) {
            @Override
            protected BlobContainer wrapChild(BlobContainer child) {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length) throws IOException {
                if (StatelessThreadPools.PREWARM_THREAD_POOL.equals(EsExecutors.executorName(Thread.currentThread()))) {
                    throw failure;
                }
                return super.readBlob(purpose, blobName, position, length);
            }
        };
        try (var fakeNode = newBccHeaderReadNode(primaryTerm, true, failReadsOnThePrewarmPool)) {
            // a single blob, otherwise the read goes on to the next blob once the first one fails and waits on the blocked shard read pool
            final var lastCommit = uploadBccs(fakeNode, primaryTerm, 1).lastCompoundCommit();
            final var directory = IndexBlobStoreCacheDirectory.unwrapDirectory(fakeNode.indexingDirectory);

            final Set<BccBlob> lastCommitBlobFiles = new HashSet<>();
            for (Blob blob : lastCommit.getBlobs()) {
                // TODO(merge-blobs) Ignoring merge blobs here until the feature is fully supported
                if (blob instanceof BccBlob bccBlob) {
                    lastCommitBlobFiles.add(bccBlob);
                }
            }

            final var releaseShardRead = blockShardReadPool(fakeNode);
            try {
                final var readFuture = readReferencedCompoundCommitsOnGeneric(fakeNode, lastCommit, directory);
                assertBusy(() -> assertThat(queuedShardReadTasks(fakeNode.threadPool), greaterThan(0L)));

                final var warmFuture = new PlainActionFuture<Void>();
                fakeNode.warmingService.warmCacheForBCCHeadersRead(mockIndexShard(fakeNode), directory, lastCommitBlobFiles, warmFuture);
                assertThat(causedBy(expectThrows(AssertionError.class, () -> safeGet(warmFuture)), failure), is(true));
                assertThat(causedBy(expectThrows(AssertionError.class, () -> safeGet(readFuture)), failure), is(true));
            } finally {
                releaseShardRead.countDown();
            }
        }
    }

    private FakeStatelessNode newBccHeaderReadNode(
        long primaryTerm,
        boolean singleShardReadThread,
        UnaryOperator<BlobContainer> blobContainerDecorator
    ) throws IOException {
        final long regionSizeInBytes = ByteSizeValue.ofKb(256).getBytes();
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                final var settings = Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(4))
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes))
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(regionSizeInBytes));
                if (singleShardReadThread) {
                    settings.put(StatelessThreadPools.SHARD_READ_THREAD_POOL_SETTING + ".core", 1)
                        .put(StatelessThreadPools.SHARD_READ_THREAD_POOL_SETTING + ".max", 1);
                }
                return settings.build();
            }

            @Override
            protected BlobContainer getBlobContainer(ObjectStoreService objectStoreService, ShardId shardId, long term) {
                return blobContainerDecorator.apply(super.getBlobContainer(objectStoreService, shardId, term));
            }
        };
    }

    /**
     * Occupies the only thread of the shard read pool until the returned latch is counted down.
     */
    private static CountDownLatch blockShardReadPool(FakeStatelessNode fakeNode) {
        final var shardReadBlocked = new CountDownLatch(1);
        final var releaseShardRead = new CountDownLatch(1);
        fakeNode.threadPool.executor(StatelessThreadPools.SHARD_READ_THREAD_POOL).execute(() -> {
            shardReadBlocked.countDown();
            safeAwait(releaseShardRead);
        });
        safeAwait(shardReadBlocked);
        return releaseShardRead;
    }

    private static PlainActionFuture<Void> readReferencedCompoundCommitsOnGeneric(
        FakeStatelessNode fakeNode,
        StatelessCompoundCommit lastCommit,
        IndexBlobStoreCacheDirectory directory
    ) {
        final var readFuture = new PlainActionFuture<Void>();
        fakeNode.threadPool.generic()
            .execute(
                () -> ObjectStoreService.readReferencedCompoundCommitsUsingCache(
                    lastCommit.commitFiles(),
                    null,
                    directory,
                    IOContext.DEFAULT,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    referencedCC -> {},
                    (blobFile, bccSize) -> {},
                    readFuture
                )
            );
        return readFuture;
    }

    private static long queuedShardReadTasks(ThreadPool threadPool) {
        for (var stats : threadPool.stats()) {
            if (StatelessThreadPools.SHARD_READ_THREAD_POOL.equals(stats.name())) {
                return stats.queue();
            }
        }
        throw new AssertionError("no stats for " + StatelessThreadPools.SHARD_READ_THREAD_POOL);
    }

    private static boolean causedBy(Throwable throwable, Throwable cause) {
        for (Throwable t = throwable; t != null; t = t.getCause()) {
            if (t == cause) {
                return true;
            }
        }
        return false;
    }

    /**
     * A BCC header read that misses the cache claims the gaps on the shard read pool, and the blob is then fetched by that same task:
     * it must not dispatch the fetch to the shard read pool a second time.
     */
    public void testColdBccHeaderReadRunsAsOneShardReadTaskPerBlob() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);
        try (var fakeNode = newBccHeaderReadNode(primaryTerm, false, UnaryOperator.identity())) {
            final var lastCommit = uploadBccs(fakeNode, primaryTerm, randomIntBetween(1, 2)).lastCompoundCommit();
            final var directory = IndexBlobStoreCacheDirectory.unwrapDirectory(fakeNode.indexingDirectory);
            final long completedBefore = completedShardReadTasks(fakeNode.threadPool);

            safeGet(readReferencedCompoundCommitsOnGeneric(fakeNode, lastCommit, directory));

            final long blobs = lastCommit.getBlobs().size();
            assertBusy(() -> assertThat(completedShardReadTasks(fakeNode.threadPool) - completedBefore, equalTo(blobs)));
        }
    }

    private static long completedShardReadTasks(ThreadPool threadPool) {
        for (var stats : threadPool.stats()) {
            if (StatelessThreadPools.SHARD_READ_THREAD_POOL.equals(stats.name())) {
                return stats.completed();
            }
        }
        throw new AssertionError("no stats for " + StatelessThreadPools.SHARD_READ_THREAD_POOL);
    }

    private static BatchedCompoundCommit uploadBccs(FakeStatelessNode fakeNode, long primaryTerm, int bccCount) throws IOException {
        Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();
        BatchedCompoundCommit latestBcc = null;
        for (int i = 0; i < bccCount; i++) {
            var indexCommits = fakeNode.generateIndexCommits(
                randomIntBetween(1, 2), // Generate at most 6 commits so they don't get merged
                false, // no force-merge: old segments stay in earlier VBCC blobs so the last commit spans multiple blobs
                randomBoolean(),
                generation -> {}
            );
            try (
                var vbcc = new VirtualBatchedCompoundCommit(
                    fakeNode.shardId,
                    fakeNode.indexingStore.directory(),
                    "fake-node-id",
                    primaryTerm,
                    indexCommits.getFirst().getGeneration(),
                    uploadedBlobLocations::get,
                    ESTestCase::randomNonNegativeLong,
                    fakeNode.sharedCacheService.getRegionSize(),
                    randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
                )
            ) {
                for (StatelessCommitRef ref : indexCommits) {
                    assertTrue(vbcc.appendCommit(ref, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
                }
                vbcc.freeze();
                var indexBlobContainer = fakeNode.getShardContainer();
                try (var vbccInputStream = vbcc.getFrozenInputStreamForUpload()) {
                    indexBlobContainer.writeBlobAtomic(
                        OperationPurpose.INDICES,
                        vbcc.getBlobName(),
                        vbccInputStream,
                        vbcc.getTotalSizeInBytes(),
                        true
                    );
                }
                uploadedBlobLocations.putAll(vbcc.lastCompoundCommit().commitFiles());
                latestBcc = vbcc.getFrozenBatchedCompoundCommit();
            }
        }
        assertThat(latestBcc, is(notNullValue()));
        return latestBcc;
    }

    public void testMergeWarmingIsInterleavedWithRegion0Warming() throws IOException {
        var primaryTerm = 1;

        // test that interleaving between regions from merges and region-0 prewarmings can take place: to do so we store the execution order
        // of prewarmings and assert at the end that interleaving took place
        List<Type> warmingTaskRunnerExecutionOrder = Collections.synchronizedList(new ArrayList<>());

        // warmingTaskRunner executes at most 2 tasks at a time (see nodeSettings below), so we start with 2 merge-region tasks that start
        // and block
        var mergeStarted = new CountDownLatch(2);
        var mergeRelease = new Semaphore(0);

        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                Settings settings = super.nodeSettings();
                return Settings.builder()
                    .put(settings)
                    // warmingTaskRunner is set to have max running tasks of 1 + stateless_prewarm_thread_pool.max, so we set max to 1
                    // here, so we execute at most 2 tasks at a time
                    .put("stateless.stateless_prewarm_thread_pool.core", 1)
                    .put("stateless.stateless_prewarm_thread_pool.max", 1)
                    .build();
            }

            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider,
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                ) {
                    @Override
                    protected void scheduleWarmingTask(AbstractWarmingTask task) {
                        super.scheduleWarmingTask(new AbstractWarmingTask(task.type, task.position) {
                            @Override
                            public void onResponse(Releasable releasable) {
                                warmingTaskRunnerExecutionOrder.add(task.type);

                                if (task.type == INDEXING_MERGE) {
                                    mergeStarted.countDown();
                                    safeAcquire(mergeRelease);
                                }

                                task.onResponse(releasable);
                            }

                            @Override
                            public void onFailure(Exception e) {
                                task.onFailure(e);
                            }
                        });
                    }
                };
            }
        }) {
            var fileName = "_segment1.si";
            var segmentInfo = new SegmentInfo(
                fakeNode.indexingDirectory,
                Version.LATEST,
                Version.LATEST,
                "_segment1",
                Integer.MAX_VALUE,
                false,
                false,
                null,
                Map.of(),
                new byte[16],
                Map.of(),
                null
            );
            segmentInfo.setFiles(List.of(fileName));
            var segmentCommitInfo = new SegmentCommitInfo(segmentInfo, 0, 0, -1L, -1L, -1L, new byte[16]);

            // merge warming schedules one task per region, so we end up with 5 merge tasks for warming regions
            int regionCount = 5;
            var blobName = BccBlob.blobNameFromGeneration(1);
            var blobFile = new BccBlob(blobName, new PrimaryTermAndGeneration(primaryTerm, 1));
            var blobLocation = new BlobLocation(blobFile, 0, (long) regionCount * fakeNode.sharedCacheService.getRegionSize());
            var mergeWarmFuture = new PlainActionFuture<Void>();
            fakeNode.warmingService.warmCacheMerge(
                "test-merge",
                fakeNode.shardId,
                fakeNode.indexingStore,
                List.of(segmentCommitInfo),
                ignored -> blobLocation,
                () -> false,
                mergeWarmFuture
            );

            // wait until both the 2 merge tasks are running, while the remaining 3 are queued
            safeAwait(mergeStarted);

            // start the region-0 prewarming
            var indexShard = mockIndexShard(fakeNode);
            var directory = IndexBlobStoreCacheDirectory.unwrapDirectory(fakeNode.indexingDirectory);
            var region0Future = new PlainActionFuture<Void>();
            fakeNode.warmingService.warmCacheForBCCHeadersRead(indexShard, directory, Set.of(blobFile), region0Future);

            // only after we've started the region-0 prewarming we allow one of the 2 previous merge running tasks to complete
            // at this point we would have 1 merge-task ran, 1 running merge and 1 running region-0 task, and 3 queued merge tasks
            mergeRelease.release();
            safeGet(region0Future);

            // let the remaining merge tasks to run and complete
            mergeRelease.release(regionCount - 1);
            safeGet(mergeWarmFuture);

            // we started with prewarming 2 merge regions, then we had a region-0 prewarming that took place before the remaining queued 3
            // merge tasks
            assertThat(
                warmingTaskRunnerExecutionOrder,
                equalTo(
                    List.of(INDEXING_MERGE, INDEXING_MERGE, INDEXING_BCC_HEADER_PREWARM, INDEXING_MERGE, INDEXING_MERGE, INDEXING_MERGE)
                )
            );
        }
    }

    public void testWarmingTaskRunnerRecordsMetrics() throws Exception {
        final var recordingMeterRegistry = new RecordingMeterRegistry();
        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), 1) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    // runner limit is 1 + prewarm max threads, so with max=1 we can have 2 tasks running and the third task must queue
                    .put("stateless.stateless_prewarm_thread_pool.core", 1)
                    .put("stateless.stateless_prewarm_thread_pool.max", 1)
                    .build();
            }

            @Override
            protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
                StatelessSharedBlobCacheService cacheService,
                ThreadPool threadPool,
                TelemetryProvider telemetryProvider,
                ClusterSettings clusterSettings,
                WarmingRatioProvider warmingRatioProvider,
                SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
            ) {
                return new SharedBlobCacheWarmingService(
                    cacheService,
                    threadPool,
                    telemetryProvider(recordingMeterRegistry),
                    clusterSettings,
                    searchRecoveryTimeoutCalculationService
                );
            }
        }) {
            final var recorder = recordingMeterRegistry.getRecorder();
            final var prefix = "es.throttled_task_runner.prewarming_cache.tasks.";

            final var taskCanFinish = new CountDownLatch(1);
            final var allTasksDone = new CountDownLatch(3);
            try {
                for (int i = 0; i < 2; i++) {
                    fakeNode.warmingService.scheduleWarmingTask(new AbstractWarmingTask(INDEXING, 1) {
                        @Override
                        public void onResponse(Releasable releasable) {
                            try (releasable) {
                                safeAwait(taskCanFinish);
                            }
                            allTasksDone.countDown();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            throw new AssertionError(e);
                        }
                    });
                }

                fakeNode.warmingService.scheduleWarmingTask(new AbstractWarmingTask(INDEXING, 1) {
                    @Override
                    public void onResponse(Releasable releasable) {
                        releasable.close();
                        allTasksDone.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        throw new AssertionError(e);
                    }
                });

                recorder.collect();

                // 2 tasks already went through and are running waiting in `taskCanFinish`, while one task is queued up because the queue
                // has only 2 slots available
                assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, prefix + "running.current"), measures(2L));
                assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, prefix + "queue.size"), measures(1L));
            } finally {
                taskCanFinish.countDown();
            }

            safeAwait(allTasksDone);
            // had 3 enqueued tasks and hence 3 polled tasks and hence queue latency was measured thrice
            assertThat(recorder.getMeasurements(InstrumentType.LONG_HISTOGRAM, prefix + "queue.latency.histogram"), hasSize(3));

            // no task is running now
            assertBusy(() -> {
                recorder.resetCalls();
                recorder.collect();
                assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, prefix + "running.current"), measures(0L));
            });
        }
    }

    private class MyTask extends AbstractWarmingTask {
        MyTask(Type type, long position) {
            super(type, position);
        }

        @Override
        public void onResponse(Releasable releasable) {

        }

        @Override
        public void onFailure(Exception e) {

        }

        @Override
        public String toString() {
            return type + ":" + position;
        }
    }
}
