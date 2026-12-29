/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery.metering;

import org.apache.lucene.store.IOContext;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cache.reader.MutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryTestUtils;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.stateless.commits.BlobLocationTestUtils.createBlobLocation;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StatelessSearchNodeRecoveryMetricsCollectorTests extends ESTestCase {

    @Override
    public String[] tmpPaths() {
        return new String[] { createTempDir().toAbsolutePath().toString() };
    }

    public void testUpdateMetricsRecordsReadWarmedAndPrefetchedBytesSeparately() throws Exception {
        final var regionSize = ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE);
        final var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);
        final var meterRegistry = new RecordingMeterRegistry();
        final var collector = new StatelessSearchNodeRecoveryMetricsCollector(meterRegistry);

        try (var node = createFakeStatelessNode(regionSize, cacheSize)) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final long regionBytes = regionSize.getBytes();

            // Distinct byte counts per path so swapped metric wiring or double-counting is caught.
            final long expectedObjectStoreMissBytes = regionBytes;
            final long expectedIndexingMissBytes = 2L * regionBytes;
            final long expectedObjectStoreWarmBytes = 3L * regionBytes;
            final long expectedIndexingWarmBytes = 4L * regionBytes;
            final long expectedObjectStorePrefetchBytes = 5L * regionBytes;
            final long expectedIndexingPrefetchBytes = 6L * regionBytes;

            // Generations 1..3 are uploaded (object store); generations 4..6 are un-uploaded (indexing node).
            searchDirectory.updateLatestUploadedBcc(new PrimaryTermAndGeneration(1L, 3L));

            final var objectStoreMissLoc = createBlobLocation(1L, 1L, 0L, expectedObjectStoreMissBytes);
            final var objectStoreWarmBlob = new BccBlob(BccBlob.blobNameFromGeneration(2L), new PrimaryTermAndGeneration(1L, 2L));
            final var objectStorePrefetchBlob = new BccBlob(BccBlob.blobNameFromGeneration(3L), new PrimaryTermAndGeneration(1L, 3L));

            final var indexingMissLoc = createBlobLocation(1L, 4L, 0L, expectedIndexingMissBytes);
            final var indexingWarmBlob = new BccBlob(BccBlob.blobNameFromGeneration(5L), new PrimaryTermAndGeneration(1L, 5L));
            final var indexingPrefetchBlob = new BccBlob(BccBlob.blobNameFromGeneration(6L), new PrimaryTermAndGeneration(1L, 6L));

            final String objectStoreMissFile = "object-store-miss-file";
            final String indexingMissFile = "indexing-miss-file";
            BlobStoreCacheDirectoryTestUtils.mergeMetadata(
                searchDirectory,
                Map.of(
                    objectStoreMissFile,
                    new BlobFileRanges(objectStoreMissLoc, null),
                    indexingMissFile,
                    new BlobFileRanges(indexingMissLoc, null)
                )
            );

            // CacheMiss reads (object store: 1 region; indexing node: 2 regions)
            try (var input = searchDirectory.openInput(objectStoreMissFile, IOContext.DEFAULT)) {
                input.readByte();
            }
            try (var input = searchDirectory.openInput(indexingMissFile, IOContext.DEFAULT)) {
                input.readByte();
                input.seek(regionBytes);
                input.readByte();
            }

            // Offline warming reads (object store + indexing node)
            readRange(node, () -> searchDirectory.getCacheBlobReaderForWarming(objectStoreWarmBlob), expectedObjectStoreWarmBytes, true);
            readRange(node, () -> searchDirectory.getCacheBlobReaderForWarming(indexingWarmBlob), expectedIndexingWarmBytes, true);

            // Commit prefetch reads (object store + indexing node)
            readRange(
                node,
                () -> searchDirectory.getCacheBlobReaderForPreFetching(objectStorePrefetchBlob, true),
                expectedObjectStorePrefetchBytes,
                false
            );
            readRange(
                node,
                () -> searchDirectory.getCacheBlobReaderForPreFetching(indexingPrefetchBlob, false),
                expectedIndexingPrefetchBytes,
                false
            );

            final Map<String, Object> labels = Map.of("es_is_primary", false, "es_recovery_type", "PEER");
            collector.updateMetrics(mockSearchShard(node), node.searchStore, labels);

            assertThat(searchDirectory.totalBytesReadFromObjectStore(), equalTo(expectedObjectStoreMissBytes));
            assertThat(searchDirectory.totalBytesWarmedFromObjectStore(), equalTo(expectedObjectStoreWarmBytes));
            assertThat(searchDirectory.totalBytesPrefetchedFromObjectStore(), equalTo(expectedObjectStorePrefetchBytes));
            assertThat(searchDirectory.totalBytesReadFromIndexing(), equalTo(expectedIndexingMissBytes));
            assertThat(searchDirectory.totalBytesWarmedFromIndexing(), equalTo(expectedIndexingWarmBytes));
            assertThat(searchDirectory.totalBytesPrefetchedFromIndexing(), equalTo(expectedIndexingPrefetchBytes));

            assertSingleCounterMeasurement(
                meterRegistry,
                StatelessRecoveryMetricsCollector.RECOVERY_BYTES_READ_FROM_OBJECT_STORE_METRIC,
                expectedObjectStoreMissBytes,
                labels
            );
            assertSingleCounterMeasurement(
                meterRegistry,
                StatelessRecoveryMetricsCollector.RECOVERY_BYTES_WARMED_FROM_OBJECT_STORE_METRIC,
                expectedObjectStoreWarmBytes,
                labels
            );
            assertSingleCounterMeasurement(
                meterRegistry,
                StatelessSearchNodeRecoveryMetricsCollector.RECOVERY_BYTES_PREFETCHED_FROM_OBJECT_STORE_METRIC,
                expectedObjectStorePrefetchBytes,
                labels
            );
            assertSingleCounterMeasurement(
                meterRegistry,
                StatelessSearchNodeRecoveryMetricsCollector.RECOVERY_BYTES_READ_FROM_INDEXING_METRIC,
                expectedIndexingMissBytes,
                labels
            );
            assertSingleCounterMeasurement(
                meterRegistry,
                StatelessSearchNodeRecoveryMetricsCollector.RECOVERY_BYTES_WARMED_FROM_INDEXING_METRIC,
                expectedIndexingWarmBytes,
                labels
            );
            assertSingleCounterMeasurement(
                meterRegistry,
                StatelessSearchNodeRecoveryMetricsCollector.RECOVERY_BYTES_PREFETCHED_FROM_INDEXING_METRIC,
                expectedIndexingPrefetchBytes,
                labels
            );
        }
    }

    private FakeStatelessNode createFakeStatelessNode(ByteSizeValue regionSize, ByteSizeValue cacheSize) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), 1) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
                    .build();
            }

            @Override
            protected SearchDirectory createSearchDirectory(
                StatelessSharedBlobCacheService sharedCacheService,
                ShardId shardId,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker
            ) {
                final var customReaderService = new CacheBlobReaderService(
                    nodeSettings,
                    sharedCacheService,
                    client,
                    threadPool,
                    TestUtils.unmeteredFillCacheMemoryPressure(nodeSettings, threadPool)
                ) {
                    @Override
                    protected CacheBlobReader getIndexingShardCacheBlobReader(
                        ShardId sId,
                        PrimaryTermAndGeneration bccTermAndGen,
                        String preferredNodeId
                    ) {
                        return syntheticIndexingShardReader();
                    }
                };
                return new SearchDirectory(
                    sharedCacheService,
                    customReaderService,
                    objectStoreUploadTracker,
                    shardId,
                    false,
                    IndexVersion.current()
                );
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return FakeStatelessNode.syntheticBytesContainer(innerContainer);
            }
        };
    }

    private static CacheBlobReader syntheticIndexingShardReader() {
        return new CacheBlobReader() {
            @Override
            public ByteRange getRange(long position, int length, long remainingFileLength) {
                final var start = BlobCacheUtils.toPageAlignedSize(Math.max(position - SharedBytes.PAGE_SIZE + 1L, 0L));
                final var end = BlobCacheUtils.toPageAlignedSize(position + length);
                return ByteRange.of(start, end);
            }

            @Override
            public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                listener.onResponse(new ByteArrayInputStream(new byte[length]));
            }
        };
    }

    private static IndexShard mockSearchShard(FakeStatelessNode node) {
        // Mock IndexShard only for routingEntry().isPromotableToPrimary() assertion in updateMetrics.
        final var shardRouting = TestShardRouting.newShardRouting(
            node.shardId,
            node.node.getId(),
            false,
            ShardRoutingState.INITIALIZING,
            ShardRouting.Role.SEARCH_ONLY
        );
        final var indexShard = mock(IndexShard.class);
        when(indexShard.routingEntry()).thenReturn(shardRouting);
        return indexShard;
    }

    private static void readRange(FakeStatelessNode node, Supplier<CacheBlobReader> readerSupplier, long length, boolean onGenericThread) {
        final var done = new PlainActionFuture<Void>();
        final Runnable task = () -> readerSupplier.get().getRangeInputStream(0L, Math.toIntExact(length), ActionListener.wrap(in -> {
            try (in) {
                in.readAllBytes();
            }
            done.onResponse(null);
        }, done::onFailure));
        if (onGenericThread) {
            node.threadPool.generic().execute(task);
        } else {
            task.run();
        }
        safeGet(done);
    }

    private static void assertSingleCounterMeasurement(
        RecordingMeterRegistry meterRegistry,
        String metricName,
        long expectedValue,
        Map<String, Object> expectedLabels
    ) {
        final var measurements = meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, metricName);
        assertThat(metricName, measurements, hasSize(1));
        assertThat(metricName, measurements.getFirst().getLong(), equalTo(expectedValue));
        assertThat(metricName, measurements.getFirst().attributes(), equalTo(expectedLabels));
    }
}
