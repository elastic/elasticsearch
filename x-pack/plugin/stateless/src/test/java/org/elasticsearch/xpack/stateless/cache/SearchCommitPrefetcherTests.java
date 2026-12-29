/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.logging.log4j.Level;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.DefaultEvictionPolicy;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcher.FileTimestampResolver;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.engine.NewCommitNotification;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.elasticsearch.blobcache.BlobCacheUtils.toPageAlignedSize;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.UNKNOWN_TIMESTAMP;
import static org.elasticsearch.node.Node.NODE_NAME_SETTING;
import static org.elasticsearch.telemetry.RecordingMeterRegistry.measures;
import static org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcher.getPendingRangesToPrefetch;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.NOTIFICATION_UPLOADED_ATTRIBUTE_KEY;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class SearchCommitPrefetcherTests extends ESTestCase {
    public void testInitialGetPendingRangesToPrefetch() {
        {
            var rangesToPrefetch = computeRangesToPrefetch(
                SearchCommitPrefetcher.BCCPreFetchedOffset.ZERO,
                1,
                luceneFile(1, 10, 10),
                luceneFile(1, 20, 20)
            );

            assertThat(
                rangesToPrefetch,
                // Only expected to fetch up to the latest file
                equalTo(Map.of(blobFile(1), ByteRange.of(0, 40)))
            );
        }

        {
            var rangesToPrefetch = computeRangesToPrefetch(
                new SearchCommitPrefetcher.BCCPreFetchedOffset(termAndGen(1, 1), 30),
                1,
                luceneFile(1, 0, 10),
                luceneFile(1, 10, 20),
                luceneFile(1, 40, 20)
            );

            assertThat(
                rangesToPrefetch,
                // Expect to prefetch the contiguous range between the latest prefetched offset and the new file (even if there's a hole)
                equalTo(Map.of(blobFile(1), ByteRange.of(30, 60)))
            );
        }

        {
            var rangesToPrefetch = computeRangesToPrefetch(
                SearchCommitPrefetcher.BCCPreFetchedOffset.ZERO,
                2,
                luceneFile(1, 0, 10),
                luceneFile(1, 10, 20),
                luceneFile(2, 10, 20)
            );
            assertThat(
                rangesToPrefetch,
                // Since this is the first commit that we prefetch, and it uses files stored in two BCCs
                // we have to fetch ranges from both regions
                equalTo(Map.of(blobFile(1), ByteRange.of(0, 30), blobFile(2), ByteRange.of(0, 30)))
            );
        }
    }

    public void testGetPendingRangesWithMaxBCCToPrefetch() {
        {
            var rangesToPrefetch = computeRangesToPrefetch(
                SearchCommitPrefetcher.BCCPreFetchedOffset.ZERO,
                1,
                luceneFile(1, 0, 10),
                luceneFile(1, 10, 20),
                luceneFile(2, 0, 20)
            );
            assertThat(rangesToPrefetch, equalTo(Map.of(blobFile(1), ByteRange.of(0, 30))));
        }

        {
            var rangesToPrefetch = computeRangesToPrefetch(
                SearchCommitPrefetcher.BCCPreFetchedOffset.ZERO,
                2,
                luceneFile(1, 0, 10),
                luceneFile(1, 10, 20),
                luceneFile(2, 0, 20)
            );
            assertThat(rangesToPrefetch, equalTo(Map.of(blobFile(1), ByteRange.of(0, 30), blobFile(2), ByteRange.of(0, 20))));
        }
    }

    public void testGetPendingRangesToPrefetchOnSubsequentCommits() {
        var bccPreFetchedOffset = SearchCommitPrefetcher.BCCPreFetchedOffset.ZERO;

        assertThat(
            computeRangesToPrefetch(bccPreFetchedOffset, 1, luceneFile(1, 0, 10), luceneFile(1, 10, 20)),
            // Only expected to fetch up to the latest file
            equalTo(Map.of(blobFile(1), ByteRange.of(0, 30)))
        );

        bccPreFetchedOffset = new SearchCommitPrefetcher.BCCPreFetchedOffset(termAndGen(1, 1), 30);

        assertThat(
            computeRangesToPrefetch(bccPreFetchedOffset, 1, luceneFile(1, 0, 10), luceneFile(1, 10, 20), luceneFile(1, 30, 20)),
            // Previously we fetched up to offset 30, now we only need to fetch the latest file
            equalTo(Map.of(blobFile(1), ByteRange.of(30, 50)))
        );

        bccPreFetchedOffset = new SearchCommitPrefetcher.BCCPreFetchedOffset(termAndGen(1, 1), 50);

        assertThat(
            computeRangesToPrefetch(
                bccPreFetchedOffset,
                2,
                luceneFile(1, 0, 10),
                luceneFile(1, 10, 20),
                luceneFile(1, 30, 20),
                luceneFile(1, 50, 100),
                luceneFile(2, 0, 150)
            ),
            // Somehow we missed fetching one file from the BCC with generation 1 and now there's a new generation 2,
            // so we have to prefetch the missing range from 1 and the new file
            equalTo(Map.of(blobFile(1), ByteRange.of(50, 150), blobFile(2), ByteRange.of(0, 150)))
        );

        bccPreFetchedOffset = new SearchCommitPrefetcher.BCCPreFetchedOffset(termAndGen(1, 2), 150);
        assertThat(
            computeRangesToPrefetch(
                bccPreFetchedOffset,
                2,
                luceneFile(1, 0, 10),
                luceneFile(1, 10, 20),
                luceneFile(1, 30, 20),
                luceneFile(1, 50, 100),
                luceneFile(2, 0, 150)
            ),
            is(equalTo(Map.of()))
        );
    }

    public void testComputeTimestampPerBlobAttributesInternalAndReferencedFiles() {
        final BccBlob referencedBlobA = blobFile(1);
        final BccBlob referencedBlobB = blobFile(2);
        final BccBlob referencedBlobC = blobFile(3);
        final BccBlob internalBlob = blobFile(4);

        final Map<String, BlobLocation> commitFiles = new HashMap<>();
        commitFiles.put("internal_1", new BlobLocation(internalBlob, 0, 10));
        commitFiles.put("internal_2", new BlobLocation(internalBlob, 10, 10));
        commitFiles.put("referenced_a", new BlobLocation(referencedBlobA, 0, 10));
        // Two referenced files in the same older blob to exercise the most-recent-wins merge.
        commitFiles.put("referenced_b1", new BlobLocation(referencedBlobB, 0, 10));
        commitFiles.put("referenced_b2", new BlobLocation(referencedBlobB, 10, 10));
        // Somehow the directory is missing timestamp for this file
        commitFiles.put("referenced_c", new BlobLocation(referencedBlobC, 0, 10));

        final var notificationRange = new TimestampFieldValueRange(1000L, 3000L); // midpoint 2000
        final StatelessCompoundCommit commit = compoundCommit(4, commitFiles, Set.of("internal_1", "internal_2"), notificationRange);

        final Map<String, Long> resolvedTimestamps = Map.of("referenced_a", 500L, "referenced_b1", 1500L, "referenced_b2", 2500L);
        final FileTimestampResolver resolver = fileName -> resolvedTimestamps.getOrDefault(fileName, UNKNOWN_TIMESTAMP);

        final Map<Blob, Long> timestampPerBlob = SearchCommitPrefetcher.computeTimestampPerBlob(
            commit,
            blob -> true, // every blob referenced by the commit is prefetched
            resolver,
            x -> x
        );

        assertThat("internal blob takes the notification commit midpoint", timestampPerBlob.get(internalBlob), equalTo(2000L));
        assertThat("referenced blob A takes the resolved timestamp", timestampPerBlob.get(referencedBlobA), equalTo(500L));
        assertThat(
            "referenced blob B keeps the most recent of its two referenced files",
            timestampPerBlob.get(referencedBlobB),
            equalTo(2500L)
        );
        assertThat(
            "referenced blob C has no known file timestamp, so it falls back to the triggering commit's midpoint",
            timestampPerBlob.get(referencedBlobC),
            equalTo(2000L)
        );
    }

    public void testComputeTimestampPerBlobBehaviourWhenNotificationTimestampUnknown() {
        final BccBlob referencedBlob = blobFile(1);
        final Map<String, BlobLocation> commitFiles = new HashMap<>();
        // No internal files: the whole commit has no timestamp range, and the referenced file is unknown too.
        commitFiles.put("referenced", new BlobLocation(referencedBlob, 0, 10));

        final StatelessCompoundCommit commit = compoundCommit(4, commitFiles, Set.of(), null);
        final FileTimestampResolver resolver = fileName -> UNKNOWN_TIMESTAMP;

        final Map<Blob, Long> timestampPerBlob = SearchCommitPrefetcher.computeTimestampPerBlob(
            commit,
            referencedBlob::equals,
            resolver,
            x -> x
        );
        assertThat(
            "with an identity resolver, an all-unknown blob stays unknown",
            timestampPerBlob.get(referencedBlob),
            equalTo(UNKNOWN_TIMESTAMP)
        );

        final long resolvedTimestamp = randomNonNegativeLong();
        final Map<Blob, Long> resolvedTimestampPerBlob = SearchCommitPrefetcher.computeTimestampPerBlob(
            commit,
            referencedBlob::equals,
            resolver,
            ignored -> resolvedTimestamp
        );
        assertThat(
            "the region timestamp resolver's result is used",
            resolvedTimestampPerBlob.get(referencedBlob),
            equalTo(resolvedTimestamp)
        );
    }

    public void testPrefetchPropagatesPerCcTimestamp() throws Exception {
        long generation = 4L;
        final BccBlob internalBlob = blobFile(generation);
        final Map<String, BlobLocation> commitFiles = new HashMap<>();
        commitFiles.put("internal_1", new BlobLocation(internalBlob, 0, 10));
        commitFiles.put("internal_2", new BlobLocation(internalBlob, 10, 10));
        final var notificationRange = new TimestampFieldValueRange(1000L, 3000L); // midpoint 2000
        final StatelessCompoundCommit commit = compoundCommit(
            generation,
            commitFiles,
            Set.of("internal_1", "internal_2"),
            notificationRange
        );
        final ShardId shardId = commit.shardId();
        // Mark the BCC as uploaded so the prefetcher proceeds to populate the cache for the current generation.
        final var notification = new NewCommitNotification(commit, generation, new PrimaryTermAndGeneration(1L, generation), 0L, "node");

        final boolean metricsEnabled = randomBoolean();
        final Settings settings = Settings.builder()
            .put(NODE_NAME_SETTING.getKey(), "node")
            .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(16))
            .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
            .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_METRICS_ENABLED_SETTING.getKey(), metricsEnabled)
            .put("path.home", createTempDir())
            .build();

        final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        record CapturedRegion(FileCacheKey key, int region) {}
        final Map<CapturedRegion, Long> capturedTimestamps = new ConcurrentHashMap<>();
        final DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        final ThreadPool threadPool = taskQueue.getThreadPool();

        final ClusterSettings clusterSettings = prefetcherClusterSettings(settings);

        try (
            NodeEnvironment environment = new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings));
            StatelessSharedBlobCacheService cacheService = new StatelessSharedBlobCacheService(
                environment,
                settings,
                clusterSettings,
                threadPool,
                BlobCacheMetrics.NOOP,
                new DefaultEvictionPolicy<FileCacheKey>(),
                System::nanoTime,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
            ) {
                @Override
                public void fetchRange(
                    FileCacheKey cacheKey,
                    int region,
                    ByteRange range,
                    long blobLength,
                    SharedBlobCacheService.RangeMissingHandler writer,
                    Executor fetchExecutor,
                    boolean force,
                    long timestampMillis,
                    boolean awaitPendingFill,
                    ActionListener<Boolean> listener
                ) {
                    // Capture the timestamp the prefetcher passes per region instead of populating a real region.
                    capturedTimestamps.put(new CapturedRegion(cacheKey, region), timestampMillis);
                    listener.onResponse(false);
                }
            }
        ) {
            final CacheBlobReader cacheBlobReader = new CacheBlobReader() {
                @Override
                public ByteRange getRange(long position, int length, long remainingFileLength) {
                    return ByteRange.of(position, position + length);
                }

                @Override
                public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                    throw new AssertionError("fetchRange is short-circuited; stream path must not be reached");
                }
            };

            final SearchCommitPrefetcher prefetcher = new SearchCommitPrefetcher(
                shardId,
                cacheService,
                (blobFile, isUploaded) -> cacheBlobReader,
                // Internal files take the notification commit's timestamp, so the resolver values are irrelevant here.
                fileName -> UNKNOWN_TIMESTAMP,
                x -> x,
                threadPool,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                new MergeBlobRegionPrefetchRunner(EsExecutors.DIRECT_EXECUTOR_SERVICE, between(1, 5), threadPool, MeterRegistry.NOOP),
                clusterSettings,
                new SearchCommitPrefetcherDynamicSettings(clusterSettings),
                SearchCommitPrefetcherMetrics.register(meterRegistry)
            );

            final PlainActionFuture<SearchCommitPrefetcher.PrefetchResult> future = new PlainActionFuture<>();
            prefetcher.maybePrefetchLatestCommit(notification, 0L, future);
            taskQueue.runAllRunnableTasks();
            assertThat(safeGet(future), is(SearchCommitPrefetcher.PrefetchResult.FOREGROUND));

            final var counts = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_COUNTER, SearchCommitPrefetcherMetrics.COMMIT_PREFETCH_TOTAL_METRIC);
            final var durations = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, SearchCommitPrefetcherMetrics.COMMIT_PREFETCH_DURATION_HISTOGRAM_METRIC);
            if (metricsEnabled) {
                assertThat(counts, hasSize(1));
                assertThat(counts.getFirst().getLong(), equalTo(1L));
                assertThat(
                    counts.getFirst().attributes(),
                    equalTo(Map.of(SearchCommitPrefetcherMetrics.TYPE_ATTRIBUTE, "foreground", NOTIFICATION_UPLOADED_ATTRIBUTE_KEY, true))
                );
                assertThat(durations, hasSize(1));
                assertThat(
                    durations.getFirst().attributes(),
                    equalTo(Map.of(SearchCommitPrefetcherMetrics.TYPE_ATTRIBUTE, "foreground", NOTIFICATION_UPLOADED_ATTRIBUTE_KEY, true))
                );
            } else {
                assertThat(counts, empty());
                assertThat(durations, empty());
            }

            final FileCacheKey internalBlobKey = new FileCacheKey(shardId, internalBlob.primaryTerm(), internalBlob.blobName());
            final long expectedTimestamp = notificationRange.midpointMillis();
            final var internalBlobStamps = capturedTimestamps.entrySet()
                .stream()
                .filter(e -> e.getKey().key().equals(internalBlobKey))
                .map(Map.Entry::getValue)
                .toList();
            assertThat("prefetch should have fetched at least one region of the internal blob", internalBlobStamps, not(empty()));
            assertThat(
                "every prefetched region of the internal blob should be fetched with the notification commit midpoint",
                internalBlobStamps,
                everyItem(equalTo(expectedTimestamp))
            );
        }
    }

    @TestLogging(value = "org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcher:DEBUG", reason = "asserts the prefetched log")
    public void testPrefetchMergeBlobCachesWholeBlob() throws Exception {
        final byte[] blob = randomByteArrayOfLength(between(1, 3 * MERGE_BLOB_REGION_SIZE));
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> rawMillis)) {
            try (var mockLog = MockLog.capture(SearchCommitPrefetcher.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "prefetched",
                        SearchCommitPrefetcher.class.getCanonicalName(),
                        Level.DEBUG,
                        "*prefetched merge blob [" + harness.mergeBlob + "] of length [" + blob.length + "]*"
                    )
                );
                final var future = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
                assertFalse("prefetching must fork off the calling thread", future.isDone());
                harness.taskQueue.runAllRunnableTasks();
                safeGet(future);
                mockLog.assertAllExpectationsMatched();
            }

            // the region size is page aligned, so the cache only pads the write of the last region to a whole page
            assertThat(harness.prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(toPageAlignedSize(blob.length)));
            assertThat(harness.reader.servedRanges, containsInAnyOrder(harness.expectedServedRanges().toArray(ByteRange[]::new)));
            assertThat("merge blobs are read from the object store only", harness.readerRequests, equalTo(List.of(harness.mergeBlob)));
            assertThat(harness.cachedRegionStartOffsets(), equalTo(harness.expectedRegionStartOffsets()));
            assertArrayEquals(blob, harness.readCachedBlob());
            // commit prefetching uses these to skip what it already fetched, so a merge blob prefetch must not move them
            assertThat(harness.prefetcher.getTotalPrefetchedBytes(), equalTo(0L));
            assertThat(harness.prefetcher.getMaxPrefetchedOffset(), equalTo(SearchCommitPrefetcher.BCCPreFetchedOffset.ZERO));

            harness.assertSecondPrefetchFetchesNothing(blob.length);
        }
    }

    public void testPrefetchMergeBlobEvictsWhenCacheIsFull() throws Exception {
        // a single region, so that every filler blob below takes exactly one region
        final byte[] blob = randomByteArrayOfLength(between(1, MERGE_BLOB_REGION_SIZE));
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> rawMillis)) {
            harness.fillCacheWithOtherMergeBlobs();
            final long prefetchedBytesBefore = harness.prefetcher.getTotalPrefetchedMergeBlobBytes();

            final var future = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
            harness.taskQueue.runAllRunnableTasks();
            safeGet(future);

            assertThat(harness.cacheService.getStats().evictCount(), equalTo(1L));
            assertThat(harness.cachedRegionStartOffsets(), equalTo(Set.of(0L)));
            assertThat(
                harness.prefetcher.getTotalPrefetchedMergeBlobBytes() - prefetchedBytesBefore,
                equalTo(toPageAlignedSize(blob.length))
            );
            assertArrayEquals(blob, harness.readCachedBlob());
        }
    }

    public void testPrefetchMergeBlobDoesNotEvictWhenForceIsDisabled() throws Exception {
        // a single region, so that every filler blob below takes exactly one region
        final byte[] blob = randomByteArrayOfLength(between(1, MERGE_BLOB_REGION_SIZE));
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> rawMillis)) {
            harness.fillCacheWithOtherMergeBlobs();
            harness.clusterSettings.applySettings(
                Settings.builder().put(SearchCommitPrefetcherDynamicSettings.FORCE_PREFETCH_MERGE_BLOBS_SETTING.getKey(), false).build()
            );
            final long prefetchedBytesBefore = harness.prefetcher.getTotalPrefetchedMergeBlobBytes();
            final int servedRangesBefore = harness.reader.servedRanges.size();

            final var future = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
            harness.taskQueue.runAllRunnableTasks();
            safeGet(future);

            assertThat(harness.cacheService.getStats().evictCount(), equalTo(0L));
            assertThat(harness.cachedRegionStartOffsets(), empty());
            assertThat(harness.prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(prefetchedBytesBefore));
            assertThat(harness.reader.servedRanges, hasSize(servedRangesBefore));

            harness.clusterSettings.applySettings(
                Settings.builder().put(SearchCommitPrefetcherDynamicSettings.FORCE_PREFETCH_MERGE_BLOBS_SETTING.getKey(), true).build()
            );
            final var forcedFuture = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
            harness.taskQueue.runAllRunnableTasks();
            safeGet(forcedFuture);

            assertThat(harness.cacheService.getStats().evictCount(), equalTo(1L));
            assertThat(harness.cachedRegionStartOffsets(), equalTo(Set.of(0L)));
            assertArrayEquals(blob, harness.readCachedBlob());
        }
    }

    public void testPrefetchMergeBlobStampsRegionWithResolvedMidpointOfTimestampRange() throws Exception {
        final byte[] blob = randomByteArrayOfLength(between(1, 3 * MERGE_BLOB_REGION_SIZE));
        final TimestampFieldValueRange timestampFieldValueRange = randomTimestampFieldValueRangeOrNull();
        final long resolvedTimestamp = randomNonNegativeLong();
        final List<Long> resolverInputs = new CopyOnWriteArrayList<>();
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> {
            resolverInputs.add(rawMillis);
            return resolvedTimestamp;
        })) {
            final var future = harness.prefetch(blob.length, timestampFieldValueRange);
            harness.taskQueue.runAllRunnableTasks();
            safeGet(future);

            assertThat(
                resolverInputs,
                equalTo(List.of(timestampFieldValueRange == null ? UNKNOWN_TIMESTAMP : timestampFieldValueRange.midpointMillis()))
            );
            final Map<Long, Long> expectedTimestamps = new HashMap<>();
            harness.expectedRegionStartOffsets().forEach(offset -> expectedTimestamps.put(offset, resolvedTimestamp));
            assertThat(harness.timestampByCachedRegionStartOffset(), equalTo(expectedTimestamps));
        }
    }

    public void testFailedMergeBlobPrefetchFailsListenerAndLeavesCacheUsable() throws Exception {
        final byte[] blob = randomByteArrayOfLength(between(1, 3 * MERGE_BLOB_REGION_SIZE));
        final var failure = new IOException(randomAlphaOfLength(10));
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> rawMillis)) {
            harness.reader.failure.set(failure);
            try (var mockLog = MockLog.capture(SearchCommitPrefetcher.class)) {
                mockLog.addExpectation(
                    new MockLog.ExceptionSeenEventExpectation(
                        "failed to prefetch",
                        SearchCommitPrefetcher.class.getCanonicalName(),
                        Level.INFO,
                        "*failed to prefetch merge blob [" + harness.mergeBlob + "] of length [" + blob.length + "]*",
                        IOException.class,
                        failure.getMessage()
                    )
                );
                final var future = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
                harness.taskQueue.runAllRunnableTasks();
                assertTrue(future.isDone());
                assertThat(expectThrows(ExecutionException.class, future::get).getCause(), sameInstance(failure));
                mockLog.assertAllExpectationsMatched();
            }
            assertThat(harness.prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(0L));
            assertThat(harness.reader.servedRanges, empty());

            harness.reader.failure.set(null);
            final var retry = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
            harness.taskQueue.runAllRunnableTasks();
            safeGet(retry);
            assertThat(harness.prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(toPageAlignedSize(blob.length)));
            assertThat(harness.reader.servedRanges, containsInAnyOrder(harness.expectedServedRanges().toArray(ByteRange[]::new)));
            assertArrayEquals(blob, harness.readCachedBlob());
        }
    }

    /// A region that fails to fetch must not stop the other regions from being fetched, and the listener must only fail once they are
    /// all done, so that when the prefetch completes as much of the merge blob as possible is cached.
    public void testFailedRegionOfMergeBlobPrefetchWaitsForAndCachesOtherRegions() throws Exception {
        final int numberOfRegions = between(2, 3);
        final byte[] blob = randomByteArrayOfLength(
            between((numberOfRegions - 1) * MERGE_BLOB_REGION_SIZE + 1, numberOfRegions * MERGE_BLOB_REGION_SIZE)
        );
        final var failure = new IOException(randomAlphaOfLength(10));
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> rawMillis)) {
            final Set<Long> regionStartOffsets = harness.expectedRegionStartOffsets();
            assertThat(regionStartOffsets, hasSize(numberOfRegions));
            final long failedOffset = randomFrom(regionStartOffsets);
            final long heldOffset = randomValueOtherThan(failedOffset, () -> randomFrom(regionStartOffsets));
            harness.reader.failuresByPosition.put(failedOffset, failure);
            harness.reader.positionsToHold.add(heldOffset);
            final long expectedPrefetchedBytes = regionStartOffsets.stream()
                .filter(offset -> offset != failedOffset)
                .mapToLong(offset -> toPageAlignedSize(harness.regionLength(offset)))
                .sum();

            try (var mockLog = MockLog.capture(SearchCommitPrefetcher.class)) {
                mockLog.addExpectation(
                    new MockLog.ExceptionSeenEventExpectation(
                        "failed to prefetch",
                        SearchCommitPrefetcher.class.getCanonicalName(),
                        Level.INFO,
                        "*failed to prefetch merge blob ["
                            + harness.mergeBlob
                            + "] of length ["
                            + blob.length
                            + "], took [*] and fetched ["
                            + ByteSizeValue.ofBytes(expectedPrefetchedBytes)
                            + "]",
                        IOException.class,
                        failure.getMessage()
                    )
                );
                final var future = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
                harness.taskQueue.runAllRunnableTasks();
                assertFalse("the failed region must not complete the listener while another region is being fetched", future.isDone());

                harness.reader.releaseHeldGet(heldOffset);
                harness.taskQueue.runAllRunnableTasks();
                assertTrue(future.isDone());
                assertThat(expectThrows(ExecutionException.class, future::get).getCause(), sameInstance(failure));
                mockLog.assertAllExpectationsMatched();
            }
            assertThat(harness.prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(expectedPrefetchedBytes));
            for (long offset : regionStartOffsets) {
                final byte[] cachedRegion = harness.readCachedRegion(offset);
                if (offset == failedOffset) {
                    assertNull("the failed region should not be cached", cachedRegion);
                } else {
                    final int start = Math.toIntExact(offset);
                    assertArrayEquals(Arrays.copyOfRange(blob, start, start + Math.toIntExact(harness.regionLength(offset))), cachedRegion);
                }
            }

            final int servedRangesBeforeRetry = harness.reader.servedRanges.size();
            final var retry = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
            harness.taskQueue.runAllRunnableTasks();
            safeGet(retry);
            assertThat(
                "the retry only fetches the failed region",
                harness.reader.servedRanges.subList(servedRangesBeforeRetry, harness.reader.servedRanges.size()),
                equalTo(List.of(ByteRange.of(failedOffset, failedOffset + harness.regionLength(failedOffset))))
            );
            assertThat(harness.prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(toPageAlignedSize(blob.length)));
            assertArrayEquals(blob, harness.readCachedBlob());
        }
    }

    /// At most [MergeBlobPrefetchHarness#mergeRegionCap] regions of a merge blob are reserved in the cache and fetched at a time, and
    /// each fetched region starts exactly one held back region, the next one in the blob.
    public void testPrefetchMergeBlobHoldsBackRegionsBeyondCap() throws Exception {
        // more regions than the largest cap, fewer than the cache holds
        final int numberOfRegions = between(6, 8);
        final byte[] blob = randomByteArrayOfLength(
            between((numberOfRegions - 1) * MERGE_BLOB_REGION_SIZE + 1, numberOfRegions * MERGE_BLOB_REGION_SIZE)
        );
        try (var harness = new MergeBlobPrefetchHarness(blob, rawMillis -> rawMillis)) {
            final int cap = harness.mergeRegionCap;
            assertThat(harness.expectedRegionStartOffsets(), hasSize(numberOfRegions));
            harness.reader.positionsToHold.addAll(harness.expectedRegionStartOffsets());

            final var future = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
            harness.taskQueue.runAllRunnableTasks();
            assertThat(harness.reader.heldGets.keySet(), equalTo(regionStartOffsets(0, cap)));
            assertThat(
                "only the regions being fetched are reserved",
                harness.cachedRegionStartOffsets(),
                equalTo(regionStartOffsets(0, cap))
            );
            assertThat(harness.reader.servedRanges, empty());

            final Set<Long> releasedOffsets = new HashSet<>();
            for (int released = 1; released <= numberOfRegions; released++) {
                assertFalse(future.isDone());
                final long releasedOffset = randomFrom(harness.reader.heldGets.keySet());
                releasedOffsets.add(releasedOffset);
                harness.reader.releaseHeldGet(releasedOffset);
                harness.taskQueue.runAllRunnableTasks();
                final Set<Long> startedOffsets = regionStartOffsets(0, Math.min(numberOfRegions, released + cap));
                assertThat(harness.cachedRegionStartOffsets(), equalTo(startedOffsets));
                assertThat(harness.reader.heldGets.keySet(), equalTo(Sets.difference(startedOffsets, releasedOffsets)));
            }

            safeGet(future);
            assertThat(harness.reader.servedRanges, containsInAnyOrder(harness.expectedServedRanges().toArray(ByteRange[]::new)));
            assertArrayEquals(blob, harness.readCachedBlob());
        }
    }

    /// The prefetch executor runs at most half the prewarm threads plus one tasks at a time, and publishes its queue metrics under
    /// `search_prefetch`, a name that covers both the commit and the merge blob region prefetches it runs.
    public void testPrefetchExecutorPublishesMetrics() {
        final var taskQueue = new DeterministicTaskQueue();
        // each call to getThreadPool() returns a pool with its own random sizes
        final var threadPool = taskQueue.getThreadPool();
        final var meterRegistry = new RecordingMeterRegistry();
        final var prefetchExecutor = new SearchCommitPrefetcher.PrefetchExecutor(threadPool, meterRegistry);
        final int maxRunningTasks = prefetchExecutor.maxRunningTasks();
        assertThat(maxRunningTasks, equalTo(threadPool.info(StatelessThreadPools.PREWARM_THREAD_POOL).getMax() / 2 + 1));

        final int total = maxRunningTasks + between(1, 5);
        final var executed = new AtomicInteger();
        for (int i = 0; i < total; i++) {
            prefetchExecutor.execute(executed::incrementAndGet);
        }
        assertPrefetchExecutorMetrics(meterRegistry, total - maxRunningTasks, maxRunningTasks, maxRunningTasks);

        taskQueue.runAllRunnableTasks();
        assertThat(executed.get(), equalTo(total));
        assertPrefetchExecutorMetrics(meterRegistry, 0, 0, total - maxRunningTasks);
    }

    /// A task rejected because the prewarm pool has shut down is notified, so a merge blob region prefetch still completes its listener.
    public void testPrefetchExecutorNotifiesRejectedTasks() {
        final var threadPool = new TestThreadPool(getTestName(), StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true));
        try {
            final var prefetchExecutor = new SearchCommitPrefetcher.PrefetchExecutor(threadPool, MeterRegistry.NOOP);
            final var runner = new MergeBlobRegionPrefetchRunner(prefetchExecutor, between(1, 5), threadPool, MeterRegistry.NOOP);
            threadPool.shutdown();

            final var regionFuture = new PlainActionFuture<Void>();
            runner.enqueue(regionListener -> fail("region fetch should have been rejected"), regionFuture);
            assertTrue("listener of the rejected region prefetch was never completed", regionFuture.isDone());
            expectThrows(EsRejectedExecutionException.class, regionFuture::actionGet);

            final var rejection = new AtomicReference<Exception>();
            final var afterCalls = new AtomicInteger();
            prefetchExecutor.execute(new AbstractRunnable() {
                @Override
                protected void doRun() {
                    fail("task should have been rejected");
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e, "rejection should go through onRejection");
                }

                @Override
                public void onRejection(Exception e) {
                    assertTrue(rejection.compareAndSet(null, e));
                }

                @Override
                public void onAfter() {
                    afterCalls.incrementAndGet();
                }
            });
            assertThat(rejection.get(), instanceOf(EsRejectedExecutionException.class));
            assertThat(afterCalls.get(), equalTo(1));
        } finally {
            terminate(threadPool);
        }
    }

    /// Checks the queue and running gauges of the prefetch executor, and the number of queue latency samples since the previous call.
    private static void assertPrefetchExecutorMetrics(
        RecordingMeterRegistry meterRegistry,
        long expectedQueued,
        long expectedRunning,
        int expectedNewQueueLatencySamples
    ) {
        final String prefix = "es.throttled_task_runner.search_prefetch.tasks.";
        final var recorder = meterRegistry.getRecorder();
        recorder.collect();
        assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, prefix + "queue.size"), measures(expectedQueued));
        assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, prefix + "running.current"), measures(expectedRunning));
        assertThat(
            recorder.getMeasurements(InstrumentType.LONG_HISTOGRAM, prefix + "queue.latency.histogram"),
            hasSize(expectedNewQueueLatencySamples)
        );
        recorder.resetCalls();
    }

    /// While a merge blob with more regions than the cap is prefetched and every prefetch slot is busy, a commit prefetch that arrives
    /// is served as soon as one slot frees, ahead of the remaining merge blob regions.
    ///
    /// Runs on real threads with the production wiring, because the [DeterministicTaskQueue] runs runnable tasks in random order and
    /// so cannot show which of two queued tasks goes first. Merge blob reads block until the test hands out permits.
    public void testCommitPrefetchMakesProgressDuringLargeMergeBlobPrefetch() throws Exception {
        final long generation = randomLongBetween(1L, 100L);
        final BccBlob bccBlob = blobFile(generation);
        final byte[] bcc = randomByteArrayOfLength(between(2, 1024));
        final int firstFileLength = between(1, bcc.length - 1);
        final Map<String, BlobLocation> commitFiles = Map.of(
            "internal_1",
            new BlobLocation(bccBlob, 0, firstFileLength),
            "internal_2",
            new BlobLocation(bccBlob, firstFileLength, bcc.length - firstFileLength)
        );
        final StatelessCompoundCommit commit = compoundCommit(
            generation,
            commitFiles,
            commitFiles.keySet(),
            randomTimestampFieldValueRangeOrNull()
        );
        final var notification = new NewCommitNotification(commit, generation, new PrimaryTermAndGeneration(1L, generation), 0L, "node");

        try (var threadPool = new TestThreadPool(getTestName(), StatelessPlugin.statelessExecutorBuilders(Settings.EMPTY, true))) {
            final var prefetchExecutor = new SearchCommitPrefetcher.PrefetchExecutor(threadPool, MeterRegistry.NOOP);
            final int cap = prefetchExecutor.maxRunningTasks();
            final var runner = new MergeBlobRegionPrefetchRunner(prefetchExecutor, cap, threadPool, MeterRegistry.NOOP);
            // merge blob prefetching does not use the prefetcher's executor, so only commit prefetches go through this one
            final var commitTaskQueued = new CountDownLatch(1);
            final Executor commitPrefetchExecutor = command -> {
                prefetchExecutor.execute(command);
                commitTaskQueued.countDown();
            };
            final int numberOfRegions = cap + between(1, 3);
            final byte[] blob = randomByteArrayOfLength(
                between((numberOfRegions - 1) * MERGE_BLOB_REGION_SIZE + 1, numberOfRegions * MERGE_BLOB_REGION_SIZE)
            );
            final var readPermits = new Semaphore(0);
            try (
                var harness = new MergeBlobPrefetchHarness(
                    blob,
                    rawMillis -> rawMillis,
                    commit.shardId(),
                    null,
                    threadPool,
                    commitPrefetchExecutor,
                    runner,
                    cap,
                    ByteSizeValue.ofMb(numberOfRegions + 4)
                )
            ) {
                harness.commitReader = new InMemoryCacheBlobReader(bcc, harness.cacheService.getRangeSize());
                harness.reader.readsStarted = new CountDownLatch(cap);
                harness.reader.readPermits = readPermits;
                try {
                    final var mergeFuture = harness.prefetch(blob.length, randomTimestampFieldValueRangeOrNull());
                    // every prefetch slot, and as many prewarm threads, are now held by a blocked merge blob read
                    safeAwait(harness.reader.readsStarted);
                    assertThat("only the running regions are reserved", harness.cachedRegionStartOffsets(), hasSize(cap));

                    final var commitFuture = new PlainActionFuture<SearchCommitPrefetcher.PrefetchResult>();
                    harness.prefetcher.maybePrefetchLatestCommit(notification, 0L, commitFuture);
                    safeAwait(commitTaskQueued);
                    assertFalse("the commit waits for a prefetch slot", commitFuture.isDone());

                    readPermits.release();
                    assertThat(safeGet(commitFuture), is(SearchCommitPrefetcher.PrefetchResult.FOREGROUND));
                    assertThat("the commit went ahead of the remaining merge blob regions", harness.reader.servedRanges, hasSize(1));
                    assertFalse(mergeFuture.isDone());

                    readPermits.release(numberOfRegions);
                    safeGet(mergeFuture);
                    assertArrayEquals(blob, harness.readCachedBlob());
                } finally {
                    // never leave a prewarm thread blocked when the thread pool shuts down
                    readPermits.release(1000);
                }
            }
        }
    }

    /// The offsets in a merge blob at which its regions `[from, to)` start.
    private static Set<Long> regionStartOffsets(int from, int to) {
        return LongStream.range(from, to).mapToObj(region -> region * MERGE_BLOB_REGION_SIZE).collect(Collectors.toSet());
    }

    private static final int MERGE_BLOB_REGION_SIZE = ByteSizeValue.ofMb(1).bytesAsInt();

    /// A [SearchCommitPrefetcher] on a [DeterministicTaskQueue] (or on a real thread pool), backed by a real cache with small regions,
    /// prefetching a merge blob served from memory.
    private final class MergeBlobPrefetchHarness implements Closeable {
        /// Runs every task of the harness, or `null` when the harness runs on a real thread pool
        @Nullable
        private final DeterministicTaskQueue taskQueue;
        private final MergeBlob mergeBlob = new MergeBlob(
            MergeBlob.blobName(randomByteArrayOfLength(StringHelper.ID_LENGTH)),
            randomLongBetween(1L, 100L)
        );
        private final ShardId shardId;
        private final FileCacheKey cacheKey;
        /// How many regions of merge blobs are fetched at a time
        private final int mergeRegionCap;
        private final long blobLength;
        private final InMemoryCacheBlobReader reader;
        /// Serves every blob other than merge blobs, i.e. the BCCs of commit prefetches
        @Nullable
        private CacheBlobReader commitReader;
        /// The blobs the prefetcher asked readers for, all of which must be uploaded
        private final List<Blob> readerRequests = new CopyOnWriteArrayList<>();
        private final ClusterSettings clusterSettings;
        private final NodeEnvironment environment;
        private final StatelessSharedBlobCacheService cacheService;
        private final SearchCommitPrefetcher prefetcher;

        MergeBlobPrefetchHarness(byte[] blob, SearchCommitPrefetcher.RegionTimestampResolver regionTimestampResolver) throws IOException {
            this(blob, regionTimestampResolver, new DeterministicTaskQueue(), between(1, 5));
        }

        private MergeBlobPrefetchHarness(
            byte[] blob,
            SearchCommitPrefetcher.RegionTimestampResolver regionTimestampResolver,
            DeterministicTaskQueue taskQueue,
            int mergeRegionCap
        ) throws IOException {
            this(
                blob,
                regionTimestampResolver,
                new ShardId(randomIdentifier(), randomUUID(), between(0, 10)),
                taskQueue,
                taskQueue.getThreadPool(),
                // fetch in the forked thread, so only the fork keeps the listener from completing on the calling thread
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                // the deterministic pool returns its forking executor for every name, so each region is fetched in its own task
                new MergeBlobRegionPrefetchRunner(
                    taskQueue.getThreadPool().executor(StatelessThreadPools.PREWARM_THREAD_POOL),
                    mergeRegionCap,
                    taskQueue.getThreadPool(),
                    MeterRegistry.NOOP
                ),
                mergeRegionCap,
                ByteSizeValue.ofMb(16)
            );
        }

        /// @param prefetchExecutor the executor commit prefetches fetch on
        MergeBlobPrefetchHarness(
            byte[] blob,
            SearchCommitPrefetcher.RegionTimestampResolver regionTimestampResolver,
            ShardId shardId,
            @Nullable DeterministicTaskQueue taskQueue,
            ThreadPool threadPool,
            Executor prefetchExecutor,
            MergeBlobRegionPrefetchRunner mergeBlobRegionPrefetchRunner,
            int mergeRegionCap,
            ByteSizeValue cacheSize
        ) throws IOException {
            this.taskQueue = taskQueue;
            this.shardId = shardId;
            this.cacheKey = new FileCacheKey(shardId, mergeBlob);
            this.mergeRegionCap = mergeRegionCap;
            final Settings settings = Settings.builder()
                .put(NODE_NAME_SETTING.getKey(), "node")
                .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(MERGE_BLOB_REGION_SIZE))
                .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(MERGE_BLOB_REGION_SIZE))
                // no decay while the cache fills, so cached regions keep a frequency only a forced fetch can evict
                .put(SharedBlobCacheService.SHARED_CACHE_INITIAL_DECAYS_SETTING.getKey(), 0)
                .put("path.home", createTempDir())
                .build();
            this.clusterSettings = prefetcherClusterSettings(settings);
            this.blobLength = blob.length;
            this.environment = new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings));
            this.cacheService = new StatelessSharedBlobCacheService(
                environment,
                settings,
                clusterSettings,
                threadPool,
                BlobCacheMetrics.NOOP,
                new DefaultEvictionPolicy<>(),
                System::nanoTime,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
            );
            this.reader = new InMemoryCacheBlobReader(blob, cacheService.getRangeSize());
            this.prefetcher = new SearchCommitPrefetcher(shardId, cacheService, (requestedBlob, isUploaded) -> {
                assertTrue("merge blobs are always uploaded, and the harness only prefetches uploaded commits", isUploaded);
                readerRequests.add(requestedBlob);
                if (requestedBlob instanceof MergeBlob) {
                    return reader;
                }
                assertNotNull("no reader for " + requestedBlob, commitReader);
                return commitReader;
            },
                fileName -> { throw new AssertionError("merge blob prefetching must not resolve file timestamps"); },
                regionTimestampResolver,
                threadPool,
                prefetchExecutor,
                mergeBlobRegionPrefetchRunner,
                clusterSettings,
                new SearchCommitPrefetcherDynamicSettings(clusterSettings),
                SearchCommitPrefetcherMetrics.NOOP
            );
        }

        PlainActionFuture<Void> prefetch(long mergeBlobLengthBytes, @Nullable TimestampFieldValueRange timestampFieldValueRange) {
            final var future = new PlainActionFuture<Void>();
            prefetcher.prefetchMergeBlob(mergeBlob, mergeBlobLengthBytes, timestampFieldValueRange, future);
            return future;
        }

        /// Fills every region of the cache with other merge blobs of [#blobLength] bytes, which a non-forced fetch cannot evict.
        void fillCacheWithOtherMergeBlobs() {
            final int numberOfRegions = cacheService.getStats().numberOfRegions();
            for (int i = 0; i < numberOfRegions; i++) {
                final var otherMergeBlob = new MergeBlob(
                    MergeBlob.blobName(randomByteArrayOfLength(StringHelper.ID_LENGTH)),
                    mergeBlob.primaryTerm()
                );
                final var future = new PlainActionFuture<Void>();
                prefetcher.prefetchMergeBlob(otherMergeBlob, blobLength, randomTimestampFieldValueRangeOrNull(), future);
                taskQueue.runAllRunnableTasks();
                safeGet(future);
            }
            assertThat(cacheService.getStats().evictCount(), equalTo(0L));
        }

        void assertSecondPrefetchFetchesNothing(long mergeBlobLengthBytes) {
            final long prefetchedBytes = prefetcher.getTotalPrefetchedMergeBlobBytes();
            final var servedRanges = List.copyOf(reader.servedRanges);
            final var future = prefetch(mergeBlobLengthBytes, randomTimestampFieldValueRangeOrNull());
            taskQueue.runAllRunnableTasks();
            safeGet(future);
            assertThat(prefetcher.getTotalPrefetchedMergeBlobBytes(), equalTo(prefetchedBytes));
            assertThat(reader.servedRanges, equalTo(servedRanges));
        }

        /// The offsets in the merge blob at which its cached regions start, so `Set.of(0L)` means only the first region is cached.
        Set<Long> cachedRegionStartOffsets() {
            return timestampByCachedRegionStartOffset().keySet();
        }

        /// The offsets in the merge blob at which each of its regions starts.
        Set<Long> expectedRegionStartOffsets() {
            final Set<Long> offsets = new HashSet<>();
            for (long offset = 0L; offset < blobLength; offset += MERGE_BLOB_REGION_SIZE) {
                offsets.add(offset);
            }
            return offsets;
        }

        /// The ranges of the merge blob that fetching it whole reads, one per region.
        List<ByteRange> expectedServedRanges() {
            return expectedRegionStartOffsets().stream()
                .map(offset -> ByteRange.of(offset, Math.min(offset + MERGE_BLOB_REGION_SIZE, blobLength)))
                .toList();
        }

        /// The timestamp of every cached region of the merge blob, keyed by the offset in the blob at which the region starts.
        Map<Long, Long> timestampByCachedRegionStartOffset() {
            final Map<Long, Long> timestamps = new HashMap<>();
            cacheService.iterateCachedRegions((region, frequency) -> {
                if (region.key().equals(cacheKey)) {
                    timestamps.put(region.startOffset(), region.timestampMillis());
                }
            });
            return timestamps;
        }

        /// The length of the region of the merge blob that starts at the given offset, which is shorter than a region for the last one.
        long regionLength(long regionStartOffset) {
            return Math.min(MERGE_BLOB_REGION_SIZE, blobLength - regionStartOffset);
        }

        /// Reads the whole merge blob from the cache, one region at a time, because a cached read cannot span regions.
        byte[] readCachedBlob() throws IOException {
            final byte[] bytes = new byte[Math.toIntExact(blobLength)];
            for (long offset = 0L; offset < blobLength; offset += MERGE_BLOB_REGION_SIZE) {
                final byte[] region = readCachedRegion(offset);
                assertNotNull("region at [" + offset + "] should be cached", region);
                System.arraycopy(region, 0, bytes, Math.toIntExact(offset), region.length);
            }
            return bytes;
        }

        /// Reads the region of the merge blob that starts at the given offset from the cache, or returns `null` if it is not all cached.
        @Nullable
        byte[] readCachedRegion(long regionStartOffset) throws IOException {
            final var cacheFile = cacheService.getCacheFile(
                cacheKey,
                blobLength,
                SharedBlobCacheService.CacheMissHandler.NOOP,
                UNKNOWN_TIMESTAMP
            );
            final byte[] bytes = new byte[Math.toIntExact(regionLength(regionStartOffset))];
            return cacheFile.tryRead(ByteBuffer.wrap(bytes), regionStartOffset) ? bytes : null;
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(cacheService, environment);
        }
    }

    /// Serves a blob from memory the way [org.elasticsearch.xpack.stateless.cache.reader.ObjectStoreCacheBlobReader] serves it from the
    /// object store: ranges are aligned to the cache range size, and a GET past the end of the blob returns fewer bytes. Records the
    /// range of the blob each successful GET returned.
    private static final class InMemoryCacheBlobReader implements CacheBlobReader {
        private final byte[] blob;
        private final long rangeSize;
        private final List<ByteRange> servedRanges = new CopyOnWriteArrayList<>();
        /// Fails every GET while set
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        /// Fails the next GET at each of these blob positions, once
        private final Map<Long, Exception> failuresByPosition = new ConcurrentHashMap<>();
        /// Holds back the response to the next GET at each of these blob positions, until [#releaseHeldGet] is called
        private final Set<Long> positionsToHold = ConcurrentHashMap.newKeySet();
        private final Map<Long, Runnable> heldGets = new ConcurrentHashMap<>();
        /// When set, every GET counts down [#readsStarted] and then blocks its thread until it takes one of these permits
        @Nullable
        private Semaphore readPermits;
        @Nullable
        private CountDownLatch readsStarted;

        InMemoryCacheBlobReader(byte[] blob, long rangeSize) {
            this.blob = blob;
            this.rangeSize = rangeSize;
        }

        @Override
        public ByteRange getRange(long position, int length, long remainingFileLength) {
            return BlobCacheUtils.computeRange(rangeSize, position, length);
        }

        @Override
        public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
            if (readPermits != null) {
                readsStarted.countDown();
                safeAcquire(readPermits);
            }
            final Exception currentFailure = failure.get();
            if (currentFailure != null) {
                listener.onFailure(currentFailure);
                return;
            }
            final Exception failureAtPosition = failuresByPosition.remove(position);
            if (failureAtPosition != null) {
                listener.onFailure(failureAtPosition);
                return;
            }
            if (positionsToHold.remove(position)) {
                assertNull(heldGets.put(position, () -> serve(position, length, listener)));
                return;
            }
            serve(position, length, listener);
        }

        void releaseHeldGet(long position) {
            final Runnable heldGet = heldGets.remove(position);
            assertNotNull("no GET held at [" + position + "]", heldGet);
            heldGet.run();
        }

        private void serve(long position, int length, ActionListener<InputStream> listener) {
            final int start = Math.toIntExact(Math.min(position, blob.length));
            final int end = Math.toIntExact(Math.min(position + length, blob.length));
            servedRanges.add(ByteRange.of(start, end));
            listener.onResponse(new ByteArrayInputStream(blob, start, end - start));
        }
    }

    @Nullable
    private static TimestampFieldValueRange randomTimestampFieldValueRangeOrNull() {
        if (randomBoolean()) {
            return null;
        }
        // any non-negative epoch millis would do, the cap (around the year 2096) only keeps the values realistic
        final long minMillis = randomLongBetween(0L, 4_000_000_000_000L);
        return new TimestampFieldValueRange(minMillis, randomLongBetween(minMillis, 4_000_000_000_000L));
    }

    private static ClusterSettings prefetcherClusterSettings(Settings settings) {
        return new ClusterSettings(
            settings,
            Sets.addToCopy(
                ClusterSettings.BUILT_IN_CLUSTER_SETTINGS,
                SearchCommitPrefetcherDynamicSettings.PREFETCH_COMMITS_UPON_NOTIFICATIONS_ENABLED_SETTING,
                SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING,
                SearchCommitPrefetcherDynamicSettings.PREFETCH_SEARCH_IDLE_TIME_SETTING,
                SearchCommitPrefetcherDynamicSettings.PREFETCH_METRICS_ENABLED_SETTING,
                SearchCommitPrefetcher.BACKGROUND_PREFETCH_ENABLED_SETTING,
                SearchCommitPrefetcher.PREFETCH_REQUEST_SIZE_LIMIT_INDEX_NODE_SETTING,
                SearchCommitPrefetcher.FORCE_PREFETCH_SETTING,
                SearchCommitPrefetcherDynamicSettings.FORCE_PREFETCH_MERGE_BLOBS_SETTING,
                SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT,
                StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_ENABLED_SETTING,
                StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_INDEXING_ENABLED_SETTING,
                StatelessSharedBlobCacheService.STATELESS_CACHE_DEMOTE_CLOSED_SHARD_REGIONS_ENABLED_SETTING,
                StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_DELETED_INDEX_REGIONS_ENABLED_SETTING
            )
        );
    }

    private Map<BccBlob, ByteRange> computeRangesToPrefetch(
        SearchCommitPrefetcher.BCCPreFetchedOffset bccPreFetchedOffset,
        long maxBCCGenerationToPrefetch,
        BlobLocation... blobLocations
    ) {
        assertThat(blobLocations.length, greaterThan(0));
        return getPendingRangesToPrefetch(bccPreFetchedOffset, maxBCCGenerationToPrefetch, Arrays.asList(blobLocations));
    }

    private StatelessCompoundCommit compoundCommit(
        long generation,
        Map<String, BlobLocation> commitFiles,
        Set<String> internalFiles,
        TimestampFieldValueRange timestampRange
    ) {
        return new StatelessCompoundCommit(
            new ShardId("index", "_na_", 0),
            new PrimaryTermAndGeneration(1L, generation),
            1L,
            "_na_",
            commitFiles,
            commitFiles.values().stream().mapToLong(BlobLocation::fileLength).sum(),
            internalFiles,
            0L,
            InternalFilesReplicatedRanges.EMPTY,
            Map.of(),
            timestampRange
        );
    }

    private BlobLocation luceneFile(long generation, long offset, long length) {
        return new BlobLocation(blobFile(generation), offset, length);
    }

    private BccBlob blobFile(long generation) {
        return new BccBlob(BccBlob.blobNameFromGeneration(generation), termAndGen(1, generation));
    }

    private static PrimaryTermAndGeneration termAndGen(long term, long generation) {
        return new PrimaryTermAndGeneration(term, generation);
    }
}
