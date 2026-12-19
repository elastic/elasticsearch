/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.lucene.index.CheckIndex;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexFormatTooNewException;
import org.apache.lucene.index.IndexFormatTooOldException;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.Engine.Searcher;
import org.elasticsearch.index.engine.Engine.SearcherSupplier;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.shard.ShardFieldStats;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.ShardCodecState;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequestTests;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherMetrics;
import org.elasticsearch.xpack.stateless.cache.reader.AtomicMutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.ClosedShardService;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.reshard.ReshardSearchFilters;
import org.mockito.Mockito;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class SearchEngineTests extends AbstractEngineTestCase {

    private final AtomicInteger reshardWarmingCalls = new AtomicInteger();

    @Override
    public String[] tmpPaths() {
        // cache requires a single data path
        return new String[] { createTempDir().toAbsolutePath().toString() };
    }

    @Override
    protected SearchEngine newSearchEngineSubclass(
        EngineConfig searchConfig,
        ClusterSettings clusterSettings,
        NodeEnvironment nodeEnvironment
    ) {
        ReshardSearchFilters reshardSearchFilters = new ReshardSearchFilters(Settings.EMPTY);
        return new SearchEngine(
            searchConfig,
            new ClosedShardService(),
            sharedBlobCacheService,
            clusterSettings,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new SearchCommitPrefetcherDynamicSettings(clusterSettings),
            newReaderHeapBreaker(),
            StatelessReaderHeapMetrics.NOOP,
            reshardSearchFilters,
            SearchCommitPrefetcherMetrics.NOOP
        ) {
            @Override
            public void warmReaderCacheAfterResharding() {
                reshardWarmingCalls.incrementAndGet();
                super.warmReaderCacheAfterResharding();
            }

            @Override
            public void close() throws IOException {
                try {
                    super.close();
                } finally {
                    IOUtils.close(searchConfig.getStore()::decRef, nodeEnvironment, reshardSearchFilters);
                }
            }
        };
    }

    private static long getCurrentGeneration(SearchEngine engine) {
        return engine.getCurrentPrimaryTermAndGeneration().generation();
    }

    public void testFieldInfoCachingDirectoryWrapsSearchEngineDirectory() throws IOException {
        assumeTrue(
            "requires the per-Directory FieldInfo cache feature flag",
            org.elasticsearch.index.store.FieldInfoCachingDirectory.FEATURE_FLAG.isEnabled()
        );
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            for (int i = 0; i < 3; i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
                indexEngine.flush();
            }
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            try (Searcher searcher = searchEngine.acquireSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                DirectoryReader reader = searcher.getDirectoryReader();
                boolean sawCachingDir = false;
                for (org.apache.lucene.index.LeafReaderContext leaf : reader.leaves()) {
                    org.apache.lucene.index.SegmentReader sr = org.elasticsearch.common.lucene.Lucene.tryUnwrapSegmentReader(leaf.reader());
                    assertNotNull("expected SegmentReader at leaf", sr);
                    if (org.elasticsearch.index.store.FieldInfoCachingDirectory.unwrap(sr.getSegmentInfo().info.dir) != null) {
                        sawCachingDir = true;
                    }
                }
                // Wiring check: at least one SearchEngine leaf must surface the FieldInfoCachingDirectory via SegmentInfo.dir.
                // This is what CachingFieldInfosFormat consults to reach the per-Directory cache. Identity assertions across
                // leaves are deliberately not made here because the system fields (_id, _seq_no, _version, etc.) carry DV
                // generations that vary per segment in stateless; those are covered in CachingFieldInfosFormatTests against a
                // schema with stable DV gens.
                assertTrue("expected at least one SearchEngine leaf to see FieldInfoCachingDirectory via SegmentInfo.dir", sawCachingDir);
            }
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    /**
     * The index and search engines of a shard each have their own {@link Store}, the search engine's built on a
     * {@link SearchDirectory}, and their segments reach that Store's {@link ShardCodecStateDirectory} through
     * {@code SegmentInfo.dir}.
     */
    public void testSegmentsReachShardCodecStateOfTheirOwnStore() throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            int flushes = between(1, 5);
            for (int i = 0; i < flushes; i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
                indexEngine.flush();
            }
            indexEngine.refresh("test");
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            Store indexStore = indexEngine.config().getStore();
            Store searchStore = searchEngine.config().getStore();
            assertThat(SearchDirectory.unwrapDirectory(searchStore.directory()), notNullValue());
            State indexState = ShardCodecStateDirectory.getOrCreate(indexStore.directory(), State.class, State::new);
            State searchState = ShardCodecStateDirectory.getOrCreate(searchStore.directory(), State.class, State::new);
            assertThat(searchState, not(sameInstance(indexState)));

            assertSegmentsReachState(indexEngine, indexState);
            assertSegmentsReachState(searchEngine, searchState);
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    private static void assertSegmentsReachState(Engine engine, State expected) {
        try (Searcher searcher = engine.acquireSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            List<LeafReaderContext> leaves = searcher.getDirectoryReader().leaves();
            assertThat(leaves, not(empty()));
            for (LeafReaderContext leaf : leaves) {
                SegmentReader segmentReader = Lucene.tryUnwrapSegmentReader(leaf.reader());
                assertThat(segmentReader, notNullValue());
                State state = ShardCodecStateDirectory.getOrCreate(segmentReader.getSegmentInfo().info.dir, State.class, () -> {
                    throw new AssertionError("state must already exist");
                });
                assertThat(state, sameInstance(expected));
            }
        }
    }

    private static final class State implements ShardCodecState {
        @Override
        public long ramBytesUsed() {
            return 0;
        }
    }

    public void testShardFieldStatsComputedFromCurrentReader() throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            // On the seed commit no segments have been indexed yet, so the field count is zero.
            ShardFieldStats initial = searchEngine.shardFieldStats();
            assertNotNull("shardFieldStats() should never be null on SearchEngine", initial);
            assertEquals(0, initial.numSegments());
            assertEquals(0, initial.totalFields());

            for (int i = 0; i < 3; i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
                indexEngine.flush();
            }
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            ShardFieldStats after = searchEngine.shardFieldStats();
            assertNotNull("expected shard field stats after commits processed", after);
            assertTrue("expected at least one segment after indexing/flushing", after.numSegments() >= 1);
            assertTrue("expected non-zero total fields after indexing", after.totalFields() > 0);
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testCommitNotifications() throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            assertThat("Index engine recovery executes 2 commits", indexEngine.getCurrentGeneration(), equalTo(2L));
            assertThat("Search engine recovery executes 1 commit", getCurrentGeneration(searchEngine), equalTo(1L));

            int notifications = notifyCommits(indexEngine, searchEngine);
            assertThat(searchEngine.getPendingCommitNotifications(), equalTo((long) notifications));
            assertThat(getCurrentGeneration(searchEngine), equalTo(1L));
            assertThat("Index engine is 1 commit ahead after recovery", notifications, equalTo(1));

            searchTaskQueue.runAllRunnableTasks();

            assertThat(getCurrentGeneration(searchEngine), equalTo(indexEngine.getCurrentGeneration()));
            assertThat(searchEngine.getPendingCommitNotifications(), equalTo(0L));

            final int flushes = randomBoolean() ? randomInt(20) : 0;
            if (flushes > 0) {
                for (int i = 0; i < flushes; i++) {
                    indexEngine.index(randomDoc(String.valueOf(i)));
                    indexEngine.flush();
                }
            }
            assertThat(indexEngine.getCurrentGeneration(), equalTo(2L + flushes));

            notifications = notifyCommits(indexEngine, searchEngine);
            assertThat(searchEngine.getPendingCommitNotifications(), equalTo((long) notifications));
            assertThat(getCurrentGeneration(searchEngine), equalTo(2L));
            assertThat(notifications, equalTo(flushes));

            searchTaskQueue.runAllRunnableTasks();

            assertThat(getCurrentGeneration(searchEngine), equalTo(indexEngine.getCurrentGeneration()));
            assertThat(getCurrentGeneration(searchEngine), equalTo(1L + 1L + flushes));
            assertThat(searchEngine.getPendingCommitNotifications(), equalTo(0L));
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testBlobReadsBeforeCommitUpdatesReferenceOnlyNetNewBlobFiles() throws IOException {
        final var indexConfig = indexConfig(
            Settings.builder()
                .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
                .build()
        );
        final var searchTaskQueue = new DeterministicTaskQueue();
        Set<BccBlob> bccBlobsReadCurrentCommit = ConcurrentCollections.newConcurrentSet();
        Set<BccBlob> bccBlobReadPreviousCommits = ConcurrentCollections.newConcurrentSet();
        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue, (searchDirectory, statelessCompoundCommit) -> {
                for (var commitBlobLocation : statelessCompoundCommit.commitFiles().values()) {
                    bccBlobsReadCurrentCommit.add(commitBlobLocation.bccBlob());
                }
            }, ((cacheBlobReaderService, blobFile) -> {
                if (bccBlobsReadCurrentCommit.isEmpty()) {
                    assertFalse(
                        "Unexpected read for blobs from previous commits before updating commit",
                        bccBlobReadPreviousCommits.contains(blobFile)
                    );
                }
            }))
        ) {
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();
            assertThat(getCurrentGeneration(searchEngine), equalTo(indexEngine.getCurrentGeneration()));
            assertThat(searchEngine.getPendingCommitNotifications(), equalTo(0L));

            int flushesCount = randomIntBetween(5, 50);
            for (int i = 0; i < flushesCount; i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
                indexEngine.flush();
                if (randomBoolean()) {
                    notifyCommits(indexEngine, searchEngine);
                }
                if (searchTaskQueue.hasRunnableTasks() && randomBoolean()) {
                    // a new commit update is going to be processed
                    bccBlobReadPreviousCommits.addAll(bccBlobsReadCurrentCommit);
                    bccBlobsReadCurrentCommit.clear();
                    searchTaskQueue.runRandomTask();
                }
            }
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testCommitNotificationsAfterCorruption() throws IOException {
        final var indexConfig = indexConfig();

        try (var indexEngine = newIndexEngine(indexConfig)) {
            final int flushesBeforeCorruption = randomBoolean() ? randomInt(20) : 0;
            if (flushesBeforeCorruption > 0) {
                for (int i = 0; i < flushesBeforeCorruption; i++) {
                    indexEngine.index(randomDoc(String.valueOf(i)));
                    indexEngine.flush();
                }
                assertThat(indexEngine.getCurrentGeneration(), equalTo(2L + flushesBeforeCorruption));
            }

            final var searchTaskQueue = new DeterministicTaskQueue();
            try (var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)) {
                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();

                final long searchGenerationBeforeCorruption = getCurrentGeneration(searchEngine);
                assertThat(searchGenerationBeforeCorruption, equalTo(indexEngine.getCurrentGeneration()));

                final int flushesAfterCorruption = randomIntBetween(1, 20);
                for (int i = 0; i < flushesAfterCorruption; i++) {
                    indexEngine.index(randomDoc(String.valueOf(i)));
                    indexEngine.flush();
                }
                assertThat(indexEngine.getCurrentGeneration(), equalTo(2L + flushesBeforeCorruption + flushesAfterCorruption));

                int notifications = notifyCommits(indexEngine, searchEngine);
                assertThat(searchEngine.getPendingCommitNotifications(), equalTo((long) notifications));
                assertThat(getCurrentGeneration(searchEngine), equalTo(searchGenerationBeforeCorruption));

                searchEngine.failEngine("test", randomCorruptionException());
                // Pending notifications are not processed once engine is closed.
                searchTaskQueue.runAllRunnableTasks();
                assertThat(searchEngine.getPendingCommitNotifications(), equalTo((long) notifications));
                assertThat(getCurrentGeneration(searchEngine), equalTo(searchGenerationBeforeCorruption));
            }
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testFailEngineWithCorruption() throws IOException {
        final SearchEngine searchEngine = newSearchEngine();
        try (searchEngine) {
            assertThat(searchEngine.segments(), empty());
            var store = searchEngine.config().getStore();
            assertThat(store.isMarkedCorrupted(), is(false));

            final Exception exception = randomCorruptionException();
            searchEngine.failEngine("test", exception);

            assertThat(store.isMarkedCorrupted(), is(true));
            expectThrows(AlreadyClosedException.class, searchEngine::segments);
            var listener = searchEngine.config().getEventListener();
            assertThat(listener, instanceOf(CapturingEngineEventListener.class));
            assertThat(((CapturingEngineEventListener) listener).reason.get(), equalTo("test"));
            assertThat(((CapturingEngineEventListener) listener).exception.get(), sameInstance(exception));
        }
        verify(sharedBlobCacheService).forceEvict(any());
    }

    public void testMarkedStoreCorrupted() throws IOException {
        final SearchEngine searchEngine = newSearchEngine();
        try (searchEngine) {
            var store = searchEngine.config().getStore();
            assertThat(store.isMarkedCorrupted(), is(false));
            var directory = SearchDirectory.unwrapDirectory(store.directory());
            assertThat(directory.isMarkedAsCorrupted(), is(false));
            var files = directory.listAll();
            assertThat(files, arrayWithSize(1));

            store.markStoreCorrupted(new IOException(randomCorruptionException()));

            assertThat(store.isMarkedCorrupted(), is(true));
            assertThat(directory.isMarkedAsCorrupted(), is(true));
            assertThat(directory.listAll(), arrayWithSize(files.length + 1));
            assertThat(Stream.of(directory.listAll()).filter(s -> s.startsWith(Store.CORRUPTED_MARKER_NAME_PREFIX)).count(), equalTo(1L));
        }
        verify(sharedBlobCacheService).forceEvict(any());
    }

    /// Without the guard, the prefetcher would fork and call the mocked cache, which never completes the listener.
    public void testMergeBlobNotificationSkipsPrefetchWhenStoreIsClosing() throws IOException {
        final SearchEngine searchEngine = newSearchEngine();
        try (searchEngine) {
            final Store store = searchEngine.config().getStore();
            // the engine and the test each release a reference on close, so take one for close() to release
            store.incRef();
            store.close();
            assertTrue(store.isClosing());

            final long minMillis = randomNonNegativeLong() / 2;
            final var future = new PlainActionFuture<Void>();
            searchEngine.onMergeBlobNotification(
                new MergeBlob(MergeBlob.blobName(randomByteArrayOfLength(StringHelper.ID_LENGTH)), randomLongBetween(1L, 100L)),
                randomLongBetween(1L, ByteSizeValue.ofGb(1).getBytes()),
                randomBoolean() ? null : new TimestampFieldValueRange(minMillis, randomLongBetween(minMillis, Long.MAX_VALUE / 2)),
                future
            );
            assertTrue("responds right away, without prefetching", future.isDone());
            safeGet(future);
            assertThat(searchEngine.getTotalPrefetchedMergeBlobBytes(), equalTo(0L));
        }
    }

    private Exception randomCorruptionException() {
        return switch (randomInt(2)) {
            case 0 -> new CorruptIndexException("Test corruption", "test");
            case 1 -> new IndexFormatTooOldException("Test corruption", "test");
            case 2 -> new IndexFormatTooNewException("Test corruption", 0, 0, 0);
            default -> throw new AssertionError("Unexpected value");
        };
    }

    public void testAcquiredPrimaryTermAndGenerations() throws IOException {
        final AtomicLong primaryTerm = new AtomicLong(randomLongBetween(1L, 1_000L));
        final var indexConfig = indexConfig(Settings.EMPTY, Settings.EMPTY, primaryTerm::get);
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            var gen = new PrimaryTermAndGeneration(primaryTerm.get(), 2L);

            // initial commit acquired
            assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), contains(gen));
            assertThat(
                searchEngine.getCurrentPrimaryTermAndGeneration(),
                equalTo(new PrimaryTermAndGeneration(primaryTerm.get(), indexEngine.getCurrentGeneration()))
            );

            {
                // new searcher is recorded
                var searcher = searchEngine.acquireSearcher("test", SplitShardCountSummary.IRRELEVANT);
                assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), contains(gen));
                searcher.close();
            }

            {
                // record is removed when all searchers are closed
                var searchers = IntStream.range(0, randomIntBetween(2, 50))
                    .mapToObj(i -> searchEngine.acquireSearcher("searcher#" + i, SplitShardCountSummary.IRRELEVANT))
                    .collect(Collectors.toCollection(ArrayList::new));
                searchers.forEach(searcher -> assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), contains(gen)));

                Collections.shuffle(searchers, random());

                indexEngine.index(randomDoc("a"));
                indexEngine.flush();

                var gen2 = new PrimaryTermAndGeneration(primaryTerm.get(), gen.generation() + 1);

                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();

                searchers.forEach(searcher -> {
                    assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), containsInAnyOrder(gen, gen2));
                    searcher.close();
                });
                assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), hasItem(gen2));
            }

            {
                // multiple generations are tracked
                final Map<PrimaryTermAndGeneration, Engine.Searcher> searchers = new HashMap<>();

                final int newGenerations = randomIntBetween(1, 50);
                for (int i = 0; i < newGenerations; i++) {

                    searchers.forEach((key, ignored) -> assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), hasItem(key)));

                    indexEngine.index(randomDoc(String.valueOf(i)));
                    indexEngine.flush();
                    notifyCommits(indexEngine, searchEngine);
                    searchTaskQueue.runAllRunnableTasks();

                    if (randomBoolean() && searchers.isEmpty() == false) {
                        var key = randomFrom(searchers.keySet());
                        assertThat(searchEngine.getAcquiredPrimaryTermAndGenerations(), hasItem(key));
                        IOUtils.close(searchers.remove(key));
                    }

                    if (randomBoolean()) {
                        var key = new PrimaryTermAndGeneration(primaryTerm.get(), indexEngine.getCurrentGeneration());
                        searchers.put(key, searchEngine.acquireSearcher("searcher#" + i, SplitShardCountSummary.IRRELEVANT));
                    }
                }

                assertThat(indexEngine.getCurrentGeneration(), equalTo(2L + newGenerations + 1L));
                IOUtils.close(searchers.values());
                assertThat(
                    searchEngine.getAcquiredPrimaryTermAndGenerations(),
                    hasItem(new PrimaryTermAndGeneration(primaryTerm.get(), indexEngine.getCurrentGeneration()))
                );
            }
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testDoesNotRegisterListenersWithOldPrimaryTerm() throws Exception {
        AtomicLong primaryTerm = new AtomicLong(randomLongBetween(1L, 100L));
        long initialPrimaryTerm = primaryTerm.get();
        var indexConfig = indexConfig(Settings.EMPTY, Settings.EMPTY, primaryTerm::get);
        var searchTaskQueue = new DeterministicTaskQueue();
        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();
            assertThat(indexEngine.getCurrentGeneration(), equalTo(2L));
            assertThat(searchEngine.getCurrentPrimaryTermAndGeneration(), equalTo(new PrimaryTermAndGeneration(initialPrimaryTerm, 2L)));

            // Listener for existing generation completes immediately
            AtomicBoolean initialTermSecondGenerationListenerCalled = new AtomicBoolean(false);
            assertFalse(
                searchEngine.addOrExecuteSegmentGenerationListener(
                    new PrimaryTermAndGeneration(initialPrimaryTerm, 2L),
                    new ActionListener<>() {
                        @Override
                        public void onResponse(Long l) {
                            assertThat(l, equalTo(2L));
                            initialTermSecondGenerationListenerCalled.set(true);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            assert false;
                        }
                    }
                )
            );
            assertTrue(initialTermSecondGenerationListenerCalled.get());

            // Listener for a future primary term and existing generation shouldn't be executed immediately
            AtomicBoolean nextTermSecondGenerationListenerCalled = new AtomicBoolean(false);
            assertTrue(
                searchEngine.addOrExecuteSegmentGenerationListener(
                    new PrimaryTermAndGeneration(initialPrimaryTerm + 1, 2L),
                    new ActionListener<>() {
                        @Override
                        public void onResponse(Long l) {
                            assertThat(l, equalTo(3L));
                            nextTermSecondGenerationListenerCalled.set(true);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            assert false;
                        }
                    }
                )
            );
            assertFalse(nextTermSecondGenerationListenerCalled.get());

            // The listener for a future generation is expected to be executed in the future
            AtomicBoolean initialTermThirdGenerationListenerCalled = new AtomicBoolean(false);
            assertTrue(
                searchEngine.addOrExecuteSegmentGenerationListener(
                    new PrimaryTermAndGeneration(initialPrimaryTerm, 3L),
                    new ActionListener<>() {
                        @Override
                        public void onResponse(Long l) {
                            assertThat(l, equalTo(3L));
                            initialTermThirdGenerationListenerCalled.set(true);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            assert false;
                        }
                    }
                )
            );
            assertFalse(initialTermThirdGenerationListenerCalled.get());

            // Listener for a future primary term and future generation is expected to be executed in the future
            AtomicBoolean nextTermFourthGenerationListenerCalled = new AtomicBoolean(false);
            assertTrue(
                searchEngine.addOrExecuteSegmentGenerationListener(
                    new PrimaryTermAndGeneration(initialPrimaryTerm + 1, 4L),
                    new ActionListener<>() {
                        @Override
                        public void onResponse(Long l) {
                            assertThat(l, equalTo(4L));
                            nextTermFourthGenerationListenerCalled.set(true);
                        }

                        @Override
                        public void onFailure(Exception e) {}
                    }
                )
            );
            assertFalse(nextTermFourthGenerationListenerCalled.get());

            // Bump the primary term and generation and sync it with the search engine
            primaryTerm.incrementAndGet();
            for (int i = 0; i < randomIntBetween(1, 10); i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
            }
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            // The search engine has moved to the next primary term
            assertThat(
                searchEngine.getCurrentPrimaryTermAndGeneration(),
                equalTo(new PrimaryTermAndGeneration(initialPrimaryTerm + 1, 3L))
            );
            // The listener for the current term and past generation has been called
            assertTrue(nextTermSecondGenerationListenerCalled.get());
            // The listener for the previous primary term and current generation has been called
            assertTrue(initialTermThirdGenerationListenerCalled.get());
            // The listener for the current term and future generation has NOT been called
            assertFalse(nextTermFourthGenerationListenerCalled.get());

            // The listener for the initial primary term now executes immediately since the
            // search engine has moved on the next term
            AtomicBoolean initialTermFourthGenerationCalled = new AtomicBoolean(false);
            assertFalse(
                searchEngine.addOrExecuteSegmentGenerationListener(
                    new PrimaryTermAndGeneration(initialPrimaryTerm, 4L),
                    new ActionListener<>() {
                        @Override
                        public void onResponse(Long l) {
                            assertThat(l, equalTo(3L));
                            initialTermFourthGenerationCalled.set(true);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            assert false;
                        }
                    }
                )
            );
            assertTrue(initialTermFourthGenerationCalled.get());
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    /**
     * Test that pruning file metadata in SearchDirectory works. We do this through 3 means:
     * 1. Check that segments_N files are deleted as appropriate.
     * 2. Check that checkIndex does not fail (i.e., check we still have consistent set of files).
     * 3. Check that checkIndex does fail when removing one random (non-segments_N) file
     *    (i.e., check that we removed all the necessary files).
     */
    public void testPruneFileMetadata() throws IOException {
        final AtomicLong primaryTerm = new AtomicLong(randomLongBetween(1L, 1_000L));
        final var indexConfig = indexConfig(Settings.EMPTY, Settings.EMPTY, primaryTerm::get);
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            var generation = 2L;

            assertThat(segmentNFiles(searchEngine), equalTo(Set.of(segmentsNFileName(generation))));

            CheckIndex checkIndex = new CheckIndex(searchEngine.getEngineConfig().getStore().directory());
            assertThat(checkIndex.checkIndex().clean, is(true));

            int commits = between(1, 20);
            Map<String, Engine.Searcher> searchers = new HashMap<>();
            for (int i = 0; i < commits; ++i) {
                indexEngine.index(randomDoc(String.valueOf(i)));
                indexEngine.flush();
                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();
                generation++;

                assertThat(segmentNFiles(searchEngine), equalTo(Sets.union(Set.of(segmentsNFileName(generation)), searchers.keySet())));
                assertThat(checkIndex.checkIndex().clean, is(true));

                if (randomBoolean()) {
                    searchers.put(
                        segmentsNFileName(generation),
                        searchEngine.acquireSearcher("searcher#" + i, SplitShardCountSummary.IRRELEVANT)
                    );
                }
                if (randomBoolean() && searchers.isEmpty() == false) {
                    var file = randomFrom(searchers.keySet());
                    searchers.remove(file).close();
                }
            }
            assertThat(indexEngine.getCurrentGeneration(), equalTo(generation));

            IOUtils.close(searchers.values());

            // commit once more to trigger file pruning.
            indexEngine.index(randomDoc("final"));
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();
            generation++;

            assertThat(segmentNFiles(searchEngine), equalTo(Set.of(segmentsNFileName(generation))));
            assertThat(checkIndex.checkIndex().clean, is(true));

            List<String> files = listFiles(searchEngine);
            String fileToRemove = randomValueOtherThan(segmentsNFileName(generation), () -> randomFrom(files));
            SearchDirectory directory = SearchDirectory.unwrapDirectory(searchEngine.getEngineConfig().getStore().directory());
            directory.retainFiles(
                files.stream()
                    .filter(f -> f.equals(fileToRemove) == false && f.startsWith(IndexFileNames.SEGMENTS))
                    .collect(Collectors.toSet())
            );

            assertThat(checkIndex.checkIndex().clean, is(false));
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testLatestUploadedTermAndGenUpdatedOnCommitNotification() throws IOException {
        final var objectStoreUploadTracker = spy(new AtomicMutableObjectStoreUploadTracker());
        final SearchEngine searchEngine = spy(newSearchEngineFromIndexEngine(searchConfig(objectStoreUploadTracker)));
        // Disable commit notification processing to show latestUploadedGen does not depend on it
        doReturn(false).when(searchEngine).addOrExecuteSegmentGenerationListener(any(), anyActionListener());
        try (searchEngine) {
            final var indexShardRoutingTable = NewCommitNotificationRequestTests.randomIndexShardRoutingTable();
            final long primaryTerm = randomLongBetween(10, 42);
            final long ccGen = randomLongBetween(10, 100);
            final long bccGen = randomLongBetween(5, ccGen);

            // 1st notification for commit creation
            final long latestUploadedGen = bccGen - 1;
            final var latestUploadedTermAndGen = new PrimaryTermAndGeneration(primaryTerm, latestUploadedGen);
            final var latestUploadedTermAndGenPlus1 = new PrimaryTermAndGeneration(primaryTerm, latestUploadedGen + 1);

            final var compoundCommit = buildCompoundCommit(indexShardRoutingTable.shardId(), primaryTerm, ccGen);
            searchEngine.onCommitNotification(
                new NewCommitNotification(compoundCommit, bccGen, latestUploadedTermAndGen, 1L, "_node_id"),
                new PlainActionFuture<>()
            );
            verify(objectStoreUploadTracker, times(1)).updateLatestUploadedBcc(latestUploadedTermAndGen);
            verify(objectStoreUploadTracker, times(1)).updateLatestCommitInfo(compoundCommit.primaryTermAndGeneration(), "_node_id");
            var uploadInfoGen = objectStoreUploadTracker.getLatestUploadInfo(latestUploadedTermAndGen);
            assertThat(uploadInfoGen.isUploaded(), is(true));
            var uploadInfoGenPlus1 = objectStoreUploadTracker.getLatestUploadInfo(latestUploadedTermAndGenPlus1);
            assertThat(uploadInfoGenPlus1.isUploaded(), is(false));

            // 2nd notification for commit upload
            Mockito.clearInvocations(objectStoreUploadTracker);
            searchEngine.onCommitNotification(
                new NewCommitNotification(compoundCommit, bccGen, latestUploadedTermAndGenPlus1, 1L, "_node_id"),
                new PlainActionFuture<>()
            );
            verify(objectStoreUploadTracker, times(1)).updateLatestUploadedBcc(latestUploadedTermAndGenPlus1);
            verify(objectStoreUploadTracker, times(1)).updateLatestCommitInfo(compoundCommit.primaryTermAndGeneration(), "_node_id");
            assertThat(uploadInfoGen.isUploaded(), is(true));
            assertThat(uploadInfoGenPlus1.isUploaded(), is(true));

            // 3rd notification is a delayed one that has smaller uploaded bcc gen, ensure we do not go backwards in terms of tracking
            Mockito.clearInvocations(objectStoreUploadTracker);
            final var latestUploadedTermAndGenMinusN = new PrimaryTermAndGeneration(
                primaryTerm,
                latestUploadedGen - randomLongBetween(0, 2)
            );
            var compoundCommitGenMinusN = buildCompoundCommit(indexShardRoutingTable.shardId(), primaryTerm, ccGen - 1);
            searchEngine.onCommitNotification(
                new NewCommitNotification(
                    compoundCommitGenMinusN,
                    latestUploadedTermAndGenMinusN.generation(),
                    latestUploadedTermAndGenMinusN,
                    1L,
                    "_node_id"
                ),
                new PlainActionFuture<>()
            );
            verify(objectStoreUploadTracker, times(1)).updateLatestUploadedBcc(latestUploadedTermAndGenMinusN);
            verify(objectStoreUploadTracker, times(1)).updateLatestCommitInfo(
                compoundCommitGenMinusN.primaryTermAndGeneration(),
                "_node_id"
            );
            var uploadInfoGenMinusN = objectStoreUploadTracker.getLatestUploadInfo(latestUploadedTermAndGenMinusN);
            assertThat(uploadInfoGenMinusN.isUploaded(), is(true));
            assertThat(uploadInfoGen.isUploaded(), is(true));
            assertThat(uploadInfoGenPlus1.isUploaded(), is(true));
        }
    }

    public void testAcquireLastIndexCommit() throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();
        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            int numDocs = between(0, 100);
            for (int i = 0; i < numDocs; i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
            }
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();
            Engine.IndexCommitRef commit1 = searchEngine.acquireLastIndexCommit(false);
            try (DirectoryReader reader = DirectoryReader.open(commit1.getIndexCommit())) {
                assertThat(reader.numDocs(), equalTo(numDocs));
            }
            int moreDocs = between(0, 100);
            for (int i = 0; i < moreDocs; i++) {
                indexEngine.index(randomDoc("more-" + i));
            }
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();
            Engine.IndexCommitRef commit2 = searchEngine.acquireLastIndexCommit(false);
            try (DirectoryReader reader = DirectoryReader.open(commit2.getIndexCommit())) {
                assertThat(reader.numDocs(), equalTo(numDocs + moreDocs));
            }
            var error = expectThrows(IllegalArgumentException.class, () -> searchEngine.acquireLastIndexCommit(true).close());
            assertThat(error.getMessage(), containsString("Search engine does not support acquiring last index commit with flush_first"));
            if (randomBoolean()) {
                int extraDocs = between(0, 100);
                for (int i = 0; i < extraDocs; i++) {
                    indexEngine.index(randomDoc("extra-" + i));
                }
                indexEngine.flush();
                notifyCommits(indexEngine, searchEngine);
            }
            try (DirectoryReader reader = DirectoryReader.open(commit1.getIndexCommit())) {
                assertThat(reader.numDocs(), equalTo(numDocs));
            }
            try (DirectoryReader reader = DirectoryReader.open(commit2.getIndexCommit())) {
                assertThat(reader.numDocs(), equalTo(numDocs + moreDocs));
            }
            IOUtils.close(commit1, commit2);
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testLastAcquiredSearcherTimestampIsRecorded() throws IOException {
        final AtomicLong primaryTerm = new AtomicLong(randomLongBetween(1L, 1_000L));
        final var indexConfig = indexConfig(Settings.EMPTY, Settings.EMPTY, primaryTerm::get);
        final var searchTaskQueue = new WallClockTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();
            searchTaskQueue.advanceTime();

            try (var ignored = searchEngine.acquireSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
                assertThat(searchEngine.getLastSearcherAcquiredTime(), is(0L));
                assertThat(searchEngine.getMillisSinceLastSearcherAcquired(), is(Long.MAX_VALUE));
            }

            try (
                var ignored = searchEngine.acquireSearcher(
                    randomFrom(Engine.CAN_MATCH_SEARCH_SOURCE, Engine.SEARCH_SOURCE),
                    SplitShardCountSummary.IRRELEVANT
                )
            ) {
                assertThat(searchEngine.getLastSearcherAcquiredTime(), is(searchTaskQueue.getCurrentWallClockMillis()));
                assertThat(searchEngine.getMillisSinceLastSearcherAcquired(), is(0L));
            }
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testSetLastSearcherIsOnlyUpdatedWhenNewer() throws IOException {
        final AtomicLong primaryTerm = new AtomicLong(randomLongBetween(1L, 1_000L));
        final var indexConfig = indexConfig(Settings.EMPTY, Settings.EMPTY, primaryTerm::get);
        final var searchTaskQueue = new WallClockTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            assertThat(searchEngine.getLastSearcherAcquiredTime(), equalTo(0L));

            // values <= 0 mean that no search has happened
            searchEngine.setLastSearcherAcquiredTime(randomLongBetween(Long.MIN_VALUE, 0L));
            assertThat(searchEngine.getLastSearcherAcquiredTime(), equalTo(0L));

            final long now = searchTaskQueue.getCurrentWallClockMillis();
            searchEngine.setLastSearcherAcquiredTime(now - 10L);
            assertThat(searchEngine.getLastSearcherAcquiredTime(), equalTo(now - 10L));
            assertThat(searchEngine.getMillisSinceLastSearcherAcquired(), equalTo(10L));

            searchEngine.setLastSearcherAcquiredTime(now - 20L);
            assertThat(searchEngine.getLastSearcherAcquiredTime(), equalTo(now - 10L));

            searchEngine.setLastSearcherAcquiredTime(randomLongBetween(Long.MIN_VALUE, 0L));
            assertThat(searchEngine.getLastSearcherAcquiredTime(), equalTo(now - 10L));

            // a timestamp in the future, e.g. from a node whose clock is ahead, counts as a search that happened right now
            searchEngine.setLastSearcherAcquiredTime(randomLongBetween(now + 1, Long.MAX_VALUE));
            assertThat(searchEngine.getLastSearcherAcquiredTime(), equalTo(now));
            assertThat(searchEngine.getMillisSinceLastSearcherAcquired(), equalTo(0L));
        }

        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    /**
     * A {@link DeterministicTaskQueue} whose thread pool has a wall clock with a realistic epoch offset from the relative clock. The
     * default thread pool reports the same value for both clocks, so it cannot tell them apart.
     */
    private static class WallClockTaskQueue extends DeterministicTaskQueue {

        private final long wallClockOffsetMillis = randomLongBetween(1_600_000_000_000L, 2_000_000_000_000L);

        long getCurrentWallClockMillis() {
            return getCurrentTimeMillis() + wallClockOffsetMillis;
        }

        @Override
        public ThreadPool getThreadPool(Function<Runnable, Runnable> runnableWrapper) {
            return new DeterministicThreadPool(runnableWrapper) {
                @Override
                public long absoluteTimeInMillis() {
                    return getCurrentWallClockMillis();
                }
            };
        }
    }

    /**
     * Check that we can get a searcher for a specific commit from a segment file name and associated metadata.
     * This is used for PIT relocation and should also take into account the searcher wrapper
     */
    public void testAcquiredSearcherForCommit() throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();
        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            int numDocs = between(0, 100);
            for (int i = 0; i < numDocs; i++) {
                indexEngine.index(randomDoc(String.valueOf(i)));
            }
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            Engine.IndexCommitRef commit1 = searchEngine.acquireLastIndexCommit(false);
            Map<String, BlobFileRanges> metadata;
            try (DirectoryReader reader = DirectoryReader.open(commit1.getIndexCommit())) {
                assertThat(reader.numDocs(), equalTo(numDocs));
                SearchDirectory searchDirectory = SearchDirectory.unwrapDirectory(reader.directory());
                metadata = searchDirectory.getBlobFileRangesForFiles(commit1.getIndexCommit().getFileNames());
            }
            String segmentsFileName = commit1.getIndexCommit().getSegmentsFileName();

            int moreDocs = between(0, 100);
            for (int i = 0; i < moreDocs; i++) {
                indexEngine.index(randomDoc("more-" + i));
            }
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            Engine.IndexCommitRef commit2 = searchEngine.acquireLastIndexCommit(false);
            try (DirectoryReader reader = DirectoryReader.open(commit2.getIndexCommit())) {
                assertThat(reader.numDocs(), equalTo(numDocs + moreDocs));
            }

            PlainActionFuture<Boolean> wrapperCalled = new PlainActionFuture<>();
            PlainActionFuture<Boolean> searcherClosed = new PlainActionFuture<>();
            Function<Searcher, Searcher> wrapper = s -> {
                wrapperCalled.onResponse(Boolean.TRUE);
                return new Searcher(
                    "my_wrapper",
                    s.getDirectoryReader(),
                    s.getSimilarity(),
                    s.getQueryCache(),
                    s.getQueryCachingPolicy(),
                    new Closeable() {
                        @Override
                        public void close() throws IOException {
                            s.close();
                            searcherClosed.onResponse(Boolean.TRUE);
                        }
                    }
                );
            }; // no-op wrapper

            ActionListener<SearcherSupplier> listener = ActionListener.wrap(supplier -> {
                try (supplier) {
                    try (Searcher searcher = supplier.acquireSearcher("test")) {
                        assertEquals("my_wrapper", searcher.source());
                        assertThat(searcher.getDirectoryReader().numDocs(), equalTo(numDocs));
                    }
                }
            }, e -> { fail("listener should not have failed: " + e.getMessage()); });

            // try getting a searcher for commit1
            searchEngine.acquireSearcherForCommit(segmentsFileName, metadata, wrapper, null, SplitShardCountSummary.IRRELEVANT, listener);
            searchTaskQueue.runAllRunnableTasks();
            assertTrue(wrapperCalled.actionGet(TimeValue.timeValueSeconds(1L)));
            assertTrue(searcherClosed.actionGet(TimeValue.timeValueSeconds(1L)));

            IOUtils.close(commit1, commit2);
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    /**
     * Verifies that closing a relocated PIT {@link SearcherSupplier} before any search is issued
     * ("unprimed") releases the store reference and shared commit reader that were acquired during
     * {@link SearchEngine#acquireSearcherForCommit}.
     *
     * <p>{@link SearchEngine#acquireSearcherForCommit} registers a {@code RelocatedPITReader} in
     * {@code SearchEngine.RelocatedPITReaderTracker} and returns a lazy-initialisation wrapper
     * {@link SearcherSupplier}: the real underlying supplier (the {@code delegate}) is only acquired
     * on the first {@code acquireSearcher} call, deferring the Lucene searcher open until a search
     * actually arrives. Until then the supplier is "unprimed" — {@code delegate} is {@code null}.
     * The supplier is handed to {@code PITRelocationService}, which registers it with
     * {@code SearchService} once the shard reaches STARTED. When the {@code SearchService.Reaper}
     * expires a context before any search is issued, it closes the supplier while {@code delegate}
     * is still {@code null}. Closing an unprimed supplier must remove the {@code RelocatedPITReader}
     * from {@code SearchEngine.RelocatedPITReaderTracker.trackedReaders} and release its
     * {@code storeRef} and {@code PITCommitHandle}, because those resources are not owned by anyone
     * else at that point.
     */
    public void testUnprimedRelocatedPITSearcherSupplierReleasesResourcesOnClose() throws IOException {
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (
            var indexEngine = newIndexEngine(indexConfig);
            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)
        ) {
            indexEngine.index(randomDoc("1"));
            indexEngine.flush();
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            Engine.IndexCommitRef commit = searchEngine.acquireLastIndexCommit(false);
            final String segmentsFileName = commit.getIndexCommit().getSegmentsFileName();
            final Map<String, BlobFileRanges> metadata;
            try (DirectoryReader reader = DirectoryReader.open(commit.getIndexCommit())) {
                SearchDirectory searchDirectory = SearchDirectory.unwrapDirectory(reader.directory());
                metadata = searchDirectory.getBlobFileRangesForFiles(commit.getIndexCommit().getFileNames());
            }
            IOUtils.close(commit);

            final var store = searchEngine.config().getStore();
            final int refCountBefore = store.refCount();
            final int sharedReaderCountBefore = searchEngine.getSharedPITCommitReaderCount();

            var supplierFuture = new PlainActionFuture<SearcherSupplier>();
            searchEngine.acquireSearcherForCommit(
                segmentsFileName,
                metadata,
                Function.identity(),
                null,
                SplitShardCountSummary.IRRELEVANT,
                supplierFuture
            );
            searchTaskQueue.runAllRunnableTasks();
            SearcherSupplier supplier = supplierFuture.actionGet(TimeValue.timeValueSeconds(5));

            assertThat(store.refCount(), equalTo(refCountBefore + 1));
            assertThat(searchEngine.getSharedPITCommitReaderCount(), equalTo(sharedReaderCountBefore + 1));

            // Simulate closing the context before any search: close the supplier
            // without ever calling acquireSearcher(), leaving the internal delegate null.
            supplier.close();

            // Closing an unprimed supplier must release the storeRef and PITCommitHandle
            // that are still owned by the RelocatedPITReader in trackedReaders.
            assertThat(store.refCount(), equalTo(refCountBefore));
            assertThat(searchEngine.getSharedPITCommitReaderCount(), equalTo(sharedReaderCountBefore));
        }
        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testSegmentGenerationListenerNotLeakedOnConcurrentClose() throws Exception {
        var indexConfig = indexConfig();
        var searchTaskQueue = new DeterministicTaskQueue();

        try (var indexEngine = newIndexEngine(indexConfig)) {
            indexEngine.index(randomDoc("1"));
            indexEngine.flush();

            var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue);
            notifyCommits(indexEngine, searchEngine);
            searchTaskQueue.runAllRunnableTasks();

            // Target a generation far in the future so the listener is always registered (never completes immediately,
            // and it fails on close)
            var futureTermAndGen = new PrimaryTermAndGeneration(Long.MAX_VALUE, Long.MAX_VALUE);

            var barrier = new CyclicBarrier(3);
            var listenerResult = new PlainActionFuture<Long>();

            Thread registerThread = new Thread(() -> {
                safeAwait(barrier);
                searchEngine.addOrExecuteSegmentGenerationListener(futureTermAndGen, listenerResult);
            });

            Thread closeThread = new Thread(() -> {
                safeAwait(barrier);
                try {
                    searchEngine.close();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            registerThread.start();
            closeThread.start();

            // Let both threads race: close and register concurrently
            safeAwait(barrier);

            closeThread.join(TimeValue.timeValueSeconds(5).millis());
            registerThread.join(TimeValue.timeValueSeconds(5).millis());
            assertFalse(closeThread.isAlive());
            assertFalse(registerThread.isAlive());
            // Both threads are done, so no registration is in flight and nothing may be left behind
            assertThat(searchEngine.getSegmentGenerationListenersCount(), equalTo(0));

            // We registered a listener in the future, so it should always fail with an AlreadyClosedException
            var exception = expectThrows(Exception.class, () -> listenerResult.actionGet(TimeValue.timeValueSeconds(2)));
            assertThat(exception, instanceOf(AlreadyClosedException.class));
        }

        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    public void testReshardWarmingDeferredUntilEnabled() throws IOException {
        assertReshardWarmingDeferred(true);
    }

    public void testReshardWarmingDeferredUntilAfterRecoveryFallback() throws IOException {
        assertReshardWarmingDeferred(false);
    }

    private void assertReshardWarmingDeferred(boolean enableExplicitly) throws IOException {
        reshardWarmingCalls.set(0);
        final var indexConfig = indexConfig();
        final var searchTaskQueue = new DeterministicTaskQueue();

        try (var indexEngine = newIndexEngine(indexConfig)) {
            indexEngine.index(randomDoc("1"));
            indexEngine.flush();

            try (var searchEngine = newSearchEngineFromIndexEngine(indexEngine, searchTaskQueue)) {
                assertThat(reshardWarmingCalls.get(), equalTo(0));

                final long initialGeneration = getCurrentGeneration(searchEngine);
                indexEngine.index(randomDoc("2"));
                indexEngine.flush();
                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();
                assertThat(getCurrentGeneration(searchEngine), not(equalTo(initialGeneration)));
                assertThat(reshardWarmingCalls.get(), equalTo(0));

                if (enableExplicitly) {
                    searchEngine.enableReshardReaderWarming();
                    assertThat(reshardWarmingCalls.get(), equalTo(1));
                    // Repeated calls and afterRecovery() are idempotent no-ops.
                    searchEngine.enableReshardReaderWarming();
                    searchEngine.afterRecovery();
                    assertThat(reshardWarmingCalls.get(), equalTo(1));
                } else {
                    // afterRecovery() acts as a fallback if enableReshardReaderWarming() was not called earlier.
                    searchEngine.afterRecovery();
                    assertThat(reshardWarmingCalls.get(), equalTo(1));
                }

                final long afterRecoveryGeneration = getCurrentGeneration(searchEngine);
                indexEngine.index(randomDoc("3"));
                indexEngine.flush();
                notifyCommits(indexEngine, searchEngine);
                searchTaskQueue.runAllRunnableTasks();
                assertThat(getCurrentGeneration(searchEngine), not(equalTo(afterRecoveryGeneration)));
                assertThat(reshardWarmingCalls.get(), equalTo(2));
            }
        }

        assertWarnings(
            "[indices.merge.scheduler.use_thread_pool] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the breaking changes documentation for the next major version."
        );
    }

    private StatelessCompoundCommit buildCompoundCommit(ShardId shardId, long primaryTerm, long ccGen) {
        return StatelessCompoundCommitTestUtils.randomCompoundCommit(shardId, new PrimaryTermAndGeneration(primaryTerm, ccGen));
    }

    private static List<String> listFiles(Engine engine) {
        try {
            return List.of(engine.getEngineConfig().getStore().directory().listAll());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static Set<String> segmentNFiles(SearchEngine searchEngine) {
        return listFiles(searchEngine).stream().filter(f -> f.startsWith(IndexFileNames.SEGMENTS)).collect(Collectors.toSet());
    }

    private static String segmentsNFileName(long generation) {
        return IndexFileNames.fileNameFromGeneration(IndexFileNames.SEGMENTS, "", generation);
    }
}
