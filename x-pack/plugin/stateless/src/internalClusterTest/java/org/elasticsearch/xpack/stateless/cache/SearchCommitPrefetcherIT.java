/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.common.SparseFileTracker;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPoolStats;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryStrategy;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkRequest;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkResponse;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.TransportGetVirtualBatchedCompoundCommitChunkAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcher.BCCPreFetchedOffset;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.FileCacheKey;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.junit.After;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;

import static org.elasticsearch.blobcache.BlobCacheUtils.toPageAlignedSize;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class SearchCommitPrefetcherIT extends AbstractStatelessPluginIntegTestCase {

    /// Whether the nodes started by the test use a [CapturingCacheService]. It is read when a node's cache service is created, so a test
    /// has to set it before starting its nodes.
    private static volatile boolean captureFills = false;

    @After
    public void resetCaptureFills() {
        captureFills = false;
    }

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(TestStatelessPluginNoRecoveryPrewarming.class);
        plugins.add(StatelessMockRepositoryPlugin.class);
        return plugins;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(disableIndexingDiskAndMemoryControllersNodeSettings())
            // Ensure that we have total control about how and when VBCCs are uploaded to the blob store
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_VBCC_MAX_AGE.getKey(), TimeValue.timeValueHours(12))
            // Online prewarming could create traffic in the prewarm pool
            .put(StatelessOnlinePrewarmingService.STATELESS_ONLINE_PREWARMING_ENABLED.getKey(), false)
            // Ensure that there's enough room to cache the data
            .put(SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(32))
            .put(SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
            .put(SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
            .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            // Ensure that we always prefetch data from indexing nodes when required
            .put(SearchCommitPrefetcher.PREFETCH_REQUEST_SIZE_LIMIT_INDEX_NODE_SETTING.getKey(), ByteSizeValue.ofGb(20));
    }

    public void testCommitPrefetchingDisabledDoesNotDownloadTheEntireCommit() {
        var skipPrefetchingBecauseSearchIsIdle = randomBoolean();
        var prefetchingEnabled = skipPrefetchingBecauseSearchIsIdle == false;
        var prefetchNonUploadedCommits = randomBoolean();
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_COMMITS_UPON_NOTIFICATIONS_ENABLED_SETTING.getKey(), prefetchingEnabled)
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), prefetchNonUploadedCommits)
            .put(
                SearchCommitPrefetcherDynamicSettings.PREFETCH_SEARCH_IDLE_TIME_SETTING.getKey(),
                skipPrefetchingBecauseSearchIsIdle ? TimeValue.ZERO : TimeValue.THIRTY_SECONDS
            )
            // Release VBCCs immediately so the notification window cannot accumulate extra indexing-node chunk reads
            // and push bytesReadFromIndexingNode over bccTotalSizeInBytes before the assertion at line 173.
            .put(StatelessCommitService.STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT.getKey(), TimeValue.ZERO)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        var latestCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();
        var vBCCGen = latestCommitGeneration + 1;
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var bccBlobName = BccBlob.blobNameFromGeneration(vBCCGen);

        var bytesReadFromBlobStore = meterBlobStoreReadsForBCC(searchNode, bccBlobName);
        var bytesReadFromIndexingNode = meterIndexingNodeReadsForBCC(indexNode, shardId, vBCCGen);

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        var numberOfCommits = randomIntBetween(5, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }
        var currentVirtualBcc = internalCluster().getInstance(StatelessCommitService.class, indexNode).getCurrentVirtualBcc(shardId);

        var uploadBCC = prefetchNonUploadedCommits == false || randomBoolean();
        if (uploadBCC) {
            flush(indexName);
        }

        var bccTotalSizeInBytes = currentVirtualBcc.getTotalSizeInBytes();

        assertThat(bytesReadFromBlobStore.get(), is(equalTo(0L)));
        assertThat(bytesReadFromIndexingNode.bytesCount(), is(greaterThan(0L)));
        assertThat(bytesReadFromIndexingNode.bytesCount(), is(lessThan(bccTotalSizeInBytes)));

        var bytesReadFromIndexingNodeBeforeSearch = bytesReadFromIndexingNode.bytesCount();
        var bytesReadFromBlobStoreBeforeSearch = bytesReadFromBlobStore.get();

        var searchRequest = prepareSearch(indexName);
        if (randomBoolean()) {
            searchRequest.setQuery(new MatchAllQueryBuilder()).setSize(randomIntBetween(100, 10_000));
        } else {
            searchRequest.setQuery(new TermQueryBuilder("field", "non-existent"));
        }
        assertNoFailures(searchRequest);

        // Maybe there's a better search request that forces fetching more data?
        if (uploadBCC) {
            assertThat(bytesReadFromIndexingNode.bytesCount(), is(equalTo(bytesReadFromIndexingNodeBeforeSearch)));
            assertThat(bytesReadFromBlobStore.get(), is(greaterThanOrEqualTo(bytesReadFromBlobStoreBeforeSearch)));
        } else {
            assertThat(bytesReadFromIndexingNode.bytesCount(), is(greaterThanOrEqualTo(bytesReadFromIndexingNodeBeforeSearch)));
            assertThat(bytesReadFromBlobStore.get(), is(equalTo(bytesReadFromBlobStoreBeforeSearch)));
        }
    }

    public void testSearchNodePrefetchesOnlyLatestGenerationOnFirstCommitNotification() throws Exception {
        // testing that the first commit notification received after the search node started is used as the
        // lower bound of things to prefetch (put another way, we won't download files from commits that were created in previous
        // generations)
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), false)
            // TODO fix this test to work with this randomized
            // TODO this does more reading & caching because it reads all referenced CCs
            .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), false)
            // Foreground prefetch so the prefetcher populates the cache before the engine opens new segments,
            // avoiding a race where segment-opening blob store reads are not counted as prefetched bytes.
            .put(SearchCommitPrefetcher.BACKGROUND_PREFETCH_ENABLED_SETTING.getKey(), false)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        var numberOfCommits = randomIntBetween(5, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }
        flush(indexName);

        var searchNode = startSearchNode(nodeSettings);
        updateIndexSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1), indexName);
        ensureGreen(indexName);

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        var searchRequest = prepareSearch(indexName);
        searchRequest.setQuery(new MatchAllQueryBuilder()).setSize(randomIntBetween(100, 10_000));
        assertNoFailures(searchRequest);

        // no new commits were created since the search node started, so it didn't receive any commit notifications, nothing to prefetch
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(0L));

        // Delay new commit notifications on the search shard to be able to capture the metrics before the search shard refreshes its engine
        final var delayed = new AtomicBoolean(true);
        final var delayedNewBccGeneration = new PlainActionFuture<Long>();
        final Queue<CheckedRunnable<Exception>> delayedNewCommitNotifications = ConcurrentCollections.newQueue();
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                if (delayed.get()) {
                    delayedNewCommitNotifications.add(() -> handler.messageReceived(request, channel, task));
                    var notification = asInstanceOf(NewCommitNotificationRequest.class, request);
                    if (delayedNewBccGeneration.isDone()) {
                        assertThat(delayedNewBccGeneration.get(), equalTo(notification.getBatchedCompoundCommitGeneration()));
                    } else {
                        delayedNewBccGeneration.onResponse(notification.getBatchedCompoundCommitGeneration());
                    }
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, DiscoveryNodeRole.SEARCH_ROLE);
        String prewarmThreadPool = StatelessThreadPools.PREWARM_THREAD_POOL;
        // number of completed tasks in the prewarming threadpool before we start indexing
        long preIngestTasksPrewarmingPool = getNumberOfCompletedTasks(threadPool, prewarmThreadPool);
        // number of completed tasks in the refresh pool before we start indexing
        long preIngestTasksRefreshPool = getNumberOfCompletedTasks(threadPool, ThreadPool.Names.REFRESH);

        // Now index more docs and refresh to create a new virtual commit
        indexDocs(indexName, 10_000);
        var refreshResponse = indicesAdmin().prepareRefresh(indexName).execute();

        // Capture the lastBccGeneration of the latest (non-processed) new commit
        long lastBccGeneration = safeGet(delayedNewBccGeneration);

        // Ensure there is a virtual BCC that matches the expected generation
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var pendingVbcc = internalCluster().getInstance(StatelessCommitService.class, indexNode).getCurrentVirtualBcc(shardId);
        assertThat(pendingVbcc, notNullValue());
        assertThat(pendingVbcc.getPrimaryTermAndGeneration().generation(), equalTo(lastBccGeneration));

        // Record the BCC generations the prefetcher fetches from the blob store. Non-uploaded commit prefetching is
        // disabled, so the prefetcher reads uploaded BCCs from the blob store on the prewarm pool.
        var prefetchedGenerations = captureGenerationsReadFromBlobStore(searchNode, prewarmThreadPool);

        // Wait until all commit notifications have been intercepted before releasing them
        assertBusy(() -> assertThat(delayedNewCommitNotifications.size(), equalTo(pendingVbcc.getPendingCompoundCommits().size())));

        // Now we can release the delayed requests and flush, so that prefetcher kicks in
        delayed.set(false);
        for (var delayedNewCommitNotification : delayedNewCommitNotifications) {
            delayedNewCommitNotification.run();
        }
        safeGet(refreshResponse);

        flush(indexName);

        // wait for the refreshes to complete
        assertNoRunningAndQueueTasks(threadPool, ThreadPool.Names.REFRESH, preIngestTasksRefreshPool);
        assertNoRunningAndQueueTasks(threadPool, prewarmThreadPool, preIngestTasksPrewarmingPool);

        // We must not prefetch anything older than the latest generation captured on the first commit notification.
        // With merges, we can potentially prefetch generation > lastBccGeneration.
        assertThat(prefetchedGenerations, not(empty()));
        assertThat(prefetchedGenerations, hasItem(lastBccGeneration));
        assertThat(prefetchedGenerations, everyItem(greaterThanOrEqualTo(lastBccGeneration)));
    }

    public void testSkipFetchingForSearchIdleIndices() throws Exception {
        var prefetchNonUploadedCommits = randomBoolean();
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), prefetchNonUploadedCommits)
            // zero idle time means we skip prefetching for all indices, all the time
            .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_SEARCH_IDLE_TIME_SETTING.getKey(), TimeValue.ZERO)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        var indexName = randomIdentifier();

        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        var latestCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();
        var vBCCGen = latestCommitGeneration + 1;
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var bccBlobName = BccBlob.blobNameFromGeneration(vBCCGen);

        var bytesReadFromBlobStore = meterBlobStoreReadsForBCC(searchNode, bccBlobName);
        var bytesReadFromIndexingNode = meterIndexingNodeReadsForBCC(indexNode, shardId, vBCCGen);

        IndexShard searchShard = findSearchShard(indexName);
        var searchEngine = getShardEngine(searchShard, SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));
        assertThat(searchEngine.getMaxPrefetchedOffset(), is(BCCPreFetchedOffset.ZERO));

        var numberOfCommits = randomIntBetween(5, 8);
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, DiscoveryNodeRole.SEARCH_ROLE);
        String prewarmThreadPool = StatelessThreadPools.PREWARM_THREAD_POOL;
        // number of completed tasks in the prewarming threadpool before we start indexing
        long preIngestTasksPrewarmingPool = getNumberOfCompletedTasks(threadPool, prewarmThreadPool);
        // number of completed tasks in the refresh pool before we start indexing
        long preIngestTasksRefreshPool = getNumberOfCompletedTasks(threadPool, ThreadPool.Names.REFRESH);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }

        var currentVirtualBcc = internalCluster().getInstance(StatelessCommitService.class, indexNode).getCurrentVirtualBcc(shardId);

        var uploadBCC = prefetchNonUploadedCommits == false || randomBoolean();
        if (uploadBCC) {
            flush(indexName);
        }
        // wait for the refreshes to complete
        assertNoRunningAndQueueTasks(threadPool, ThreadPool.Names.REFRESH, preIngestTasksRefreshPool);

        var bccTotalSizeInBytes = currentVirtualBcc.getTotalSizeInBytes();

        // it's tricky to test that something does NOT happen (you can't wait for things to not happen)
        // so we just submit a marker task to the prewarming thread pool and then check that it was the only task that ran in the pool
        threadPool.executor(prewarmThreadPool)
            .submit(
                () -> logger.info(
                    "--> marker task in the prewarming thread pool, should be the only task that runs in the pool as prefetching should be "
                        + "skipped due to the index search idleness"
                )
            );
        // wait for our marker task to be executed in the prewarming pool (if prefetching ran it would've been scheduled before our marker
        // task so after the marker we can be sure that prefetching completed - hopefully didn't run in our test's case)
        assertNoRunningAndQueueTasks(threadPool, prewarmThreadPool, preIngestTasksPrewarmingPool);
        // the marker task should be the only task that ran in the prewarming pool
        assertThat(getNumberOfCompletedTasks(threadPool, prewarmThreadPool), is(preIngestTasksPrewarmingPool + 1));

        assertThat(bytesReadFromBlobStore.get(), is(equalTo(0L)));
        assertThat(bytesReadFromIndexingNode.bytesCount(), is(greaterThan(0L)));
        assertThat(bytesReadFromIndexingNode.bytesCount(), is(lessThan(bccTotalSizeInBytes)));
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(0L));

        // let's test we updated the internal tracking of the max prefetch offset to the latest commit, at the very end
        Store store = searchShard.store();
        store.incRef();
        try {
            var searchDirectory = SearchDirectory.unwrapDirectory(store.directory());
            StatelessCompoundCommit engineCurrentCommit = searchDirectory.getCurrentCommit();

            BlobLocation maxOffsetInCurrentTerm = engineCurrentCommit.getMaxInternalFilesOffsetInCurrentGeneration();
            assertThat(
                searchEngine.getMaxPrefetchedOffset().bccTermAndGen(),
                is(maxOffsetInCurrentTerm.getBatchedCompoundCommitTermAndGeneration())
            );
            assertThat(
                searchEngine.getMaxPrefetchedOffset().offset(),
                is(maxOffsetInCurrentTerm.offset() + maxOffsetInCurrentTerm.fileLength())
            );
        } finally {
            store.decRef();
        }
    }

    public void testCommitPrefetching() throws Exception {
        var prefetchNonUploadedCommits = randomBoolean();
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), prefetchNonUploadedCommits)
            // TODO fix this test to work with this randomized
            // TODO this does more reading & caching because it reads all referenced CCs
            .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), false)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);
        // break the idle barrier so prefetching is not skipped
        var searchRequest = prepareSearch(indexName);
        assertNoFailures(searchRequest);

        var latestCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();
        var vBCCGen = latestCommitGeneration + 1;
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var bccBlobName = BccBlob.blobNameFromGeneration(vBCCGen);

        var bytesReadFromBlobStore = meterBlobStoreReadsForBCC(searchNode, bccBlobName);
        var bytesReadFromIndexingNode = meterIndexingNodeReadsForBCC(indexNode, shardId, vBCCGen);

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        var numberOfCommits = randomIntBetween(5, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }

        var currentVirtualBcc = internalCluster().getInstance(StatelessCommitService.class, indexNode).getCurrentVirtualBcc(shardId);

        flush(indexName);

        var bccTotalPaddingInBytes = currentVirtualBcc.getTotalPaddingInBytes();
        var bccTotalSizeInBytes = currentVirtualBcc.getTotalSizeInBytes();

        assertBusy(
            () -> assertThat(
                bccTotalSizeInBytes,
                // A BCC can contain multiple Lucene commits, for performance reasons, the latest file on each commit is padded
                // to be page aligned. The get VBCC chunk request doesn't account for that since the padding is done by the cache
                // at population time and the blob is padded later on.
                is(equalTo(bytesReadFromBlobStore.get() + bytesReadFromIndexingNode.bytesCount() + bccTotalPaddingInBytes))
            )
        );

        if (prefetchNonUploadedCommits) {
            // If we prefetch all the commits through the indexing node, the cache would align writes
            // (even thought the latest file in the BCC won't have padding in the final blob uploaded to the blob store).
            assertBusy(
                () -> assertThat(searchEngine.getTotalPrefetchedBytes(), is(lessThanOrEqualTo(toPageAlignedSize(bccTotalSizeInBytes))))
            );
        } else {
            assertBusy(() -> assertThat(searchEngine.getTotalPrefetchedBytes(), is(lessThanOrEqualTo(bccTotalSizeInBytes))));
        }

        if (prefetchNonUploadedCommits) {
            assertThat(bytesReadFromBlobStore.get(), is(equalTo(0L)));
        } else {
            assertThat(bytesReadFromBlobStore.get(), is(greaterThan(0L)));
        }

        var bytesReadFromIndexingNodeBeforeSearch = bytesReadFromIndexingNode.bytesCount();
        var bytesReadFromBlobStoreBeforeSearch = bytesReadFromBlobStore.get();

        searchRequest = prepareSearch(indexName);
        if (randomBoolean()) {
            searchRequest.setQuery(new MatchAllQueryBuilder()).setSize(randomIntBetween(100, 10_000));
        } else {
            searchRequest.setQuery(new TermQueryBuilder("field", "non-existent"));
        }
        assertNoFailures(searchRequest);

        assertThat(bytesReadFromIndexingNode.bytesCount(), is(equalTo(bytesReadFromIndexingNodeBeforeSearch)));
        assertThat(bytesReadFromBlobStore.get(), is(equalTo(bytesReadFromBlobStoreBeforeSearch)));
    }

    public void testUploadedCommitPrefetchNeverHitsIndexingNode() throws Exception {
        final boolean backgroundPrefetch = randomBoolean();
        var nodeSettings = Settings.builder()
            // Only prefetch uploaded commits — the indexing node is never involved
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), false)
            .put(SearchCommitPrefetcher.BACKGROUND_PREFETCH_ENABLED_SETTING.getKey(), backgroundPrefetch)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);
        // Break the idle barrier so prefetching is not skipped
        assertNoFailures(prepareSearch(indexName));

        var latestCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();
        var vBCCGen = latestCommitGeneration + 1;
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var bccBlobName = BccBlob.blobNameFromGeneration(vBCCGen);

        var bytesReadFromBlobStore = meterBlobStoreReadsForBCC(searchNode, bccBlobName);
        var bytesReadFromIndexingNode = meterIndexingNodeReadsForBCC(indexNode, shardId, vBCCGen);

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        // Track the search node's refresh pool to know when N-notification segment openings are done.
        // processCommitNotifications() runs on REFRESH and blocks until VBCC cache fills complete,
        // so draining REFRESH guarantees all N-notification indexing-node reads have finished.
        ThreadPool searchThreadPool = internalCluster().getInstance(ThreadPool.class, DiscoveryNodeRole.SEARCH_ROLE);
        long preIndexingRefreshTasks = getNumberOfCompletedTasks(searchThreadPool, ThreadPool.Names.REFRESH);

        var numberOfCommits = randomIntBetween(5, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }

        // Wait for all N-notification segment openings (and their VBCC reads) to complete
        assertNoRunningAndQueueTasks(searchThreadPool, ThreadPool.Names.REFRESH, preIndexingRefreshTasks);

        // Snapshot indexing-node reads before the flush so we can assert M's prefetch adds nothing
        var indexingNodeReadsBeforeFlush = bytesReadFromIndexingNode.bytesCount();

        flush(indexName);

        // Wait until the M notification's prefetch has completed
        assertBusy(() -> assertThat(searchEngine.getTotalPrefetchedBytes(), is(greaterThan(0L))));

        // M notification's prefetch read from the blob store
        assertThat(bytesReadFromBlobStore.get(), is(greaterThan(0L)));
        // M notification's prefetch never contacted the indexing node
        assertThat(bytesReadFromIndexingNode.bytesCount(), is(equalTo(indexingNodeReadsBeforeFlush)));
    }

    public void testOnNonUploadedCommitNotificationsTryToPrefetchUploadedData() throws Exception {
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), false)
            // TODO fix this test to work with this randomized
            // TODO this does more reading & caching because it reads all referenced CCs
            .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), false)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);
        // break the idle barrier so prefetching is not skipped
        var searchRequest = prepareSearch(indexName);
        assertNoFailures(searchRequest);

        var shardId = new ShardId(resolveIndex(indexName), 0);

        var latestCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();
        var vBCCGen = latestCommitGeneration + 1;
        var bccBlobName = BccBlob.blobNameFromGeneration(vBCCGen);

        var bytesReadFromBlobStore = meterBlobStoreReadsForBCC(searchNode, bccBlobName);
        var bytesReadFromIndexingNode = meterIndexingNodeReadsForBCC(indexNode, shardId, vBCCGen);

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        var numberOfCommits = randomIntBetween(5, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }
        var currentVirtualBcc = internalCluster().getInstance(StatelessCommitService.class, indexNode).getCurrentVirtualBcc(shardId);

        var uploadCommitNotificationReceived = new CountDownLatch(1);
        AtomicReference<CheckedRunnable<Exception>> pendingNewCommitNotificationHandlerRef = new AtomicReference<>();
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var newCommitNotification = (NewCommitNotificationRequest) request;
                if (newCommitNotification.isUploaded() && newCommitNotification.getBatchedCompoundCommitGeneration() == vBCCGen) {
                    uploadCommitNotificationReceived.countDown();
                    pendingNewCommitNotificationHandlerRef.set(() -> handler.messageReceived(request, channel, task));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        flush(indexName);

        var bccTotalPaddingInBytes = currentVirtualBcc.getTotalPaddingInBytes();
        var bccTotalSizeInBytes = currentVirtualBcc.getTotalSizeInBytes();

        safeAwait(uploadCommitNotificationReceived);

        indexDocs(indexName, 100);
        refresh(indexName);

        assertBusy(
            () -> assertThat(
                bccTotalSizeInBytes,
                // A BCC can contain multiple Lucene commits, for performance reasons, the latest file on each commit is padded
                // to be page aligned. The get VBCC chunk request doesn't account for that since the padding is done by the cache
                // at population time and the blob is padded later on.
                is(equalTo(bytesReadFromBlobStore.get() + bytesReadFromIndexingNode.bytesCount() + bccTotalPaddingInBytes))
            )
        );
        assertBusy(() -> assertThat(searchEngine.getTotalPrefetchedBytes(), is(lessThanOrEqualTo(bccTotalSizeInBytes))));

        var bytesReadFromBlobStoreAfterRefresh = bytesReadFromBlobStore.get();
        assertThat(bytesReadFromBlobStoreAfterRefresh, is(greaterThan(0L)));

        CheckedRunnable<Exception> pendingNewCommitNotificationHandler = pendingNewCommitNotificationHandlerRef.get();
        assertThat(pendingNewCommitNotificationHandler, is(notNullValue()));
        pendingNewCommitNotificationHandler.run();

        var bytesReadFromIndexingNodeBeforeSearch = bytesReadFromIndexingNode.bytesCount();
        var bytesReadFromBlobStoreBeforeSearch = bytesReadFromBlobStore.get();

        searchRequest = prepareSearch(indexName);
        if (randomBoolean()) {
            searchRequest.setQuery(new MatchAllQueryBuilder()).setSize(randomIntBetween(100, 10_000));
        } else {
            searchRequest.setQuery(new TermQueryBuilder("field", "non-existent"));
        }
        assertNoFailures(searchRequest);

        assertThat(bytesReadFromIndexingNode.bytesCount(), is(equalTo(bytesReadFromIndexingNodeBeforeSearch)));
        assertThat(bytesReadFromBlobStore.get(), is(equalTo(bytesReadFromBlobStoreBeforeSearch)));
    }

    public void testCommitPrefetchingInForeground() throws Exception {
        final boolean prefetchNonUploadedCommits = randomBoolean();
        // immediateVbccRelease=true requires prefetchNonUploadedCommits=true: without N's prefetch,
        // no blob store reads happen from N's step (breaking the bytesReadFromBlobStore > 0 assertion),
        // and the VBCC would be gone for Search 1 (no prefetch to warm the cache), causing that
        // search to read from the blob store and breaking the "no blob store reads" assertion.
        final boolean immediateVbccRelease = prefetchNonUploadedCommits && randomBoolean();
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), prefetchNonUploadedCommits)
            .put(SearchCommitPrefetcher.BACKGROUND_PREFETCH_ENABLED_SETTING.getKey(), false)
            .put(
                StatelessCommitService.STATELESS_UPLOAD_RELEASE_FILES_AFTER_NOTIFICATION_TIMEOUT.getKey(),
                immediateVbccRelease ? TimeValue.ZERO : TimeValue.timeValueMinutes(5)
            )
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);
        // break the idle barrier so prefetching is not skipped
        var searchRequest = prepareSearch(indexName);
        assertNoFailures(searchRequest);

        var initialCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();
        var vBCCGen = initialCommitGeneration + 1;
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var bccBlobName = BccBlob.blobNameFromGeneration(vBCCGen);

        var bytesReadFromBlobStore = meterBlobStoreReadsForBCC(searchNode, bccBlobName);
        var bytesReadFromIndexingNode = meterIndexingNodeReadsForBCC(indexNode, shardId, vBCCGen);

        var vBCCReadBlockedLatch = new CountDownLatch(1);
        // count=1 only when prefetchNonUploadedCommits=true; otherwise safeAwait returns immediately
        var vBCCReadReceived = new CountDownLatch(prefetchNonUploadedCommits ? 1 : 0);
        if (prefetchNonUploadedCommits) {
            MockTransportService.getInstance(indexNode)
                .addRequestHandlingBehavior(
                    TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                    (handler, request, channel, task) -> {
                        var getVBCCChunkRequest = (GetVirtualBatchedCompoundCommitChunkRequest) request;
                        if (getVBCCChunkRequest.getShardId().equals(shardId)
                            && getVBCCChunkRequest.getVirtualBatchedCompoundCommitGeneration() == vBCCGen) {
                            vBCCReadReceived.countDown();
                            safeAwait(vBCCReadBlockedLatch);
                        }

                        handler.messageReceived(request, channel, task);
                    }
                );
        }

        // Hold back the uploaded notification so its foreground prefetch (which reads from the blob
        // store and completes quickly) cannot send its ACK and trigger VBCC cleanup before the prior
        // non-uploaded notification's prefetch has finished reading VBCC chunks.
        // The channel is wrapped to signal mNotificationCompleted when M's full processing chain
        // (prefetch + segment gen listener) has finished and the ACK is about to leave the search node.
        var uploadNotificationReceived = new CountDownLatch(1);
        var mNotificationCompleted = new CountDownLatch(1);
        AtomicReference<CheckedRunnable<Exception>> pendingUploadNotificationRef = new AtomicReference<>();
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                var req = (NewCommitNotificationRequest) request;
                if (req.isUploaded() && req.getBatchedCompoundCommitGeneration() == vBCCGen) {
                    var completingChannel = new TransportChannel() {
                        @Override
                        public String getProfileName() {
                            return channel.getProfileName();
                        }

                        @Override
                        public void sendResponse(TransportResponse response) {
                            channel.sendResponse(response);
                            mNotificationCompleted.countDown();
                        }

                        @Override
                        public void sendResponse(Exception exception) {
                            channel.sendResponse(exception);
                            mNotificationCompleted.countDown();
                        }
                    };
                    pendingUploadNotificationRef.set(() -> handler.messageReceived(request, completingChannel, task));
                    uploadNotificationReceived.countDown();
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        indexDocs(indexName, 10_000);
        var refreshFuture = client().admin().indices().prepareRefresh(indexName).execute();

        safeAwait(vBCCReadReceived);

        if (prefetchNonUploadedCommits == false) {
            // No VBCC reads to synchronize on; wait for the refresh to fully commit so getCurrentVirtualBcc
            // returns the correct generation.
            refreshFuture.get();
        }

        var currentVirtualBcc = internalCluster().getInstance(StatelessCommitService.class, indexNode).getCurrentVirtualBcc(shardId);
        var bccTotalSizeInBytes = currentVirtualBcc.getTotalSizeInBytes();

        if (prefetchNonUploadedCommits) {
            // Since the prefetch is blocked and running in the foreground the commit hasn't moved forward yet.
            IndexShard indexingNodeShard = findIndexShard(indexName);
            assertBusy(() -> assertThat(indexingNodeShard.commitStats().getGeneration(), is(greaterThan(initialCommitGeneration))));
            assertThat(findSearchShard(indexName).commitStats().getGeneration(), is(equalTo(initialCommitGeneration)));
            assertThat(refreshFuture.isDone(), is(equalTo(false)));
            assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));
        }

        // Upload the BCC while N's prefetch is still blocked on the VBCC read (prefetchNonUploadedCommits=true)
        // or while no N prefetch is in progress (false). With immediateVbccRelease=false the VBCC moves to
        // recentlyUploadedVbccs and stays alive until the uploaded notification is acknowledged. The uploaded
        // notification is held back by the interceptor above, so its ACK (and the resulting VBCC cleanup)
        // cannot fire before the blocked VBCC reads have completed.
        flush(indexName);
        // Wait until the uploaded notification has arrived so we know the flush is complete and
        // the VBCC has been moved (or released) on the indexing node before unblocking reads.
        safeAwait(uploadNotificationReceived);

        if (prefetchNonUploadedCommits) {
            vBCCReadBlockedLatch.countDown();
            refreshFuture.get();
        }

        if (immediateVbccRelease) {
            // VBCC was released synchronously when the flush completed; the blocked VBCC reads
            // encountered a gone VBCC and fell back to the object store via SwitchingCacheBlobReader
            assertThat(bytesReadFromBlobStore.get(), is(greaterThan(0L)));
        } else {
            // No object store reads at this point: either the VBCC stayed alive in
            // recentlyUploadedVbccs so blocked reads went to the indexing node, or N's prefetch
            // was skipped but the search shard still read VBCC chunks to open the IndexReader.
            assertThat(bytesReadFromBlobStore.get(), is(equalTo(0L)));
            assertThat(bytesReadFromIndexingNode.bytesCount(), is(greaterThan(0L)));
        }

        assertThat(searchEngine.getTotalPrefetchedBytes(), lessThanOrEqualTo(toPageAlignedSize(bccTotalSizeInBytes)));
        if (prefetchNonUploadedCommits && immediateVbccRelease == false) {
            // N's prefetch read from VBCC (indexing node); those bytes are counted.
            assertThat(searchEngine.getTotalPrefetchedBytes(), greaterThan(0L));
        }
        assertThat(findSearchShard(indexName).commitStats().getGeneration(), is(greaterThan(initialCommitGeneration)));

        // A search before the uploaded notification is released should see the refreshed data and
        // require no object store reads. When prefetchNonUploadedCommits=true, N's prefetch has already
        // loaded all BCC data into the shared blob cache (from VBCC or object store). When false, the
        // VBCC is still alive while M is held back (timeout=5min), so the search reads via VBCC from
        // the indexing node rather than the object store.
        long blobBytesBeforeSearch1 = bytesReadFromBlobStore.get();
        assertNoFailuresAndResponse(
            prepareSearch(indexName).setTrackTotalHits(true).setSize(0),
            response -> assertThat(response.getHits().getTotalHits().value(), is(greaterThan(0L)))
        );
        assertThat(bytesReadFromBlobStore.get(), is(equalTo(blobBytesBeforeSearch1)));

        // Release the held-back uploaded notification
        pendingUploadNotificationRef.get().run();

        // Wait for M's full processing chain to complete: prefetch (reads any missing BCC data into
        // cache) → segment gen listener → ACK sent. The wrapped channel fires mNotificationCompleted
        // at the point the ACK leaves the search node, guaranteeing all blob store reads from M's
        // prefetch are done before we check the cache state.
        safeAwait(mNotificationCompleted);

        // With M's prefetch complete the commit is fully cached; searches need no object store reads.
        long blobBytesBeforeSearch2 = bytesReadFromBlobStore.get();
        assertNoFailuresAndResponse(
            prepareSearch(indexName).setTrackTotalHits(true).setSize(0),
            response -> assertThat(response.getHits().getTotalHits().value(), is(greaterThan(0L)))
        );
        assertThat(bytesReadFromBlobStore.get(), is(equalTo(blobBytesBeforeSearch2)));
    }

    public void testForceCommitPrefetch() throws Exception {
        var forcePrefetch = randomBoolean();
        var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), true)
            .put(SearchCommitPrefetcher.FORCE_PREFETCH_SETTING.getKey(), forcePrefetch)
            // There's a single region in the cache to force evictions (if force = true) in each flush
            .put(SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
            .put(SHARED_CACHE_REGION_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
            .put(SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(1))
            .build();
        captureFills = true;
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNode = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);
        // break the idle barrier so prefetching is not skipped
        var searchRequest = prepareSearch(indexName);
        assertNoFailures(searchRequest);

        var initialCommitGeneration = client().admin().indices().prepareStats(indexName).get().getAt(0).getCommitStats().getGeneration();

        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(equalTo(0L)));

        // Upon recovery, the search shard would use the first region. Clear the cache to start from scratch.
        internalCluster().getInstances(StatelessPlugin.SharedBlobCacheServiceSupplier.class)
            .forEach(sharedBlobCacheServiceSupplier -> sharedBlobCacheServiceSupplier.get().forceEvict(entry -> true));
        var blockGetVBCCChunkFirstCommit = new CountDownLatch(1);
        var firstCommitGetVBCCChunkReceived = new CountDownLatch(forcePrefetch ? 0 : 1);
        if (forcePrefetch == false) {
            MockTransportService.getInstance(indexNode)
                .addRequestHandlingBehavior(
                    TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                    (handler, request, channel, task) -> {
                        GetVirtualBatchedCompoundCommitChunkRequest req = (GetVirtualBatchedCompoundCommitChunkRequest) request;
                        // When forcePrefetch = false, we need to block the refresh until all the new commit notifications are received,
                        // otherwise we risk to evict entries and thus we'll be pre-populating more than we want in this test.
                        if (req.getVirtualBatchedCompoundCommitGeneration() == initialCommitGeneration + 1) {
                            firstCommitGetVBCCChunkReceived.countDown();
                            safeAwait(blockGetVBCCChunkFirstCommit);
                        }
                        handler.messageReceived(request, channel, task);
                    }
                );
        }
        var numberOfCommits = randomIntBetween(2, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            indexDocs(indexName, 10);
            flush(indexName);
            safeAwait(firstCommitGetVBCCChunkReceived);
        }

        long primaryTerm = findIndexShard(indexName).getOperationPrimaryTerm();
        var bccBlobs = IndexDirectory.unwrapDirectory(findIndexShard(indexName).store().directory())
            .getBlobStoreCacheDirectory()
            .getBlobContainer(primaryTerm)
            .listBlobsByPrefix(OperationPurpose.INDICES, BccBlob.PREFIX);

        var bccBlobsTotalSizeInBytes = bccBlobs.entrySet()
            .stream()
            // We have to exclude the first BCC (empty) because that one is not a candidate for prefetching,
            // it's the base commit for recovery.
            .filter(entry -> entry.getKey().equals(BccBlob.blobNameFromGeneration(initialCommitGeneration)) == false)
            // We prefetch data from the indexing node and we prefetch page aligned chunks, that's why we need to get the page aligned size.
            .mapToLong(entry -> toPageAlignedSize(entry.getValue().length()))
            .sum();

        // Ensure that we uploaded all the commits to the blob store (including the initial commit)
        assertThat(bccBlobs.size(), is(equalTo(numberOfCommits + 1)));

        var allNewCommitNotificationsProcessedFuture = new PlainActionFuture<Long>();
        searchEngine.addPrimaryTermAndGenerationListener(
            primaryTerm,
            initialCommitGeneration + numberOfCommits,
            allNewCommitNotificationsProcessedFuture
        );

        blockGetVBCCChunkFirstCommit.countDown();
        // Ensure that we've processed all the new commit notifications before we assert
        // the amount of data prefetched.
        allNewCommitNotificationsProcessedFuture.get(10, TimeUnit.SECONDS);

        var cacheService = (CapturingCacheService) internalCluster().getInstance(
            StatelessPlugin.SharedBlobCacheServiceSupplier.class,
            searchNode
        ).get();
        // Each commit sends two commit notifications, the second one after the upload. If the second one is delayed, and another commit
        // notification evicts the region, then the second one can fetch the region again, overcounting the bytes fetched.
        LongSupplier excessBytes = () -> cacheService.bytesWritten.values()
            .stream()
            .flatMap(bytesPerFill -> bytesPerFill.stream().skip(1))
            .mapToLong(Long::longValue)
            .sum();
        assertBusy(() -> {
            long excess = excessBytes.getAsLong();
            long totalPrefetched = searchEngine.getTotalPrefetchedBytes();
            long bytesFetched = totalPrefetched - excess;
            var msg = Strings.format("total prefetched=[%d], excess=[%d]", totalPrefetched, excess);
            if (forcePrefetch) {
                assertThat(msg, bytesFetched, is(equalTo(bccBlobsTotalSizeInBytes)));
            } else {
                assertThat(msg, bytesFetched, is(lessThan(bccBlobsTotalSizeInBytes)));
            }
        });
    }

    public void testUpdateDynamicSettings() throws Exception {
        var nodeSettings = Settings.builder().put(SearchCommitPrefetcher.PREFETCH_NON_UPLOADED_COMMITS_SETTING.getKey(), false).build();
        startMasterAndIndexNode(nodeSettings);
        // disable prefetching before the search node starts, and we'll check the functionality is indeed disabled when the search node
        // starts
        TimeValue newSearchIdleTime = TimeValue.timeValueDays(7);
        updateClusterSettings(
            Settings.builder()
                .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_COMMITS_UPON_NOTIFICATIONS_ENABLED_SETTING.getKey(), false)
                .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_SEARCH_IDLE_TIME_SETTING.getKey(), newSearchIdleTime)
        );
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        var numberOfCommits = randomIntBetween(5, 8);
        for (int j = 0; j < numberOfCommits; j++) {
            // Index enough documents so the initial read happening during refresh doesn't include the complete Lucene files
            indexDocs(indexName, 10_000);
            refresh(indexName);
        }
        flush(indexName);

        startSearchNode(nodeSettings);
        logger.info("-> started search node");
        updateIndexSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1), indexName);
        ensureGreen(indexName);

        SearchEngine searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getPrefetcherDynamicSettings().prefetchingEnabled(), is(false));
        assertThat(searchEngine.getPrefetcherDynamicSettings().searchIdleTimeInMillis(), is(newSearchIdleTime.getMillis()));

        var searchRequest = prepareSearch(indexName);
        searchRequest.setQuery(new MatchAllQueryBuilder()).setSize(randomIntBetween(100, 10_000));
        assertNoFailures(searchRequest);

        // no new commits were created since the search node started, so it didn't receive any commit notifications, nothing to prefetch
        assertThat(searchEngine.getTotalPrefetchedBytes(), is(0L));

        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, DiscoveryNodeRole.SEARCH_ROLE);
        // number of completed tasks in the refresh pool before we start indexing
        long preIngestTasksRefreshPool = getNumberOfCompletedTasks(threadPool, ThreadPool.Names.REFRESH);
        // create a new commit and upload it
        indexDocs(indexName, 10_000);
        refresh(indexName);
        flush(indexName);

        // wait for the refreshes to complete
        assertNoRunningAndQueueTasks(threadPool, ThreadPool.Names.REFRESH, preIngestTasksRefreshPool);

        // we should have prefetched the latest commit generation only
        assertBusy(() -> assertThat(searchEngine.getTotalPrefetchedBytes(), is(0L)));
    }

    private UniqueRangesTracker meterIndexingNodeReadsForBCC(String indexNode, ShardId shardId, long vBCCGenToMeter) {
        final var bytesReadFromIndexingNode = new UniqueRangesTracker();
        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(
                TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                (handler, request, channel, task) -> {
                    var getVBCCChunkRequest = (GetVirtualBatchedCompoundCommitChunkRequest) request;
                    handler.messageReceived(request, new TransportChannel() {
                        @Override
                        public String getProfileName() {
                            return channel.getProfileName();
                        }

                        @Override
                        public void sendResponse(TransportResponse response) {
                            var getVBCCChunkResponse = (GetVirtualBatchedCompoundCommitChunkResponse) response;
                            if (getVBCCChunkRequest.getShardId().equals(shardId)
                                && getVBCCChunkRequest.getVirtualBatchedCompoundCommitGeneration() == vBCCGenToMeter) {
                                bytesReadFromIndexingNode.addRange(
                                    getVBCCChunkRequest.getOffset(),
                                    getVBCCChunkResponse.getData().length()
                                );
                            }
                            channel.sendResponse(response);
                        }

                        @Override
                        public void sendResponse(Exception exception) {
                            channel.sendResponse(exception);
                        }
                    }, task);
                }
            );
        return bytesReadFromIndexingNode;
    }

    private AtomicLong meterBlobStoreReadsForBCC(String searchNode, String bccBlobName) {
        var bytesReadFromBlobStore = new AtomicLong();
        setNodeRepositoryStrategy(searchNode, new StatelessMockRepositoryStrategy() {
            @Override
            public InputStream blobContainerReadBlob(
                CheckedSupplier<InputStream, IOException> originalSupplier,
                OperationPurpose purpose,
                String blobName,
                long position,
                long length
            ) throws IOException {
                if (blobName.equals(bccBlobName)) {
                    return new FilterInputStream(originalSupplier.get()) {
                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            var bytesRead = super.read(b, off, len);
                            if (bytesRead > 0) {
                                bytesReadFromBlobStore.addAndGet(bytesRead);
                            }
                            return bytesRead;
                        }
                    };

                }
                return super.blobContainerReadBlob(originalSupplier, purpose, blobName, position, length);
            }
        });
        return bytesReadFromBlobStore;
    }

    /// Records the BCC generations whose blobs are read from the blob store by the passed thread pool.
    private Set<Long> captureGenerationsReadFromBlobStore(String searchNode, String trackedThreadPool) {
        Set<Long> prefetchedGenerations = ConcurrentCollections.newConcurrentSet();
        setNodeRepositoryStrategy(searchNode, new StatelessMockRepositoryStrategy() {
            @Override
            public InputStream blobContainerReadBlob(
                CheckedSupplier<InputStream, IOException> originalSupplier,
                OperationPurpose purpose,
                String blobName,
                long position,
                long length
            ) throws IOException {
                if (Thread.currentThread().getName().contains("[" + trackedThreadPool + "]") == false) {
                    return super.blobContainerReadBlob(originalSupplier, purpose, blobName, position, length);
                }
                return new FilterInputStream(originalSupplier.get()) {
                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        var bytesRead = super.read(b, off, len);
                        if (bytesRead > 0 && BccBlob.startsWithBlobPrefix(blobName)) {
                            prefetchedGenerations.add(BccBlob.parseGenerationFromBlobName(blobName));
                        }
                        return bytesRead;
                    }
                };
            }
        });
        return prefetchedGenerations;
    }

    /// Tracks unique bytes received from the indexing-node chunk endpoint by recording each `[offset, offset + respLen)`
    /// range and merging overlaps.
    private static final class UniqueRangesTracker {
        private final NavigableMap<Long, Long> rangesByStart = new TreeMap<>();

        /// Records a `[offset, offset + length)` range and returns the running total of unique bytes after the merge.
        private synchronized void addRange(long offset, long length) {
            if (length > 0) {
                long start = offset;
                long end = offset + length;
                // coalesce with the predecessor entry if it overlaps or touches
                final var floor = rangesByStart.floorEntry(start);
                if (floor != null && floor.getValue() >= start) {
                    start = floor.getKey();
                    end = Math.max(end, floor.getValue());
                    rangesByStart.remove(floor.getKey());
                }
                // coalesce with any subsequent entries that the merged range now overlaps or touches
                final var iter = rangesByStart.tailMap(start, false).entrySet().iterator();
                while (iter.hasNext()) {
                    final var entry = iter.next();
                    if (entry.getKey() > end) {
                        break;
                    }
                    end = Math.max(end, entry.getValue());
                    iter.remove();
                }
                rangesByStart.put(start, end);
            }
        }

        private synchronized long bytesCount() {
            long total = 0;
            for (final var entry : rangesByStart.entrySet()) {
                total += entry.getValue() - entry.getKey();
            }
            return total;
        }
    }

    static final class CapturingCacheService extends StatelessSharedBlobCacheService {
        // For each blob, the bytes written by each fill
        final Map<String, List<Long>> bytesWritten = new ConcurrentHashMap<>();

        CapturingCacheService(
            NodeEnvironment nodeEnvironment,
            Settings settings,
            ThreadPool threadPool,
            BlobCacheMetrics blobCacheMetrics,
            ClusterService clusterService,
            IndicesService indicesService,
            PluggableDirectoryMetricsHolder<BlobStoreCacheDirectoryMetrics> metricHolder
        ) {
            super(nodeEnvironment, settings, threadPool, blobCacheMetrics, clusterService, indicesService, metricHolder);
        }

        @Override
        public void fetchRange(
            FileCacheKey cacheKey,
            int region,
            ByteRange range,
            long blobLength,
            RangeMissingHandler writer,
            Executor fetchExecutor,
            boolean force,
            long timestampMillis,
            boolean awaitPendingFill,
            ActionListener<Boolean> listener
        ) {
            final var bytesWrittenByThisFill = new AtomicLong();
            super.fetchRange(cacheKey, region, range, blobLength, new RangeMissingHandler() {
                @Override
                public SourceInputStreamFactory sharedInputStreamFactory(List<SparseFileTracker.Gap> gaps) {
                    return writer.sharedInputStreamFactory(gaps);
                }

                @Override
                public void fillCacheRange(
                    SharedBytes.IO channel,
                    int channelPos,
                    SourceInputStreamFactory streamFactory,
                    int relativePos,
                    int length,
                    IntConsumer progressUpdater,
                    ActionListener<Void> completionListener
                ) throws IOException {
                    writer.fillCacheRange(channel, channelPos, streamFactory, relativePos, length, written -> {
                        bytesWrittenByThisFill.addAndGet(written);
                        progressUpdater.accept(written);
                    }, completionListener);
                }
            }, fetchExecutor, force, timestampMillis, awaitPendingFill, ActionListener.runBefore(listener, () -> {
                if (bytesWrittenByThisFill.get() > 0) {
                    bytesWritten.computeIfAbsent(cacheKey.fileName(), k -> new CopyOnWriteArrayList<>()).add(bytesWrittenByThisFill.get());
                }
            }));
        }
    }

    public static final class TestStatelessPluginNoRecoveryPrewarming extends TestUtils.StatelessPluginWithTrialLicense {

        public TestStatelessPluginNoRecoveryPrewarming(Settings settings) {
            super(settings);
        }

        @Override
        protected StatelessSharedBlobCacheService createSharedBlobCacheService(
            NodeEnvironment nodeEnvironment,
            Settings settings,
            ThreadPool threadPool,
            BlobCacheMetrics blobCacheMetrics,
            ClusterService clusterService,
            IndicesService indicesService,
            PluggableDirectoryMetricsHolder<BlobStoreCacheDirectoryMetrics> metricHolder
        ) {
            if (captureFills == true) {
                return new CapturingCacheService(
                    nodeEnvironment,
                    settings,
                    threadPool,
                    blobCacheMetrics,
                    clusterService,
                    indicesService,
                    metricHolder
                );
            }
            return super.createSharedBlobCacheService(
                nodeEnvironment,
                settings,
                threadPool,
                blobCacheMetrics,
                clusterService,
                indicesService,
                metricHolder
            );
        }

        @Override
        protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            TelemetryProvider telemetryProvider,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            // no-op the warming on shard recovery so we do not introduce noise in the testing
            return new SharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                telemetryProvider,
                clusterSettings,
                searchRecoveryTimeoutCalculationService
            ) {
                @Override
                protected void warmCacheForShardOpen(
                    Type type,
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    boolean preWarmForIdLookup,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }

                @Override
                protected void warmSearchCacheOffline(
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    WarmingRatioProvider warmingRatioProvider,
                    @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    listener.onResponse(null);
                }
            };
        }
    }

    private static long getNumberOfCompletedTasks(ThreadPool threadPool, String shardReadThreadPool) {
        final ThreadPoolStats.Stats stats = threadPool.stats()
            .stats()
            .stream()
            .filter(s -> s.name().equals(shardReadThreadPool))
            .findFirst()
            .orElseThrow();
        return stats.completed();
    }

    private static void assertNoRunningAndQueueTasks(ThreadPool threadPool, String executorName, long previouslyObservedCompletedTasks)
        throws Exception {
        assertBusy(() -> {
            final ThreadPoolStats.Stats stats = threadPool.stats()
                .stats()
                .stream()
                .filter(s -> s.name().equals(executorName))
                .findFirst()
                .orElse(null);
            assertThat(stats, is(notNullValue()));
            assertThat(stats.completed(), greaterThan(previouslyObservedCompletedTasks));
            assertThat(stats.active() + stats.queue(), is(0));
        });
    }
}
