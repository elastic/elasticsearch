/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.lucene.index.CorruptIndexException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryStrategy;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.TransportGetVirtualBatchedCompoundCommitChunkAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItemInArray;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Search shards read commit files lazily, from the indexing node while a commit is not uploaded yet and from the object store after.
 * When such a read fails (e.g. the index is deleted concurrently, the indexing node goes away, or a blob is missing), the search engine
 * fails with the read failure itself, not with a {@link CorruptIndexException}.
 * <p>
 * The failing read in these tests is chosen so that, after the failure, Lucene checks the footer of the same file and the failed read
 * covers that footer:
 * <ul>
 *     <li>a segment's {@code .si} file qualifies: it is small enough to be read at once, and {@code Lucene99SegmentInfoFormat#read} always
 *     checks the footer after a failure;</li>
 *     <li>{@code segments_N} does not: {@code SegmentInfos#readCommit} skips the footer check when the failure happens while reading its
 *     header, so it must read fine.</li>
 * </ul>
 * Hence two commits: commit A writes a segment that the search shard never reads (its notification is held back), and commit B adds a
 * {@code segments_N} that references it. Only commit A's bytes are made to fail (by chunk offset or by blob), so refreshing on commit B
 * reads {@code segments_N} fine and then fails reading commit A's {@code .si}.
 */
public class SearchEngineReadFailureIT extends AbstractStatelessPluginIntegTestCase {

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(StatelessMockRepositoryPlugin.class);
        return List.copyOf(plugins);
    }

    @Override
    protected Settings.Builder nodeSettings() {
        // keep every commit in a single non-uploaded VBCC so that the search node has to read it from the indexing node, unless flushed
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_VBCC_MAX_AGE.getKey(), TimeValue.timeValueDays(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_MONITOR_INTERVAL.getKey(), TimeValue.timeValueDays(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1000)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
    }

    /// The search shard reads a commit that was never uploaded, and the indexing node answers the VBCC chunk requests with either an
    /// `IndexNotFoundException` (the index was deleted) or a [NodeClosedException] (the indexing node is going away). The search node takes
    /// both as "uploaded" and the object store then returns a 404. The search engine fails with that read failure.
    public void testReadFailureIsNotReportedAsCorruption() throws Exception {
        final var cluster = startCluster();
        final var indexName = createIndexWithSearchShard();
        final var notifications = holdCommitNotifications(cluster.searchNode);
        final var indexNodeTransportService = MockTransportService.getInstance(cluster.indexNode);
        try {
            final long endOfCommitA = createCommitA(cluster, indexName, notifications);

            final Supplier<Exception> chunkFailure = randomFrom(
                () -> new IndexNotFoundException(resolveIndex(indexName)),
                () -> new NodeClosedException(indexNodeTransportService.getLocalNode())
            );
            logger.info("--> indexing node answers commit A's chunk requests with [{}]", chunkFailure.get().getClass().getSimpleName());
            final var failChunkRequests = new AtomicBoolean(true);
            indexNodeTransportService.addRequestHandlingBehavior(
                TransportGetVirtualBatchedCompoundCommitChunkAction.NAME + "[p]",
                (handler, request, channel, task) -> {
                    if (failChunkRequests.get()
                        && asInstanceOf(GetVirtualBatchedCompoundCommitChunkRequest.class, request).getOffset() < endOfCommitA) {
                        channel.sendResponse(chunkFailure.get());
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                }
            );

            final var engineFailure = new SearchEngineFailureExpectation();
            MockLog.awaitLogger(() -> createCommitB(indexName, notifications), Engine.class, engineFailure);
            failChunkRequests.set(false);
            assertReadFailureReported(engineFailure.failure());
        } finally {
            indexNodeTransportService.clearAllRules();
            notifications.replayHeld();
        }
    }

    /// An uploaded commit blob of a live index is missing from the object store, e.g. due to a bug deleting blobs still in use. The search
    /// engine fails with the read failure ([NoSuchFileException]) and the store is marked as corrupted (Lucene attaches a
    /// [CorruptIndexException] as suppressed exception).
    ///
    /// The search shard keeps failing: each new copy recovers from the same commit and hits the same missing blob, until the allocation
    /// max retries are exhausted and the search shard stays unassigned, while the indexing shard is unaffected. Once the blob is back,
    /// retrying the failed allocations brings the search shard back.
    public void testUploadedCommitBlobMissingForLiveIndex() throws Exception {
        final var cluster = startCluster();
        final var indexName = createIndexWithSearchShard();
        final int maxRetries = between(1, 3);
        updateIndexSettings(Settings.builder().put(MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getKey(), maxRetries), indexName);
        final var shardId = findIndexShard(indexName).shardId();
        final var commitService = internalCluster().getInstance(StatelessCommitService.class, cluster.indexNode);
        final var notifications = holdCommitNotifications(cluster.searchNode);
        try {
            logger.info("--> creating and uploading commit A");
            final var indexShard = findIndexShard(indexName);
            final long generationBeforeFlush = indexShard.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration();
            indexDocs(indexName, 10);
            indicesAdmin().prepareFlush(indexName).execute();
            assertBusy(
                () -> assertThat(
                    indexShard.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration(),
                    greaterThan(generationBeforeFlush)
                )
            );
            final long commitAGeneration = indexShard.getEngineOrNull().getLastCommittedSegmentInfos().getGeneration();
            notifications.holdUpToGeneration.set(commitAGeneration);
            assertBusy(() -> {
                final var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
                assertThat(latestUploadedBcc, notNullValue());
                assertThat(latestUploadedBcc.lastCompoundCommit().generation(), greaterThanOrEqualTo(commitAGeneration));
            });
            notifications.awaitHeld();
            final var blobName = BccBlob.blobNameFromGeneration(
                commitService.getLatestUploadedBcc(shardId).primaryTermAndGeneration().generation()
            );
            logger.info("--> commit A uploaded in [{}], making it missing for the search node", blobName);

            setNodeRepositoryStrategy(cluster.searchNode, new StatelessMockRepositoryStrategy() {
                @Override
                public InputStream blobContainerReadBlob(
                    CheckedSupplier<InputStream, IOException> originalSupplier,
                    OperationPurpose purpose,
                    String name,
                    long position,
                    long length
                ) throws IOException {
                    if (name.equals(blobName)) {
                        throw new NoSuchFileException("simulated missing blob [" + name + "]");
                    }
                    return originalSupplier.get();
                }
            });

            final var engineFailure = new SearchEngineFailureExpectation();
            MockLog.awaitLogger(() -> createCommitB(indexName, notifications, true), Engine.class, engineFailure);
            assertReadFailureReported(engineFailure.failure());

            logger.info("--> waiting for the search shard to exhaust its [{}] allocation retries", maxRetries);
            awaitClusterState(state -> {
                final var shardRoutingTable = state.routingTable().index(indexName).shard(0);
                final var searchShard = shardRoutingTable.unpromotableShards().getFirst();
                return shardRoutingTable.primaryShard().started()
                    && searchShard.unassigned()
                    && searchShard.unassignedInfo().failedAllocations() >= maxRetries;
            });
            final var searchShard = internalCluster().getCurrentMasterNodeInstance(ClusterService.class)
                .state()
                .routingTable()
                .index(indexName)
                .shard(0)
                .unpromotableShards()
                .getFirst();
            assertThat(searchShard.unassignedInfo().details(), containsString("simulated missing blob"));

            logger.info("--> blob is back, retrying failed allocations");
            setNodeRepositoryStrategy(cluster.searchNode, StatelessMockRepositoryStrategy.DEFAULT);
            ClusterRerouteUtils.rerouteRetryFailed(client());
            ensureGreen(indexName);
        } finally {
            setNodeRepositoryStrategy(cluster.searchNode, StatelessMockRepositoryStrategy.DEFAULT);
            notifications.replayHeld();
        }
    }

    /// Asserts that the search engine failed with the read failure (a missing blob), not with a top-level [CorruptIndexException]. Lucene
    /// still attaches a suppressed [CorruptIndexException] ("checksum status indeterminate"), so the failure is still treated as a
    /// corruption (e.g. the store is marked as corrupted).
    private void assertReadFailureReported(Throwable failure) {
        logger.info("--> search engine failed with", failure);
        assertThat(failure, not(instanceOf(CorruptIndexException.class)));
        assertThat(failure, instanceOf(IOException.class));
        assertThat(ExceptionsHelper.unwrap(failure, NoSuchFileException.class), notNullValue());
        assertThat(
            Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toArray(String[]::new),
            hasItemInArray(containsString("checksum status indeterminate"))
        );
        assertTrue("treated as a corruption", Lucene.isCorruptionException(failure));
    }

    private record Cluster(String indexNode, String searchNode) {}

    private Cluster startCluster() {
        startMasterOnlyNode();
        final var indexNode = startIndexNode();
        final var searchNode = startSearchNode(
            Settings.builder()
                .put(SearchCommitPrefetcherDynamicSettings.PREFETCH_COMMITS_UPON_NOTIFICATIONS_ENABLED_SETTING.getKey(), false)
                .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), false)
                // use the smallest chunks so that the reads of commit B do not also fetch the bytes of commit A
                .put(CacheBlobReaderService.TRANSPORT_BLOB_READER_CHUNK_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(4))
                .build(),
            StatelessMockRepositoryStrategy.DEFAULT
        );
        ensureStableCluster(3);
        return new Cluster(indexNode, searchNode);
    }

    private String createIndexWithSearchShard() throws Exception {
        final var indexName = randomIdentifier();
        // no scheduled refreshes, so that the tests only create the commits they expect
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        indexDocs(indexName, 10);
        refresh(indexName);
        return indexName;
    }

    /// Creates commit A in a non-uploaded VBCC without the search shard processing it, and returns its end offset in the VBCC.
    private long createCommitA(Cluster cluster, String indexName, HeldNotifications notifications) throws Exception {
        logger.info("--> creating commit A");
        indexDocs(indexName, 10);
        indicesAdmin().prepareRefresh(indexName).execute();
        notifications.awaitHeld();
        final var vbcc = internalCluster().getInstance(StatelessCommitService.class, cluster.indexNode)
            .getCurrentVirtualBcc(findIndexShard(indexName).shardId());
        assertThat(vbcc, notNullValue());
        final long endOfCommitA = vbcc.getTotalSizeInBytes();
        logger.info("--> commit A ends at offset [{}] in VBCC [{}]", endOfCommitA, vbcc.getPrimaryTermAndGeneration());
        return endOfCommitA;
    }

    /// Creates commit B, which references commit A's segments, and lets the search shard process its notification.
    private void createCommitB(String indexName, HeldNotifications notifications) {
        createCommitB(indexName, notifications, false);
    }

    /// @param upload whether to also upload commit B, so that reading its own new segment does not depend on the indexing node
    private void createCommitB(String indexName, HeldNotifications notifications, boolean upload) {
        logger.info("--> creating commit B");
        notifications.stopHolding();
        indexDocs(indexName, 10);
        if (upload) {
            indicesAdmin().prepareFlush(indexName).execute();
        } else {
            indicesAdmin().prepareRefresh(indexName).execute();
        }
    }

    /// Holds back the commit notifications received by the search node until [HeldNotifications#stopHolding()], and those for
    /// generations up to [HeldNotifications#holdUpToGeneration] until [HeldNotifications#replayHeld()]. The handler runs on a transport
    /// thread, so notifications are captured and replayed later rather than blocked on.
    private static HeldNotifications holdCommitNotifications(String searchNode) {
        final var held = new HeldNotifications();
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportNewCommitNotificationAction.NAME + "[u]", (handler, request, channel, task) -> {
                final long generation = asInstanceOf(NewCommitNotificationRequest.class, request).getCompoundCommit().generation();
                if (held.holding.get() || generation <= held.holdUpToGeneration.get()) {
                    held.held.add(() -> handler.messageReceived(request, channel, task));
                    held.anyHeld.countDown();
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        return held;
    }

    private static class HeldNotifications {
        private final AtomicBoolean holding = new AtomicBoolean(true);
        private final List<CheckedRunnable<Exception>> held = new CopyOnWriteArrayList<>();
        private final CountDownLatch anyHeld = new CountDownLatch(1);
        // e.g. the upload notification of commit A, which may arrive after commit B was created
        private final AtomicLong holdUpToGeneration = new AtomicLong(-1L);

        void awaitHeld() {
            safeAwait(anyHeld);
        }

        void stopHolding() {
            assertTrue(holding.compareAndSet(true, false));
            assertThat("expected commit A's notification to be held", held.isEmpty(), is(false));
        }

        void replayHeld() throws Exception {
            holding.set(false);
            holdUpToGeneration.set(-1L);
            for (var notification : held) {
                notification.run();
            }
            held.clear();
        }
    }

    /// Expects the search engine to fail while refreshing, and keeps the logged failure.
    private static class SearchEngineFailureExpectation implements MockLog.LoggingExpectation {
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final CountDownLatch seen = new CountDownLatch(1);

        @Override
        public void match(LogEvent event) {
            if (event.getLevel() == Level.WARN
                && event.getMessage().getFormattedMessage().startsWith("failed engine [failed to refresh segments")
                && failure.compareAndSet(null, event.getThrown())) {
                seen.countDown();
            }
        }

        @Override
        public void assertMatched() {
            assertThat("expected a search engine failure", seen.getCount(), equalTo(0L));
        }

        @Override
        public void awaitMatched(long millis) throws InterruptedException {
            assertTrue("expected a search engine failure", seen.await(millis, TimeUnit.MILLISECONDS));
        }

        Throwable failure() {
            return failure.get();
        }
    }
}
