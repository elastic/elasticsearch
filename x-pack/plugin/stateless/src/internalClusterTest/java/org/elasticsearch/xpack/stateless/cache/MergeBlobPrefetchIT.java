/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.apache.lucene.util.StringHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryStrategy;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.PrefetchMergeBlobRequest;
import org.elasticsearch.xpack.stateless.action.TransportPrefetchMergeBlobAction;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.recovery.TransportRegisterCommitForRecoveryAction;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static java.lang.Math.ceilDiv;
import static org.elasticsearch.blobcache.BlobCacheUtils.toPageAlignedSize;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/// Test the prefetching of merge blobs by search shards, through [TransportPrefetchMergeBlobAction].
public class MergeBlobPrefetchIT extends AbstractStatelessPluginIntegTestCase {

    // page aligned, so that prefetching only pads the last region of a merge blob, see expectedPrefetchedBytes
    private final ByteSizeValue regionSize = ByteSizeValue.ofBytes((long) between(1, 64) * SharedBytes.PAGE_SIZE);
    // room for the largest merge blob (3 regions) plus the regions of the index's own commits, so nothing gets evicted
    private final ByteSizeValue cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * between(32, 64));

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(HoldingSearchWarmingStatelessPlugin.class);
        plugins.add(StatelessMockRepositoryPlugin.class);
        plugins.add(PrefetchMergeBlobActionPlugin.class);
        return Collections.unmodifiableList(plugins);
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
            .put(SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
            .put(SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
            .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK);
    }

    public void testPrefetchesMergeBlobFromObjectStore() {
        final String indexNode = startMasterAndIndexNode();
        final String searchNode = startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        final int length = randomMergeBlobLength();
        final MergeBlob mergeBlob = writeMergeBlobOfLengthForIndexName(length, indexName);
        final var searchNodeReads = new AtomicInteger();
        setNodeRepositoryStrategy(searchNode, new StatelessMockRepositoryStrategy() {
            @Override
            public InputStream blobContainerReadBlob(
                CheckedSupplier<InputStream, IOException> originalSupplier,
                OperationPurpose purpose,
                String blobName,
                long position,
                long length
            ) throws IOException {
                if (blobName.equals(mergeBlob.blobName())) {
                    searchNodeReads.incrementAndGet();
                }
                return super.blobContainerReadBlob(originalSupplier, purpose, blobName, position, length);
            }
        });

        safeGet(prefetchMergeBlob(indexNode, shardRoutingTableForIndexName(indexName), mergeBlob, length));
        final var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertThat(searchEngine.getTotalPrefetchedMergeBlobBytes(), equalTo(expectedPrefetchedBytes(length)));
        // the range size is the region size, so one read per region
        final int expectedReads = Math.toIntExact(ceilDiv(length, regionSize.getBytes()));
        assertThat(searchNodeReads.get(), equalTo(expectedReads));
        // resending prefetch request doesn't refetch
        safeGet(prefetchMergeBlob(indexNode, shardRoutingTableForIndexName(indexName), mergeBlob, length));
        assertThat(searchEngine.getTotalPrefetchedMergeBlobBytes(), equalTo(expectedPrefetchedBytes(length)));
        assertThat(searchNodeReads.get(), equalTo(expectedReads));
    }

    public void testFailsWhenSearchShardDoesNotExist() {
        final String indexNode = startMasterAndIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        final IndexShardRoutingTable currentRoutingTable = shardRoutingTableForIndexName(indexName);
        final MergeBlob mergeBlob = randomMergeBlobWithPrimaryTerm(findIndexShard(indexName).getOperationPrimaryTerm());
        final IndexShardRoutingTable routingTable;
        final Class<? extends Exception> expectedException;
        if (randomBoolean()) {
            routingTable = currentRoutingTable;
            assertAcked(indicesAdmin().prepareDelete(indexName));
            expectedException = IndexNotFoundException.class;
        } else {
            // a shard the index does not have, assigned to the same nodes as the shard it has
            final var missingShardId = new ShardId(currentRoutingTable.shardId().getIndex(), 1);
            routingTable = IndexShardRoutingTable.builder(missingShardId)
                .addShard(
                    TestShardRouting.newShardRouting(
                        missingShardId,
                        currentRoutingTable.primaryShard().currentNodeId(),
                        true,
                        ShardRoutingState.STARTED,
                        ShardRouting.Role.INDEX_ONLY
                    )
                )
                .addShard(
                    TestShardRouting.newShardRouting(
                        missingShardId,
                        currentRoutingTable.assignedUnpromotableShards().getFirst().currentNodeId(),
                        false,
                        ShardRoutingState.STARTED,
                        ShardRouting.Role.SEARCH_ONLY
                    )
                )
                .build();
            expectedException = ShardNotFoundException.class;
        }

        safeAwaitAndUnwrapFailure(
            expectedException,
            ActionResponse.Empty.class,
            l -> client(indexNode).execute(
                TransportPrefetchMergeBlobAction.TYPE,
                new PrefetchMergeBlobRequest(routingTable, mergeBlob, randomMergeBlobLength(), randomTimestampFieldValueRangeOrNull()),
                l
            )
        );
    }

    /// Removes the search shards while their prefetches are blocked on an object store read. The shards must go away without waiting for
    /// the prefetches, and the request must still complete once the reads are released, with either outcome, rather than hang.
    public void testCompletesWhenSearchShardClosesWhilePrefetching() throws Exception {
        final String indexNode = startMasterAndIndexNode();
        final int numReplicas = between(1, 3);
        final List<String> searchNodes = startSearchNodes(numReplicas);
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, numReplicas).build());
        ensureGreen(indexName);

        final int length = randomMergeBlobLength();
        final MergeBlob mergeBlob = writeMergeBlobOfLengthForIndexName(length, indexName);
        final var readsStarted = new ArrayList<CountDownLatch>();
        final var unblockRead = new CountDownLatch(1);
        for (String searchNode : searchNodes) {
            final var readStarted = new CountDownLatch(1);
            readsStarted.add(readStarted);
            setNodeRepositoryStrategy(searchNode, new StatelessMockRepositoryStrategy() {
                @Override
                public InputStream blobContainerReadBlob(
                    CheckedSupplier<InputStream, IOException> originalSupplier,
                    OperationPurpose purpose,
                    String blobName,
                    long position,
                    long length
                ) throws IOException {
                    if (blobName.equals(mergeBlob.blobName())) {
                        readStarted.countDown();
                        safeAwait(unblockRead);
                    }
                    return super.blobContainerReadBlob(originalSupplier, purpose, blobName, position, length);
                }
            });
        }

        final var completed = new CountDownLatch(1);
        client(indexNode).execute(
            TransportPrefetchMergeBlobAction.TYPE,
            new PrefetchMergeBlobRequest(
                shardRoutingTableForIndexName(indexName),
                mergeBlob,
                length,
                randomTimestampFieldValueRangeOrNull()
            ),
            ActionListener.running(completed::countDown)
        );
        for (CountDownLatch readStarted : readsStarted) {
            safeAwait(readStarted);
        }

        final var index = resolveIndex(indexName);
        setReplicaCount(0, indexName);
        assertBusy(() -> {
            for (String searchNode : searchNodes) {
                assertThat(internalCluster().getInstance(IndicesService.class, searchNode).hasIndex(index), is(false));
            }
        });

        unblockRead.countDown();
        safeAwait(completed);
    }

    public void testWaitsForRecoveringSearchShardBeforePrefetching() throws Exception {
        final String indexNode = startMasterAndIndexNode();
        final String searchNode = startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);

        final int length = randomMergeBlobLength();
        final MergeBlob mergeBlob = writeMergeBlobOfLengthForIndexName(length, indexName);

        // holding back the commit registration keeps the recovering search shard from creating its engine
        final var blockRegistration = new AtomicBoolean(true);
        final var heldRegistration = new PlainActionFuture<CheckedRunnable<Exception>>();
        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(TransportRegisterCommitForRecoveryAction.NAME, (handler, request, channel, task) -> {
                if (blockRegistration.compareAndSet(true, false)) {
                    heldRegistration.onResponse(() -> handler.messageReceived(request, channel, task));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        final var prefetchReceived = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(TransportPrefetchMergeBlobAction.NAME + "[u]", (handler, request, channel, task) -> {
                handler.messageReceived(request, channel, task);
                prefetchReceived.countDown();
            });

        setReplicaCount(1, indexName);
        final CheckedRunnable<Exception> releaseRegistration = safeGet(heldRegistration);
        final IndexShardRoutingTable routingTable = shardRoutingTableForIndexName(indexName);
        assertThat(routingTable.assignedUnpromotableShards(), hasSize(1));
        assertThat(routingTable.assignedUnpromotableShards().getFirst().state(), equalTo(ShardRoutingState.INITIALIZING));

        final var future = prefetchMergeBlob(indexNode, routingTable, mergeBlob, length);
        safeAwait(prefetchReceived);
        assertThat(findSearchShard(indexName).getEngineOrNull(), nullValue());
        assertFalse("prefetching waits for the search engine", future.isDone());

        releaseRegistration.run();
        safeGet(future);
        ensureGreen(indexName);
        assertThat(
            getShardEngine(findSearchShard(indexName), SearchEngine.class).getTotalPrefetchedMergeBlobBytes(),
            equalTo(expectedPrefetchedBytes(length))
        );
    }

    public void testWaitsForOfflineWarmingOfRelocatingSearchShard() {
        // recovery only waits for offline warming on the internal replicated-files path, which the suite randomises
        final var nodeSettings = Settings.builder()
            .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
            .build();
        final String indexNode = startMasterAndIndexNode(nodeSettings);
        final String sourceSearchNode = startSearchNode(nodeSettings);
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        final String targetSearchNode = startSearchNode(nodeSettings);

        final int length = randomMergeBlobLength();
        final MergeBlob mergeBlob = writeMergeBlobOfLengthForIndexName(length, indexName);
        final var prefetchReceivedOnTarget = new CountDownLatch(1);
        MockTransportService.getInstance(targetSearchNode)
            .addRequestHandlingBehavior(TransportPrefetchMergeBlobAction.NAME + "[u]", (handler, request, channel, task) -> {
                handler.messageReceived(request, channel, task);
                prefetchReceivedOnTarget.countDown();
            });

        final var targetWarmingService = getHoldingSearchWarmingService(targetSearchNode);
        targetWarmingService.holdSearchRecoveryWarming();
        final PlainActionFuture<ActionResponse.Empty> future;
        try {
            // relocating with no node shutting down makes recovery wait for offline warming, up to a 5 minute timeout
            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceSearchNode), indexName);
            safeAwait(targetWarmingService.searchRecoveryWarmingStarted);
            assertThat(searchShardOnNode(indexName, targetSearchNode).getEngineOrNull(), nullValue());

            final IndexShardRoutingTable routingTable = shardRoutingTableForIndexName(indexName);
            assertThat("the source and the relocation target", routingTable.assignedUnpromotableShards(), hasSize(2));
            future = prefetchMergeBlob(indexNode, routingTable, mergeBlob, length);
            safeAwait(prefetchReceivedOnTarget);
            // nothing signals that the prefetch is waiting, so give it a bounded chance to complete if it does not wait
            assertFalse(
                "prefetching on the relocation target waits for its offline warming",
                waitUntil(future::isDone, 2, TimeUnit.SECONDS)
            );
        } finally {
            targetWarmingService.releaseSearchRecoveryWarming();
        }

        safeGet(future);
        ensureGreen(indexName);
        assertThat(
            getShardEngine(searchShardOnNode(indexName, targetSearchNode), SearchEngine.class).getTotalPrefetchedMergeBlobBytes(),
            equalTo(expectedPrefetchedBytes(length))
        );
    }

    private static IndexShard searchShardOnNode(String indexName, String nodeName) {
        return internalCluster().getInstance(IndicesService.class, nodeName).indexServiceSafe(resolveIndex(indexName)).getShard(0);
    }

    private static HoldingSearchWarmingService getHoldingSearchWarmingService(String nodeName) {
        return (HoldingSearchWarmingService) internalCluster().getInstance(PluginsService.class, nodeName)
            .filterPlugins(HoldingSearchWarmingStatelessPlugin.class)
            .findFirst()
            .orElseThrow()
            .getSharedBlobCacheWarmingService();
    }

    private int randomMergeBlobLength() {
        return between(1, 3 * regionSize.bytesAsInt());
    }

    /// The bytes that prefetching a whole merge blob of the given length writes to the cache. The region size is page aligned, so the
    /// cache only pads the write of the last region to a whole page.
    private static long expectedPrefetchedBytes(long length) {
        return toPageAlignedSize(length);
    }

    private static MergeBlob randomMergeBlobWithPrimaryTerm(long primaryTerm) {
        return new MergeBlob(MergeBlob.blobName(randomByteArrayOfLength(StringHelper.ID_LENGTH)), primaryTerm);
    }

    /// Writes a merge blob of random bytes to the object store, in the container of the current primary term of the index's shard.
    private MergeBlob writeMergeBlobOfLengthForIndexName(int length, String indexName) {
        final var indexShard = findIndexShard(indexName);
        final MergeBlob mergeBlob = randomMergeBlobWithPrimaryTerm(indexShard.getOperationPrimaryTerm());
        try {
            getObjectStoreService(internalCluster().getRandomNodeName()).getProjectBlobContainer(
                indexShard.shardId(),
                mergeBlob.primaryTerm()
            ).writeBlob(OperationPurpose.INDICES, mergeBlob.blobName(), new BytesArray(randomByteArrayOfLength(length)), true);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return mergeBlob;
    }

    private IndexShardRoutingTable shardRoutingTableForIndexName(String indexName) {
        return clusterService().state().routingTable().shardRoutingTable(indexName, 0);
    }

    private static PlainActionFuture<ActionResponse.Empty> prefetchMergeBlob(
        String indexNode,
        IndexShardRoutingTable routingTable,
        MergeBlob mergeBlob,
        long length
    ) {
        final var future = new PlainActionFuture<ActionResponse.Empty>();
        client(indexNode).execute(
            TransportPrefetchMergeBlobAction.TYPE,
            new PrefetchMergeBlobRequest(routingTable, mergeBlob, length, randomTimestampFieldValueRangeOrNull()),
            future
        );
        return future;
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

    public static class PrefetchMergeBlobActionPlugin extends Plugin implements ActionPlugin {
        @Override
        public List<ActionHandler> getActions() {
            return List.of(new ActionHandler(TransportPrefetchMergeBlobAction.TYPE, TransportPrefetchMergeBlobAction.class));
        }
    }

    public static class HoldingSearchWarmingStatelessPlugin extends TestUtils.StatelessPluginWithTrialLicense {
        public HoldingSearchWarmingStatelessPlugin(Settings settings) {
            super(settings);
        }

        @Override
        protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            TelemetryProvider telemetryProvider,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            return new HoldingSearchWarmingService(
                cacheService,
                threadPool,
                telemetryProvider,
                clusterSettings,
                searchRecoveryTimeoutCalculationService
            );
        }
    }

    /// While a hold is in place, offline warming on search shard recovery still runs, but recovery is only told it finished once the
    /// hold is released.
    private static class HoldingSearchWarmingService extends SharedBlobCacheWarmingService {
        private final CountDownLatch searchRecoveryWarmingStarted = new CountDownLatch(1);
        private final AtomicReference<SubscribableListener<Void>> hold = new AtomicReference<>();

        HoldingSearchWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            TelemetryProvider telemetryProvider,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            super(cacheService, threadPool, telemetryProvider, clusterSettings, searchRecoveryTimeoutCalculationService);
        }

        void holdSearchRecoveryWarming() {
            assertTrue(hold.compareAndSet(null, new SubscribableListener<>()));
        }

        void releaseSearchRecoveryWarming() {
            final var currentHold = hold.getAndSet(null);
            if (currentHold != null) {
                currentHold.onResponse(null);
            }
        }

        @Override
        protected void warmSearchCacheAndTimeIt(
            IndexShard indexShard,
            StatelessCompoundCommit commit,
            BlobStoreCacheDirectory directory,
            WarmingRatioProvider warmingRatioProvider,
            @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
            Runnable onShardOpenReady,
            SubscribableListener<SearchRecoveryMetricAttributes> warmDurationAttributes,
            BooleanSupplier recoveryCancelled,
            ActionListener<Void> fullWarmingListener
        ) {
            final var currentHold = hold.get();
            // endTargetsToWarm is only set for offline warming, the warming recovery can wait for
            final boolean held = currentHold != null && endTargetsToWarm != null;
            if (held) {
                searchRecoveryWarmingStarted.countDown();
            }
            super.warmSearchCacheAndTimeIt(
                indexShard,
                commit,
                directory,
                warmingRatioProvider,
                endTargetsToWarm,
                onShardOpenReady,
                warmDurationAttributes,
                recoveryCancelled,
                held ? fullWarmingListener.delegateFailure((l, ignored) -> currentHold.addListener(l)) : fullWarmingListener
            );
        }
    }
}
