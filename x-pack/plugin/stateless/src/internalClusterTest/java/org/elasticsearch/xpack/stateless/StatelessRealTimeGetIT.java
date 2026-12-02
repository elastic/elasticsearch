/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.admin.indices.refresh.TransportShardRefreshAction;
import org.elasticsearch.action.admin.indices.refresh.TransportUnpromotableShardRefreshAction;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.get.TransportGetFromTranslogAction;
import org.elasticsearch.action.get.TransportShardMultiGetAction;
import org.elasticsearch.action.get.TransportShardMultiGetFomTranslogAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.LiveVersionMap2;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.indices.IndexingMemoryController;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.monitor.jvm.HotThreads;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.hamcrest.ElasticsearchAssertions;
import org.elasticsearch.test.junit.annotations.TestIssueLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.StatelessLiveVersionMapArchive;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.action.support.ActionTestUtils.assertNoFailureListener;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX;
import static org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY;
import static org.elasticsearch.core.TimeValue.timeValueSeconds;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.get;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.getArchive;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.isSafeAccessRequired;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.isUnsafeForGets;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

public class StatelessRealTimeGetIT extends AbstractStatelessPluginIntegTestCase {

    @Before
    public void init() {
        startMasterOnlyNode();
    }

    @Override
    protected Settings.Builder nodeSettings() {
        // testStress generates large commits (3-5 MB). randomConcurrentMultiPartSettings can pick values as small as 1 KB threshold /
        // 792 B part size, producing ~3000-4000 upload tasks for a shared 5-thread pool. With multiple shards uploading concurrently
        // this overwhelms the pool, causing safeGet to exceed SAFE_AWAIT_TIMEOUT and triggering upload retries that outlive the 5-second
        // shard lock check in assertAfterTest. Fixed values here keep the part count bounded (~20 parts for a 5 MB commit).
        return super.nodeSettings().put(
            ConcurrentMultiPartUploadsMockFsRepository.MULTIPART_UPLOAD_THRESHOLD_SIZE,
            ByteSizeValue.of(128, ByteSizeUnit.KB)
        ).put(ConcurrentMultiPartUploadsMockFsRepository.MULTIPART_UPLOAD_PART_SIZE, ByteSizeValue.of(256, ByteSizeUnit.KB));
    }

    public void testGet() {
        int numOfShards = randomIntBetween(1, 3);
        int numOfReplicas = randomIntBetween(1, 2);
        startIndexNodes(numOfShards, disableIndexingDiskAndMemoryControllersNodeSettings());
        startSearchNodes(numOfReplicas);
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(numOfShards, numOfReplicas).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build()
        );
        ensureGreen(indexName);

        var bulkRequest = client().prepareBulk();
        int numOfIndexRequests = randomIntBetween(2, 5);
        var setDocIdInIndexingRequest = randomBoolean();
        for (int i = 0; i < numOfIndexRequests; i++) {
            var indexRequest = new IndexRequest(indexName).source("field", "value1");
            if (setDocIdInIndexingRequest) {
                indexRequest.id(String.valueOf(i));
            }
            bulkRequest.add(indexRequest);
        }
        BulkResponse response = bulkRequest.get();
        assertNoFailures(response);

        final AtomicInteger getFromTranslogActionsSent = new AtomicInteger();
        final AtomicInteger shardRefreshActionsSent = new AtomicInteger();
        for (var transportService : internalCluster().getInstances(TransportService.class)) {
            MockTransportService mockTransportService = (MockTransportService) transportService;
            mockTransportService.addSendBehavior((connection, requestId, action, request, options) -> {
                if (action.equals(TransportGetFromTranslogAction.NAME)) {
                    getFromTranslogActionsSent.incrementAndGet();
                } else if (action.equals(TransportShardRefreshAction.NAME)) {
                    shardRefreshActionsSent.incrementAndGet();
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }

        var id = randomFrom(Arrays.stream(response.getItems()).map(BulkItemResponse::getId).toList());

        // Check that a non-real-time get would not see the doc.
        // Note that if we have explicitly set the ids, this would not work, since that would enforce a flush on an unsafe map.
        if (setDocIdInIndexingRequest == false) {
            var nonRealTimeGetResponse = client().prepareGet().setIndex(indexName).setId(id).setRealtime(false).get();
            assertFalse(nonRealTimeGetResponse.isExists());
            assertThat(getFromTranslogActionsSent.get(), equalTo(0));
            assertThat(shardRefreshActionsSent.get(), equalTo(0));
        }

        var getResponse = client().prepareGet().setIndex(indexName).setId(id).get();
        assertTrue(getResponse.isExists());
        assertThat(getFromTranslogActionsSent.get(), equalTo(1));
        assertThat(shardRefreshActionsSent.get(), equalTo(0));

        // Since we refresh, whether the get is real-time or not should not matter
        getResponse = client().prepareGet().setIndex(indexName).setId(id).setRefresh(true).setRealtime(randomBoolean()).get();
        assertTrue(getResponse.isExists());
        assertThat(getFromTranslogActionsSent.get(), equalTo(1));
        assertThat(shardRefreshActionsSent.get(), equalTo(1));

        // A non realtime get, shouldn't cause any GetFromTranslogAction
        getResponse = client().prepareGet().setIndex(indexName).setId(id).setRealtime(false).get();
        assertTrue(getResponse.isExists());
        assertThat(getFromTranslogActionsSent.get(), equalTo(1));
        assertThat(shardRefreshActionsSent.get(), equalTo(1));

        // Test with a doc that has also a newer value after refresh
        assertNoFailures(client().prepareBulk().add(new UpdateRequest().index(indexName).id(id).doc("field", "value2")).get());
        getResponse = client().prepareGet().setIndex(indexName).setId(id).get();
        assertTrue(getResponse.isExists());
        assertThat(getFromTranslogActionsSent.get(), equalTo(2));
        assertThat(shardRefreshActionsSent.get(), equalTo(1));
        assertThat(getResponse.getSource().get("field"), equalTo("value2"));
    }

    public void testMGetFailsDocumentWithoutRoomInSearchNodeBreaker() throws Exception {
        final var indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        // the indexing node has room for the large document, but the search node that receives it has not
        startSearchNode(
            Settings.builder()
                .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(), "memory")
                .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "2mb")
                .build()
        );
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        assertAcked(
            prepareCreate(indexName).setSettings(indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1))
                .setMapping("payload", "type=keyword,index=false,doc_values=false")
        );
        ensureGreen(indexName);
        // A realtime get makes the indexing shard store translog locations, so that the documents indexed next are read from the translog
        client().prepareIndex(indexName).setId("0").setSource("payload", "first").get();
        assertTrue(client().prepareGet(indexName, "0").get().isExists());
        client().prepareIndex(indexName).setId("large").setSource("payload", randomAlphaOfLength(3 * 1024 * 1024)).get();
        client().prepareIndex(indexName).setId("small").setSource("payload", "small").get();

        // The order of the steps matters. The translog steps need the documents unrefreshed, and the last one sees them only because of
        // the refresh step.

        // received from the translog of the indexing shard
        assertLargeFailsAlone(client().prepareMultiGet().addIds(indexName, "large", "small").get());

        // received from the translog after a retry
        final var shardId = findIndexShard(indexName).shardId();
        final var failNextAttempt = new AtomicBoolean(true);
        MockTransportService.getInstance(indexNode)
            .addRequestHandlingBehavior(TransportShardMultiGetFomTranslogAction.NAME, (handler, request, channel, task) -> {
                if (failNextAttempt.compareAndSet(true, false)) {
                    channel.sendResponse(new ShardNotFoundException(shardId));
                    // the search shard retries once the cluster state changes
                    indicesAdmin().preparePutMapping(indexName)
                        .setSource("retry", "type=keyword")
                        .execute(assertNoFailureListener(ignored -> {}));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        assertLargeFailsAlone(client().prepareMultiGet().addIds(indexName, "large", "small").get());
        assertFalse(failNextAttempt.get());

        // loaded by the search shard after a refresh
        assertLargeFailsAlone(
            client().prepareMultiGet().addIds(indexName, "large", "small").setRefresh(true).setRealtime(randomBoolean()).get()
        );

        // loaded by the search shard without a refresh
        assertLargeFailsAlone(client().prepareMultiGet().addIds(indexName, "large", "small").setRealtime(false).get());

        for (CircuitBreakerService service : internalCluster().getInstances(CircuitBreakerService.class)) {
            CircuitBreaker breaker = service.getBreaker(CircuitBreaker.REQUEST);
            assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
        }
    }

    private static void assertLargeFailsAlone(MultiGetResponse response) {
        var failure = response.getResponses()[0].getFailure();
        assertNotNull("the large document should have failed", failure);
        assertThat(ExceptionsHelper.status(failure.getFailure()), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(
            ExceptionsHelper.unwrap(failure.getFailure(), CircuitBreakingException.class).getMessage(),
            containsString("[" + ChildMemoryCircuitBreaker.CATEGORY_MGET + "[source]]")
        );
        assertTrue(response.getResponses()[1].getResponse().isExists());
    }

    public void testMGet() {
        int numOfShards = randomIntBetween(1, 3);
        int numOfReplicas = randomIntBetween(1, 2);
        startIndexNodes(numOfShards);
        startSearchNodes(numOfReplicas);
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(
            indexName,
            indexSettings(numOfShards, numOfReplicas).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build()
        );
        ensureGreen(indexName);

        var bulkRequest = client().prepareBulk();
        int numOfIndexRequests = randomIntBetween(2, 5);
        for (int i = 0; i < numOfIndexRequests; i++) {
            var indexRequest = new IndexRequest(indexName).source("field", randomUnicodeOfCodepointLengthBetween(1, 25));
            if (randomBoolean()) {
                indexRequest.id(String.valueOf(i));
            }
            bulkRequest.add(indexRequest);
        }
        BulkResponse response = bulkRequest.get();
        assertNoFailures(response);

        final AtomicInteger getFromTranslogActionsSent = new AtomicInteger();
        final AtomicInteger shardRefreshActionsSent = new AtomicInteger();
        for (var transportService : internalCluster().getInstances(TransportService.class)) {
            MockTransportService mockTransportService = (MockTransportService) transportService;
            mockTransportService.addSendBehavior((connection, requestId, action, request, options) -> {
                if (action.equals(TransportShardMultiGetFomTranslogAction.NAME)) {
                    getFromTranslogActionsSent.incrementAndGet();
                } else if (action.equals(TransportShardRefreshAction.NAME)) {
                    shardRefreshActionsSent.incrementAndGet();
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }

        var items = randomSubsetOf(2, IntStream.range(0, numOfIndexRequests).boxed().toList());
        var bulkResponse1 = response.getItems()[items.get(0)].getResponse();
        var bulkResponse2 = response.getItems()[items.get(1)].getResponse();
        // Depending on how many shards the chosen IDs cover, number of ShardRefreshAction and ShardMultiGetFomTranslogAction
        // sent increment by this number.
        var distinctShards = bulkResponse1.getShardId().equals(bulkResponse2.getShardId()) ? 1 : 2;

        var multiGetResponse = client().prepareMultiGet().addIds(indexName, bulkResponse1.getId(), bulkResponse2.getId()).get();
        var multiGetResponses = multiGetResponse.getResponses();
        assertThat(multiGetResponses.length, equalTo(2));
        assertTrue(Arrays.stream(multiGetResponses).map(MultiGetItemResponse::getFailure).allMatch(Objects::isNull));
        assertThat(multiGetResponses[0].getResponse().getId(), equalTo(bulkResponse1.getId()));
        assertTrue(multiGetResponses[0].getResponse().isExists());
        assertThat(multiGetResponses[0].getResponse().getVersion(), equalTo(bulkResponse1.getVersion()));
        assertThat(multiGetResponses[1].getResponse().getId(), equalTo(bulkResponse2.getId()));
        assertTrue(multiGetResponses[1].getResponse().isExists());
        assertThat(multiGetResponses[1].getResponse().getVersion(), equalTo(bulkResponse2.getVersion()));
        assertThat(getFromTranslogActionsSent.get(), equalTo(distinctShards));
        assertThat(shardRefreshActionsSent.get(), equalTo(0));

        // Since we refresh, whether the get is real-time or not should not matter
        multiGetResponse = client().prepareMultiGet()
            .addIds(indexName, bulkResponse1.getId(), bulkResponse2.getId())
            .setRefresh(true)
            .setRealtime(randomBoolean())
            .get();
        assertThat(multiGetResponse.getResponses().length, equalTo(2));
        assertTrue(Arrays.stream(multiGetResponses).map(MultiGetItemResponse::getFailure).allMatch(Objects::isNull));
        assertTrue(Arrays.stream(multiGetResponses).map(r -> r.getResponse().isExists()).allMatch(b -> b.equals(true)));
        assertThat(getFromTranslogActionsSent.get(), equalTo(distinctShards));
        assertThat(shardRefreshActionsSent.get(), equalTo(distinctShards));

        // A non realtime get, shouldn't cause any ShardMultiGetFomTranslogAction
        multiGetResponse = client().prepareMultiGet()
            .addIds(indexName, bulkResponse1.getId(), bulkResponse2.getId())
            .setRealtime(false)
            .get();
        assertThat(multiGetResponse.getResponses().length, equalTo(2));

        assertThat(getFromTranslogActionsSent.get(), equalTo(distinctShards));
        assertThat(shardRefreshActionsSent.get(), equalTo(distinctShards));

        // Test with a doc that has also a newer value after refresh
        var updateResponse = client().prepareBulk()
            .add(new UpdateRequest().index(indexName).id(bulkResponse1.getId()).doc("field", "value2"))
            .get();
        assertNoFailures(updateResponse);
        multiGetResponse = client().prepareMultiGet().addIds(indexName, bulkResponse1.getId(), bulkResponse2.getId()).get();
        multiGetResponses = multiGetResponse.getResponses();
        assertThat(multiGetResponses.length, equalTo(2));
        assertTrue(Arrays.stream(multiGetResponses).map(MultiGetItemResponse::getFailure).allMatch(Objects::isNull));
        assertThat(multiGetResponses[0].getResponse().getId(), equalTo(bulkResponse1.getId()));
        assertTrue(multiGetResponses[0].getResponse().isExists());
        assertThat(multiGetResponses[0].getResponse().getVersion(), equalTo(updateResponse.getItems()[0].getResponse().getVersion()));
        assertThat(multiGetResponses[0].getResponse().getSource().get("field"), equalTo("value2"));
        assertThat(multiGetResponses[1].getResponse().getId(), equalTo(bulkResponse2.getId()));
        assertTrue(multiGetResponses[1].getResponse().isExists());
        assertThat(multiGetResponses[1].getResponse().getVersion(), equalTo(bulkResponse2.getVersion()));
        assertThat(getFromTranslogActionsSent.get(), equalTo(distinctShards * 2));
        assertThat(shardRefreshActionsSent.get(), equalTo(distinctShards));
    }

    public void testLiveVersionMapArchive() throws Exception {
        final int numberOfShards = 1;
        var indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        var searchNode = startSearchNode();
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        assertAcked(
            prepareCreate(indexName, indexSettings(numberOfShards, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)).get()
        );
        ensureGreen(indexName);
        var indicesService = internalCluster().getInstance(IndicesService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var indexService = indicesService.indexServiceSafe(shardId.getIndex());
        var indexShard = indexService.getShard(shardId.id());
        assertThat(indexShard.getEngineOrNull(), instanceOf(IndexEngine.class));
        var indexEngine = ((IndexEngine) indexShard.getEngineOrNull());
        var map = indexEngine.getLiveVersionMap();
        final boolean forceUnsafe = randomBoolean();
        if (forceUnsafe) {
            // Make sure the map is marked as unsafe
            indexDocs(indexName, randomIntBetween(1, 10));
            assertTrue(isUnsafeForGets(map));
        }
        // Enforce safe access mode
        client().prepareIndex(indexName).setId(randomIdentifier()).setSource("field1", randomUnicodeOfLength(10)).get();
        assertTrue(isSafeAccessRequired(map));
        var bulkResponse = client().prepareBulk()
            .add(new IndexRequest(indexName).id("1").source("k1", "v1"))
            .setRefreshPolicy("false")
            .get();
        assertNoFailures(bulkResponse);
        assertNotNull(get(map, "1"));
        assertTrue(getFromTranslog(indexShard, "1").getResult().isExists());
        if (forceUnsafe) {
            // The map was unsafe, so the get above forced a flush and the archive stays unsafe until the search shard acks that
            // commit. A second get before the ack forces another flush, whose ack can prune "1" from the archive before the
            // engine looks it up, making the get legitimately return null. Wait for the ack so the next get is deterministic.
            assertBusy(() -> assertFalse(isUnsafeForGets(map)));
        }
        // A local refresh doesn't prune the LVM archive
        indexEngine.refresh("test");
        assertNotNull(get(map, "1"));
        assertTrue(getFromTranslog(indexShard, "1").getResult().isExists());
        final long lastUnsafeGenerationForGets = indexEngine.getLastUnsafeSegmentGenerationForGets();
        // Create a new commit explicitly where once ack'ed by the unpromotables we are sure the docs that were
        // in the archive are visible on the unpromotable shards.
        indexDocs(indexName, randomIntBetween(1, 10));
        safeGet(client().admin().indices().refresh(new RefreshRequest(indexName)));
        // Refresh waits for the generation to be available on the search nodes. Trimming of
        // liveMapArchive happens asynchronously after the refresh request is returned from the
        // search nodes. Hence, it may not have happened when above refresh call is completed.
        // As such, we need to wait for a bit for the obsolete entries to be cleared out.
        assertBusy(() -> {
            var getFromTranslogResponse = getFromTranslog(indexShard, "1");
            logger.info("Verifying index request is not in translog: {}", getFromTranslogResponse);
            assertNull(get(map, "1"));
            assertNull(getFromTranslogResponse.getResult());
            assertEquals(getFromTranslogResponse.segmentGeneration(), lastUnsafeGenerationForGets);
        });
    }

    private TransportGetFromTranslogAction.Response getFromTranslog(IndexShard indexShard, String id) throws Exception {
        var shardId = indexShard.shardId();
        var state = clusterService().state();
        var shardRouting = state.routingTable().shardRoutingTable(shardId).primaryShard();
        var getRequest = client().prepareGet(shardId.getIndexName(), id).request();
        var node = state.nodes().get(shardRouting.currentNodeId());
        assertNotNull(node);
        TransportGetFromTranslogAction.Request request = new TransportGetFromTranslogAction.Request(getRequest, shardId);
        var transportService = internalCluster().getInstance(TransportService.class);
        PlainActionFuture<TransportGetFromTranslogAction.Response> response = new PlainActionFuture<>();
        // We cannot use a Client since we need to directly send the request to the node where the promotable shard is.
        transportService.sendRequest(
            node,
            TransportGetFromTranslogAction.NAME,
            request,
            new ActionListenerResponseHandler<>(response, TransportGetFromTranslogAction.Response::new, EsExecutors.DIRECT_EXECUTOR_SERVICE)
        );
        return response.get();
    }

    public void testRealTimeGetLocalRefreshDuringUnpromotableRefresh() throws Exception {
        var indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        startSearchNode();
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        var sendUnpromotableRefreshStarted = new CountDownLatch(1);
        var continueSendUnpromotableRefresh = new CountDownLatch(1);
        var mockTransportService = (MockTransportService) internalCluster().getInstance(TransportService.class, indexNode);
        mockTransportService.addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.startsWith(TransportUnpromotableShardRefreshAction.NAME)) {
                sendUnpromotableRefreshStarted.countDown();
                safeAwait(continueSendUnpromotableRefresh);
            }
            connection.sendRequest(requestId, action, request, options);
        });
        indexDocs(indexName, randomIntBetween(5, 10));
        var refreshFuture = indicesAdmin().refresh(new RefreshRequest(indexName)); // async refresh
        var indexShard = findIndexShard(indexName);
        var indexEngine = ((IndexEngine) indexShard.getEngineOrNull());
        var map = indexEngine.getLiveVersionMap();
        assertTrue(isUnsafeForGets(map));
        // While map is unsafe and unpromotable refresh is inflight, index more
        safeAwait(sendUnpromotableRefreshStarted);
        var id = client().prepareIndex(indexName).setSource("field", randomIdentifier()).get().getId();
        // Still unsafe and `id` is not in the previous commit
        assertTrue(isUnsafeForGets(map));
        // Local refresh happens (sets minSafeGeneration).
        indexEngine.refresh("local");
        var archive = (StatelessLiveVersionMapArchive) getArchive(map);
        assertThat(archive.getMinSafeGeneration(), equalTo(indexEngine.getCurrentGeneration() + 1));
        // After unpromotable refresh comes back, map should still be unsafe for gets
        continueSendUnpromotableRefresh.countDown();
        refreshFuture.get();
        assertTrue(isUnsafeForGets(map));
        var getResponse = client().prepareGet(indexName, id).get();
        assertTrue(getResponse.isExists());
    }

    /**
     * A real-time get that finds the live version map unsafe forces a refresh, which the index engine turns into a flush, and the
     * archive only becomes safe again once the search shards acknowledge a commit notification covering its minimum safe generation.
     * While those acknowledgements are delayed, the flushes are capped at two: the first one commits the unsafe documents and the
     * second one creates the commit covering the archive's minimum safe generation; every get after that only has to wait for that
     * generation.
     */
    public void testRealTimeGetsFlushAtMostTwiceWhileCommitNotificationsAreDelayed() throws Exception {
        var indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        startSearchNode();
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        var indexShard = findIndexShard(indexName);
        var indexEngine = (IndexEngine) indexShard.getEngineOrNull();
        var map = indexEngine.getLiveVersionMap();

        // Documents with auto-generated ids are not tracked in the live version map, which marks it as unsafe.
        indexDocs(indexName, randomIntBetween(5, 10));
        assertTrue(isUnsafeForGets(map));

        var releaseNotifications = delayNewCommitNotifications(indexNode);

        final long generationBeforeGets = indexEngine.getCurrentGeneration();
        final int numberOfGets = randomIntBetween(5, 10);
        for (int i = 0; i < numberOfGets; i++) {
            getFromTranslog(indexShard, "missing-" + i);
        }
        // The archive cannot become safe without an acknowledgement, but only the first two gets flushed.
        assertTrue(isUnsafeForGets(map));
        assertThat(indexEngine.getCurrentGeneration() - generationBeforeGets, equalTo(2L));

        // Once the search shard acknowledges the commits the archive is safe again and gets stop flushing.
        assertBusy(() -> {
            releaseNotifications.run();
            assertFalse(isUnsafeForGets(map));
        });
        final long generationAfterAcks = indexEngine.getCurrentGeneration();
        for (int i = 0; i < numberOfGets; i++) {
            getFromTranslog(indexShard, "missing-after-acks-" + i);
        }
        assertThat(indexEngine.getCurrentGeneration(), equalTo(generationAfterAcks));
    }

    /**
     * A single real-time mget resolves each id separately on the indexing shard, so while the live version map is unsafe each miss
     * used to force its own flush. The flushes are capped at two for the whole batch, and the search shard serves the misses once
     * it has seen the covering generation.
     */
    public void testMultiGetFlushesAtMostTwiceWhileCommitNotificationsAreDelayed() throws Exception {
        var indexNode = startIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        startSearchNode();
        final String indexName = randomAlphaOfLength(10).toLowerCase(Locale.ROOT);
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        var indexShard = findIndexShard(indexName);
        var indexEngine = (IndexEngine) indexShard.getEngineOrNull();
        var map = indexEngine.getLiveVersionMap();

        // Documents with auto-generated ids are not tracked in the live version map, which marks it as unsafe.
        indexDocs(indexName, randomIntBetween(5, 10));
        assertTrue(isUnsafeForGets(map));

        var releaseNotifications = delayNewCommitNotifications(indexNode);

        final long generationBeforeGets = indexEngine.getCurrentGeneration();
        final int numberOfIds = randomIntBetween(5, 10);
        var ids = IntStream.range(0, numberOfIds).mapToObj(i -> "missing-" + i).toArray(String[]::new);
        var mgetFuture = client().prepareMultiGet().addIds(indexName, ids).setRealtime(true).execute();
        // All the ids are resolved on the indexing shard before the response is sent to the search shard.
        assertBusy(() -> assertThat(indexEngine.getCurrentGeneration() - generationBeforeGets, equalTo(2L)));
        assertTrue(isUnsafeForGets(map));

        assertBusy(() -> {
            releaseNotifications.run();
            assertFalse(isUnsafeForGets(map));
        });
        var mgetResponse = mgetFuture.get(10, TimeUnit.SECONDS);
        assertThat(mgetResponse.getResponses().length, equalTo(numberOfIds));
        for (MultiGetItemResponse item : mgetResponse.getResponses()) {
            assertFalse(item.isFailed());
            assertFalse(item.getResponse().isExists());
        }
        assertThat(indexEngine.getCurrentGeneration() - generationBeforeGets, equalTo(2L));
    }

    /**
     * Holds back the new commit notifications sent by the index node, so that the search shards cannot acknowledge any commit, until
     * the returned runnable is called. The runnable can be called repeatedly and sends everything held back so far.
     */
    private Runnable delayNewCommitNotifications(String indexNode) {
        var delayNotifications = new AtomicBoolean(true);
        var delayedNotifications = new LinkedBlockingQueue<Runnable>();
        MockTransportService.getInstance(indexNode).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.startsWith(TransportNewCommitNotificationAction.NAME) && delayNotifications.get()) {
                delayedNotifications.add(() -> {
                    try {
                        connection.sendRequest(requestId, action, request, options);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
            } else {
                connection.sendRequest(requestId, action, request, options);
            }
        });
        return () -> {
            delayNotifications.set(false);
            Runnable delayed;
            while ((delayed = delayedNotifications.poll()) != null) {
                delayed.run();
            }
        };
    }

    public void testDataVisibility() throws Exception {
        int numOfShards = randomIntBetween(1, 3);
        int numOfReplicas = randomIntBetween(1, 2);
        startIndexNodes(numOfShards);
        startSearchNodes(numOfReplicas);
        var indexName = "test-index";
        createIndex(indexName, indexSettings(numOfShards, numOfReplicas).build());
        ensureGreen(indexName);
        var parallelRuns = randomIntBetween(1, 3);
        final PlainActionFuture<Void> finalRefreshFuture = new PlainActionFuture<>();
        try (var listeners = new RefCountingListener(finalRefreshFuture)) {
            Runnable singleRun = () -> {
                var docs = randomIntBetween(500, 1000);
                for (int write = 0; write < docs; write++) {
                    if (randomBoolean()) {
                        // Parallel async refreshes randomly
                        indicesAdmin().prepareRefresh(indexName).execute(listeners.acquire(ElasticsearchAssertions::assertNoFailures));
                    }
                    var indexResponse = client().prepareIndex(indexName)
                        .setSource("date", randomPositiveTimeValue(), "value", randomInt())
                        .get(timeValueSeconds(10));
                    var id = indexResponse.getId();
                    assertNotEquals(id, "");
                    var gets = randomIntBetween(20, 50);
                    for (int read = 0; read < gets; read++) {
                        var getResponse = client().prepareGet(indexName, id).setRealtime(true).get(timeValueSeconds(10));
                        assertTrue(Strings.format("(write %d): failed to get '%s' at read %s", write, id, read), getResponse.isExists());
                    }
                }
            };
            var threads = new ArrayList<Thread>(parallelRuns);
            for (int i = 0; i < parallelRuns; i++) {
                threads.add(new Thread(singleRun));
            }
            threads.forEach(Thread::start);
            for (Thread thread : threads) {
                thread.join();
            }
        } finally {
            assertThat(finalRefreshFuture.actionGet(), nullValue()); // ensure all refreshes completed with no exception
        }
    }

    @TestIssueLogging(
        value = "org.elasticsearch.action.get.TransportGetAction:DEBUG,org.elasticsearch.index.engine.Engine:TRACE",
        issueUrl = "https://github.com/elastic/elasticsearch/issues/166620"
    )
    public void testStress() throws Exception {
        int numOfShards = randomIntBetween(1, 3);
        int numOfReplicas = randomIntBetween(1, 2);
        startIndexNodes(numOfShards);
        startSearchNodes(numOfReplicas);
        var indexName = "test-index";
        createIndex(indexName, indexSettings(numOfShards, numOfReplicas).build());
        ensureGreen(indexName);
        var indexEngines = new ArrayList<IndexEngine>(numOfShards);
        for (int i = 0; i < numOfShards; i++) {
            var indexShard = findIndexShard(resolveIndex(indexName), i);
            indexEngines.add((IndexEngine) indexShard.getEngineOrNull());
        }
        AtomicBoolean runReader = new AtomicBoolean(true);
        AtomicBoolean runFlusherRefresher = new AtomicBoolean(true);
        Runnable localRefresher = () -> {
            while (runFlusherRefresher.get()) {
                safeSleep(randomLongBetween(0, 100));
                for (var engine : indexEngines) {
                    if (randomBoolean()) {
                        engine.refresh("local");
                        logger.info("Engine has been refreshed");
                    }
                }
            }
            logger.info("Local refresher thread has finished");
        };
        Runnable flusher = () -> {
            while (runFlusherRefresher.get()) {
                safeSleep(randomLongBetween(0, 100));
                if (randomBoolean()) {
                    indicesAdmin().prepareRefresh(indexName).execute();
                    logger.info("Index has been refreshed");
                }
            }
            logger.info("Flusher thread has finished");
        };
        BlockingQueue<String> ids = new LinkedBlockingQueue<>();
        var writersCount = randomIntBetween(1, 5);
        var writersBusy = new CountDownLatch(writersCount);
        var readersCount = randomIntBetween(4, 5);
        var readersBusy = new CountDownLatch(readersCount);
        var timeoutDiagnosticsLogged = new AtomicBoolean(false);
        var threads = new LinkedList<Thread>();
        Runnable writer = () -> {
            try {
                var bulks = randomIntBetween(10, 100);
                for (int bulk = 0; bulk < bulks; bulk++) {
                    var docs = randomIntBetween(1, 100);
                    var bulkRequest = client().prepareBulk();
                    for (int i = 0; i < docs; i++) {
                        bulkRequest.add(new IndexRequest(indexName).source("field", randomUnicodeOfCodepointLengthBetween(1, 25)));
                    }
                    BulkResponse response;
                    try {
                        response = bulkRequest.get(timeValueSeconds(30));
                    } catch (ElasticsearchTimeoutException e) {
                        var message =
                            "Unable to bulk insert %d documents. Aborted due to a timeout. Iteration number: %d, Number of shards: %d";
                        throw new AssertionError(Strings.format(message, docs, bulk, numOfShards), e);
                    }
                    assertNoFailures(response);
                    ids.add(randomFrom(Arrays.stream(response.getItems()).map(BulkItemResponse::getId).toList()));
                    safeSleep(randomLongBetween(0, 100));
                }
            } finally {
                writersBusy.countDown();
                logger.info("Writer thread has finished");
            }
        };

        Runnable reader = () -> {
            try {
                // Run until told to stop AND ids left to GET
                while (runReader.get() || ids.isEmpty() == false) {
                    String id = null;
                    try {
                        id = randomBoolean() ? ids.poll(1, TimeUnit.SECONDS) : ids.peek();
                        if (id != null) {
                            final long startNanos = System.nanoTime();
                            var getResponse = client().prepareGet(indexName, id).get(timeValueSeconds(30));
                            final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                            if (elapsedMillis > 1_000) {
                                // just for debugging purposes to see how many GETs were relatively slow
                                logger.warn("GET with id {} took {} ms", id, elapsedMillis);
                            }
                            assertTrue(Strings.format("could not GET id '%s'", id), getResponse.isExists());
                            safeSleep(randomLongBetween(1, 100));
                        }
                    } catch (ElasticsearchTimeoutException e) {
                        if (!timeoutDiagnosticsLogged.compareAndSet(false, true)) {
                            throw new AssertionError(Strings.format("Unable to GET id '%s' due to timeout", id), e);
                        }
                        // in case of a timeout we log more info with the hope of figuring out why the timeout occurred
                        for (IndicesService indicesService : internalCluster().getDataNodeInstances(IndicesService.class)) {
                            var indexService = indicesService.indexService(resolveIndex(indexName));
                            if (indexService == null) {
                                continue;
                            }
                            for (IndexShard shard : indexService) {
                                var engine = shard.getEngineOrNull();
                                if (engine instanceof IndexEngine indexEngine) {
                                    var map = indexEngine.getLiveVersionMap();
                                    var archive = (StatelessLiveVersionMapArchive) getArchive(map);
                                    logger.warn(
                                        "shard {} on [{}] at generation [{}], last unsafe generation for gets [{}], "
                                            + "version map unsafe for gets [{}], archive unsafe [{}], archive min safe generation [{}]",
                                        shard.shardId(),
                                        shard.routingEntry().currentNodeId(),
                                        indexEngine.getCurrentGeneration(),
                                        indexEngine.getLastUnsafeSegmentGenerationForGets(),
                                        isUnsafeForGets(map),
                                        archive.isUnsafe(),
                                        archive.getMinSafeGeneration()
                                    );
                                } else {
                                    logger.warn(
                                        "{} shard {} on [{}] at generation [{}]",
                                        shard.routingEntry().role(),
                                        shard.shardId(),
                                        shard.routingEntry().currentNodeId(),
                                        engine == null ? "n/a" : engine.getLastCommittedSegmentInfos().getGeneration()
                                    );
                                }
                            }
                        }
                        HotThreads.logLocalCurrentThreads(
                            logger,
                            Level.INFO,
                            "threads after real-time GET of id [" + id + "] timed out",
                            ReferenceDocs.LOGGING
                        );
                        throw new AssertionError(Strings.format("Unable to GET id '%s' due to timeout", id), e);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            } finally {
                readersBusy.countDown();
                logger.info("Reader thread has finished");
            }
            logger.info("Reader thread has finished");
        };
        threads.add(new Thread(flusher));
        threads.add(new Thread(localRefresher));
        for (int i = 0; i < writersCount; i++) {
            threads.add(new Thread(writer));
        }
        for (int i = 0; i < readersCount; i++) {
            threads.add(new Thread(reader));
        }
        threads.forEach(Thread::start);
        // wait for writers
        writersBusy.await();
        runReader.set(false);
        // Keep the flusher and refresher threads running along with the readers
        readersBusy.await();
        runFlusherRefresher.set(false);
        for (Thread thread : threads) {
            thread.join();
        }
    }

    public void testLiveVersionMapMemoryBytesUsed() throws Exception {
        var indexNode = startMasterAndIndexNode(disableIndexingDiskAndMemoryControllersNodeSettings());
        startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        // Enforce safe access mode
        client().prepareIndex(indexName).setId("non-existing").setSource("field1", randomUnicodeOfLength(10)).get();
        IndicesStatsResponse statsBeforeIndexing = indicesAdmin().prepareStats().setSegments(true).get();
        var sizeBeforeIndexing = statsBeforeIndexing.getTotal().getSegments().getVersionMapMemoryInBytes();
        indexDocs(indexName, randomIntBetween(10, 1000));
        IndicesStatsResponse statsAfterIndexing = indicesAdmin().prepareStats().setSegments(true).get();
        var sizeAfterIndexing = statsAfterIndexing.getTotal().getSegments().getVersionMapMemoryInBytes();
        assertThat(sizeAfterIndexing, greaterThan(sizeBeforeIndexing));
        var sendingUnpromotableShardRefresh = new CountDownLatch(1);
        MockTransportService.getInstance(indexNode).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.startsWith(TransportUnpromotableShardRefreshAction.NAME)) {
                sendingUnpromotableShardRefresh.countDown();
            }
            connection.sendRequest(requestId, action, request, options);
        });
        // Commit the indexed docs and make sure after flushing but before unpromotable refresh
        // the map size still reflects the indexed docs.
        var refreshFuture = indicesAdmin().prepareRefresh(indexName).execute();
        safeAwait(sendingUnpromotableShardRefresh);
        IndicesStatsResponse statsAfterFlush = indicesAdmin().prepareStats().setSegments(true).get();
        var sizeAfterFlush = statsAfterFlush.getTotal().getSegments().getVersionMapMemoryInBytes();
        assertEquals(sizeAfterFlush, sizeAfterIndexing, sizeAfterIndexing / 10);
        ElasticsearchAssertions.assertNoFailures(refreshFuture.get());
        // We need a second commit to clear previous entries from the LVM Archive.
        indexDocs(indexName, 1);
        refresh(indexName);
        assertBusy(() -> {
            IndicesStatsResponse statsAfterUnpromotableRefresh = indicesAdmin().prepareStats().setSegments(true).get();
            var sizeAfterUnpromotableRefresh = statsAfterUnpromotableRefresh.getTotal().getSegments().getVersionMapMemoryInBytes();
            assertEquals(sizeAfterUnpromotableRefresh, sizeBeforeIndexing, sizeBeforeIndexing);
        });
    }

    public void testLiveVersionMapMemoryUsageTriggersFlush() throws Exception {
        var indexNode = startMasterAndIndexNode(
            Settings.builder().put(IndexingMemoryController.INDEX_BUFFER_SIZE_SETTING.getKey(), ByteSizeValue.ofKb(1)).build()
        );
        startSearchNode();
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        // Enforce safe access mode
        client().prepareIndex(indexName).setId("non-existing").setSource("field1", randomUnicodeOfLength(10)).get();
        var sentNewCommitNotificationsForIndex = new AtomicInteger();
        MockTransportService.getInstance(indexNode).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.startsWith(TransportNewCommitNotificationAction.NAME)) {
                final var newNotificationRequest = (NewCommitNotificationRequest) request;
                if (newNotificationRequest.getCompoundCommit().shardId().getIndexName().equals(indexName)) {
                    sentNewCommitNotificationsForIndex.incrementAndGet();
                }
            }
            connection.sendRequest(requestId, action, request, options);
        });
        indexDocs(indexName, 100);
        assertBusy(() -> assertThat(sentNewCommitNotificationsForIndex.get(), greaterThan(0)));
    }

    // Tests that if the shard is unassigned the RTG request fails since there is no available shard to route the request to.
    public void testRealTimeGetAndMGetFailsWhenShardIsUnassigned() throws Exception {
        startMasterOnlyNode();
        var indexNode = startIndexNode();
        var searchNode = startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put(SETTING_ALLOCATION_MAX_RETRY.getKey(), 0)
                .build()
        );
        ensureGreen(indexName);
        var indicesService = internalCluster().getInstance(IndicesService.class, indexNode);
        var indexService = indicesService.indexServiceSafe(resolveIndex(indexName));
        var indexShard = indexService.getShard(0);
        indexShard.failShard("test", new Exception("test"));
        // Wait until the search node sees the state where the shard is unassigned, otherwise we get a NodeNotConnectedException.
        assertBusy(
            () -> assertTrue(
                internalCluster().clusterService(searchNode)
                    .state()
                    .routingTable()
                    .shardRoutingTable(indexName, 0)
                    .primaryShard()
                    .unassigned()
            )
        );
        // The expected NoShardAvailableActionException happens on the search node
        if (randomBoolean()) {
            var response = client().prepareMultiGet().addIds(indexName, "non-existing").setRealtime(true).get(timeValueSeconds(10));
            assertEquals(response.getResponses().length, 1);
            var shardMGetResponse = response.getResponses()[0];
            assertNull(shardMGetResponse.getResponse());
            assertThat(shardMGetResponse.getFailure().getFailure(), instanceOf(NoShardAvailableActionException.class));
        } else {
            expectThrows(NoShardAvailableActionException.class, client().prepareGet(indexName, "non-existing").setRealtime(true));
        }
    }

    public void testRealTimeGetAndMGetRetryFailsWhenIndexDeletedOrUnassigned() throws Exception {
        startMasterOnlyNode();
        var indexNode = startIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put(SETTING_ALLOCATION_MAX_RETRY.getKey(), 0)
                .build()
        );
        ensureGreen(indexName);
        String actionName = randomBoolean() ? TransportGetFromTranslogAction.NAME : TransportShardMultiGetFomTranslogAction.NAME;
        final var shardId = findIndexShard(indexName).shardId();
        final var getFromTranslogCount = new AtomicInteger();
        final var getFromTranslogHandled = new CountDownLatch(1);
        MockTransportService.getInstance(indexNode).addRequestHandlingBehavior(actionName, (handler, request, channel, task) -> {
            getFromTranslogCount.incrementAndGet();
            // Remove the index or make the promotable shard unassigned and cause a retry
            if (randomBoolean()) {
                assertAcked(indicesAdmin().delete(new DeleteIndexRequest(indexName)));
            } else {
                var indicesService = internalCluster().getInstance(IndicesService.class, indexNode);
                var indexService = indicesService.indexServiceSafe(resolveIndex(indexName));
                var indexShard = indexService.getShard(shardId.id());
                indexShard.failShard("test", new Exception("test"));
            }
            channel.sendResponse(randomFrom(new IndexNotFoundException(indexName), new ShardNotFoundException(shardId)));
            getFromTranslogHandled.countDown();
        });
        if (actionName.equals(TransportGetFromTranslogAction.NAME)) {
            final var getFuture = client().prepareGet(indexName, "non-existing").setRealtime(true).execute();
            safeAwait(getFromTranslogHandled);
            // The deletion/unassignment of the index/shard should cause a retry
            expectThrows(NoShardAvailableActionException.class, getFuture);
        } else {
            final var mgetFuture = client().prepareMultiGet().addIds(indexName, "non-existing").setRealtime(true).execute();
            safeAwait(getFromTranslogHandled);
            // The deletion/unassignment of the index/shard should cause a retry
            var mgetResponse = mgetFuture.get(10, TimeUnit.SECONDS);
            assertEquals(mgetResponse.getResponses().length, 1);
            var responseItem = mgetResponse.getResponses()[0];
            assertThat(responseItem.getFailure().getFailure(), instanceOf(NoShardAvailableActionException.class));
        }
        assertEquals(1, getFromTranslogCount.get());
    }

    public void testGetFromTranslogDuringRelocation() throws ExecutionException, InterruptedException, TimeoutException {
        startMasterOnlyNode();
        var indexNodeA = startIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        if (randomBoolean()) {
            // Enforce safe access mode
            client().prepareIndex(indexName).setId("unique-id").setSource("field1", randomUnicodeOfLength(10)).get();
            var map = getLiveVersionMap(indexNodeA, indexName, 0);
            assertTrue(isSafeAccessRequired(map));
        }
        var bulkResponse = indexDocs(indexName, randomIntBetween(10, 50));
        var id = randomFrom(Arrays.stream(bulkResponse.getItems()).map(BulkItemResponse::getId).collect(Collectors.toSet()));
        var indexNodeB = startIndexNode();
        CountDownLatch receivedGetFromTranslog = new CountDownLatch(1);
        CountDownLatch continueGetFromTranslog = new CountDownLatch(1);
        AtomicLong getFromTranslogCountOnNodeA = new AtomicLong();
        AtomicLong getFromTranslogCountOnNodeB = new AtomicLong();
        MockTransportService.getInstance(indexNodeA)
            .addRequestHandlingBehavior(TransportGetFromTranslogAction.NAME, (handler, request, channel, task) -> {
                receivedGetFromTranslog.countDown();
                getFromTranslogCountOnNodeA.incrementAndGet();
                safeAwait(continueGetFromTranslog);
                handler.messageReceived(request, channel, task);
            });
        MockTransportService.getInstance(indexNodeB)
            .addRequestHandlingBehavior(TransportGetFromTranslogAction.NAME, (handler, request, channel, task) -> {
                getFromTranslogCountOnNodeB.incrementAndGet();
                handler.messageReceived(request, channel, task);
            });
        // Trigger a GetFromTranslog and relocate the shard before indexNodeA gets to process the request.
        final var getNonExistingId = randomBoolean();
        var getFuture = client().prepareGet(indexName, getNonExistingId ? "non-existing" : id).setRealtime(true).execute();
        safeAwait(receivedGetFromTranslog);
        logger.info("--> starting promotable shard relocation");
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, indexNodeA, indexNodeB));
        ensureGreen(indexName);
        logger.info("--> relocation finished");
        continueGetFromTranslog.countDown();
        var getResponse = getFuture.get(10, TimeUnit.SECONDS);
        assertEquals(1L, getFromTranslogCountOnNodeA.get());
        assertEquals(1L, getFromTranslogCountOnNodeB.get());
        assertThat(getResponse.isExists(), equalTo(getNonExistingId ? false : true));
    }

    public void testGetFromTranslogRetries() throws ExecutionException, InterruptedException, TimeoutException {
        startMasterOnlyNode();
        var indexNodeA = startIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        final var shardId = findIndexShard(indexName).shardId();
        final var failCount = randomIntBetween(1, 3);
        final var getFromTranslogSeen = new AtomicInteger();
        MockTransportService.getInstance(indexNodeA)
            .addRequestHandlingBehavior(TransportGetFromTranslogAction.NAME, (handler, request, channel, task) -> {
                final var attempt = getFromTranslogSeen.incrementAndGet();
                if (attempt <= failCount) {
                    channel.sendResponse(randomFrom(new IndexNotFoundException(indexName), new ShardNotFoundException(shardId)));
                    // Update cluster state after failed attempt to retry the get call
                    indicesAdmin().preparePutMapping(indexName)
                        .setSource("field" + attempt, "type=keyword")
                        .execute(assertNoFailureListener(ignored -> {}));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        final var getFuture = client().prepareGet(indexName, "non-existing").setRealtime(true).execute();
        assertFalse(getFuture.get(10, TimeUnit.SECONDS).isExists());
        assertEquals(failCount + 1, getFromTranslogSeen.get());
    }

    public void testShardMultiGetFromTranslogDuringRelocation() throws Exception {
        startMasterOnlyNode();
        var indexNodeA = startIndexNode();
        var indexNodeB = startIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        // If we use more than 2 shards and the mget request fans out to all the shards, we end up blocking more than two
        // threads from the GET threadpool and leaving no further threads available and cause a timeout. Therefore, use max 2 shards.
        final var noOfShards = randomIntBetween(1, 2);
        createIndex(
            indexName,
            indexSettings(noOfShards, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put("index.routing.allocation.exclude._name", indexNodeB)
                .build()
        );
        ensureGreen(indexName);
        if (randomBoolean() && noOfShards == 1) {
            // Enforce safe access mode
            client().prepareIndex(indexName).setId("unique-id").setSource("field1", randomUnicodeOfLength(10)).get();
            var map = getLiveVersionMap(indexNodeA, indexName, 0);
            assertTrue(isSafeAccessRequired(map));
        }
        var noOfDocs = randomIntBetween(10, 50);
        var bulkResponse = indexDocs(indexName, noOfDocs);
        assertNoFailures(bulkResponse);
        Collection<DocWriteResponse> itemResponses = randomSubsetOf(
            randomIntBetween(1, noOfDocs),
            Arrays.stream(bulkResponse.getItems()).map(BulkItemResponse::<DocWriteResponse>getResponse).collect(Collectors.toSet())
        );
        final var getNonExistingId = randomBoolean();
        var ids = getNonExistingId
            ? List.of("non-existing")
            : itemResponses.stream().map(DocWriteResponse::getId).collect(Collectors.toSet());
        // We need to know how many shards are hit by the mget request to be able to correctly count the expected number of
        // ShardMultiGetFromTranslog requests that the indexing tier receives.
        int shardsTargeted = getNonExistingId
            ? 1
            : itemResponses.stream().map(DocWriteResponse::getShardId).collect(Collectors.toSet()).size();
        CountDownLatch receivedGetFromTranslog = new CountDownLatch(shardsTargeted);
        CountDownLatch continueGetFromTranslog = new CountDownLatch(1);
        AtomicLong getFromTranslogCountOnNodeA = new AtomicLong();
        AtomicLong getFromTranslogCountOnNodeB = new AtomicLong();
        MockTransportService.getInstance(indexNodeA)
            .addRequestHandlingBehavior(TransportShardMultiGetFomTranslogAction.NAME, (handler, request, channel, task) -> {
                getFromTranslogCountOnNodeA.incrementAndGet();
                receivedGetFromTranslog.countDown();
                assertTrue("timed out waiting for relocation", continueGetFromTranslog.await(30, TimeUnit.SECONDS));
                handler.messageReceived(request, channel, task);
            });
        MockTransportService.getInstance(indexNodeB)
            .addRequestHandlingBehavior(TransportShardMultiGetFomTranslogAction.NAME, (handler, request, channel, task) -> {
                getFromTranslogCountOnNodeB.incrementAndGet();
                handler.messageReceived(request, channel, task);
            });
        // Trigger a ShardMultiGetFromTranslog and force shard relocations before indexNodeA gets to process the request.
        var getFuture = client().prepareMultiGet().addIds(indexName, ids).setRealtime(true).execute();
        assertTrue("timed out waiting for mget_from_translog requests", receivedGetFromTranslog.await(30, TimeUnit.SECONDS));
        logger.info("--> starting promotable shard relocation");
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", indexNodeA), indexName);
        ensureGreen(indexName);
        logger.info("--> relocation finished");
        continueGetFromTranslog.countDown();
        if (getNonExistingId) {
            assertFalse(getFuture.get(10, TimeUnit.SECONDS).getResponses()[0].getResponse().isExists());
        } else {
            assertTrue(Arrays.stream(getFuture.get(10, TimeUnit.SECONDS).getResponses()).allMatch(r -> r.getResponse().isExists()));
        }
        assertEquals(shardsTargeted, getFromTranslogCountOnNodeA.get());
        assertEquals(shardsTargeted, getFromTranslogCountOnNodeB.get());
    }

    public void testShardMultiGetFromTranslogRetries() throws Exception {
        startMasterOnlyNode();
        var indexNodeA = startIndexNode();
        startSearchNode();
        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);
        final var shardId = findIndexShard(indexName).shardId();
        final var failCount = randomIntBetween(1, 3);
        final var getFromTranslogSeen = new AtomicInteger();
        MockTransportService.getInstance(indexNodeA)
            .addRequestHandlingBehavior(TransportShardMultiGetFomTranslogAction.NAME, (handler, request, channel, task) -> {
                final var attempt = getFromTranslogSeen.incrementAndGet();
                if (attempt <= failCount) {
                    channel.sendResponse(randomFrom(new IndexNotFoundException(indexName), new ShardNotFoundException(shardId)));
                    // Update cluster state after failed attempt to retry the multi-get call
                    indicesAdmin().preparePutMapping(indexName)
                        .setSource("field" + attempt, "type=keyword")
                        .execute(assertNoFailureListener(ignored -> {}));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        final var getFuture = client().prepareMultiGet().addIds(indexName, "non-existing").setRealtime(true).execute();
        assertFalse(getFuture.get(10, TimeUnit.SECONDS).getResponses()[0].getResponse().isExists());
        assertEquals(failCount + 1, getFromTranslogSeen.get());
    }

    public void testRealtimeGetAndMGetAfterSearchShardRelocation() throws Exception {
        startMasterOnlyNode();
        final var indexNode = startIndexNode();
        final var realtimeGetTimeout = TimeValue.timeValueMillis(500);
        final var searchNodeA = startSearchNode(
            Settings.builder()
                .put(TransportGetAction.STATELESS_GET_REALTIME_ACTIVE_PRIMARY_TIMEOUT_SETTING.getKey(), realtimeGetTimeout)
                .build()
        );
        final var searchNodeB = startSearchNode(
            Settings.builder()
                .put(TransportGetAction.STATELESS_GET_REALTIME_ACTIVE_PRIMARY_TIMEOUT_SETTING.getKey(), realtimeGetTimeout)
                .build()
        );
        final String indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE)
                .put(INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", searchNodeB)
                .build()
        );
        ensureGreen(indexName);

        final var bulkResponse = indexDocs(indexName, 1);
        final var id = bulkResponse.getItems()[0].getId();
        final boolean useMultiGet = randomBoolean();

        final var getReachedTranslog = new CountDownLatch(1);
        final var continueGetFromTranslog = new CountDownLatch(1);
        final var getFromTranslogAttempts = new AtomicInteger();
        final var translogActionName = useMultiGet ? TransportShardMultiGetFomTranslogAction.NAME : TransportGetFromTranslogAction.NAME;
        MockTransportService.getInstance(indexNode).addRequestHandlingBehavior(translogActionName, (handler, request, channel, task) -> {
            getFromTranslogAttempts.incrementAndGet();
            getReachedTranslog.countDown();
            safeAwait(continueGetFromTranslog);
            handler.messageReceived(request, channel, task);
        });

        final var shardGetAction = useMultiGet ? TransportShardMultiGetAction.TYPE.name() + "[s]" : TransportGetAction.TYPE.name() + "[s]";
        final var shardGetsOnSearchB = new AtomicInteger();
        MockTransportService.getInstance(searchNodeB).addRequestHandlingBehavior(shardGetAction, (handler, request, channel, task) -> {
            shardGetsOnSearchB.incrementAndGet();
            handler.messageReceived(request, channel, task);
        });

        if (useMultiGet) {
            final var mgetFuture = client(searchNodeA).prepareMultiGet().add(indexName, id).setRealtime(true).execute();
            safeAwait(getReachedTranslog);

            updateIndexSettings(Settings.builder().put(INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", searchNodeA), indexName);
            internalCluster().awaitNodeVacated(indexName, searchNodeA);
            continueGetFromTranslog.countDown();

            final var mgetResponse = mgetFuture.actionGet(TimeValue.timeValueSeconds(30));
            assertEquals(1, mgetResponse.getResponses().length);
            MultiGetItemResponse itemResponse = mgetResponse.getResponses()[0];
            assertNull(itemResponse.getResponse());
            assertThat(itemResponse.getFailure().getFailure(), instanceOf(NoShardAvailableActionException.class));
            assertThat(itemResponse.getFailure().getFailure().getMessage(), containsString("No shard available"));
        } else {
            final var getFuture = client(searchNodeA).prepareGet(indexName, id).setRealtime(true).execute();
            safeAwait(getReachedTranslog);

            updateIndexSettings(Settings.builder().put(INDEX_ROUTING_EXCLUDE_GROUP_PREFIX + "._name", searchNodeA), indexName);
            internalCluster().awaitNodeVacated(indexName, searchNodeA);
            continueGetFromTranslog.countDown();

            final ElasticsearchException exception = expectThrows(
                ElasticsearchException.class,
                () -> getFuture.actionGet(TimeValue.timeValueSeconds(30))
            );
            assertThat(exception, instanceOf(NoShardAvailableActionException.class));
            assertThat(exception.getMessage(), containsString("No shard available"));
        }
        assertThat(getFromTranslogAttempts.get(), equalTo(1));
        assertThat(shardGetsOnSearchB.get(), equalTo(0));
    }

    public void testNoConflictsOrLostUpdatesDuringRefreshes() throws Exception {
        // LiveVersionMap could leave safe access mode between an update's enforceSafeAccess() and its put. This caused a bug where an
        // update could succeed without putting the version into the version map. The next update then either hit a version conflict,
        // or, when the stale version was used for both the get for update and the version check, succeeded on top of stale data and
        // silently dropped the earlier update. Each update adds its own field so that both symptoms are detected.
        String indexNodeA = startIndexNode(
            Settings.builder()
                .put(disableIndexingDiskAndMemoryControllersNodeSettings())
                // Set a large max size and amount to control the uploads manually in the test
                .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
                .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), Integer.MAX_VALUE)
                .put(StatelessCommitService.STATELESS_UPLOAD_VBCC_MAX_AGE.getKey(), TimeValue.timeValueDays(1L))
                .build()
        );
        startSearchNode();
        ensureStableCluster(3);

        String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        final var indicesService = internalCluster().getInstance(IndicesService.class, indexNodeA);
        final var shardId = new ShardId(resolveIndex(indexName), 0);
        final var indexService = indicesService.indexServiceSafe(shardId.getIndex());
        final var indexShard = indexService.getShard(shardId.id());
        final var indexEngine = (IndexEngine) indexShard.getEngineOrNull();
        var map = indexEngine.getLiveVersionMap();

        assertFalse(isUnsafeForGets(map));

        String docId = "doc-1";
        // index 1 doc with doc-id. This should enforce safe access mode
        client().prepareIndex(indexName).setId(docId).setSource("f_init", 0).get();
        assertTrue(isSafeAccessRequired(map));
        assertNotNull(get(map, docId));

        var stopThreads = new AtomicBoolean(false);

        final Thread refreshThread = new Thread(() -> {
            while (stopThreads.get() == false) {
                // trigger an internal refresh. We want this to cause safe -> unsafe transition in the middle of indexing
                indexEngine.refresh("VERSION_CONFLICT_TEST");
            }
        }, "RefreshThread");
        refreshThread.start();

        // 30 is usually enough to hit the bug. But the bug is fixed, so we don't unnecessarily try more.
        final int updates = 30;
        final List<Integer> acked = new ArrayList<>();
        final List<String> failures = new ArrayList<>();
        try {
            for (int i = 0; i < updates; ++i) {
                var response = client().prepareBulk().add(client().prepareUpdate(indexName, docId).setDoc("f" + i, i)).get();
                if (response.hasFailures()) {
                    failures.add("update " + i + ": " + response.buildFailureMessage());
                } else {
                    acked.add(i);
                }
            }
        } finally {
            stopThreads.set(true);
            refreshThread.join();
        }

        indicesAdmin().prepareFlush(indexName).setForce(true).get();
        indicesAdmin().prepareRefresh(indexName).get();
        final List<Integer> lost = new ArrayList<>();
        assertResponse(client().prepareSearch(indexName), r -> {
            assertThat(r.getHits().getHits().length, equalTo(1));
            var source = r.getHits().getHits()[0].getSourceAsMap();
            // The last acked update must be visible, so missing earlier fields cannot be explained by a stale read.
            if (acked.isEmpty() == false) {
                assertTrue("last acked update missing: " + source.keySet(), source.containsKey("f" + acked.get(acked.size() - 1)));
            }
            for (int i : acked) {
                if (source.containsKey("f" + i) == false) {
                    lost.add(i);
                }
            }
        });
        assertThat("failures: " + failures + ", lost acked updates: " + lost, failures.size() + lost.size(), equalTo(0));
    }

    private LiveVersionMap2 getLiveVersionMap(String indexNodeName, String indexName, int shardId) {
        var indicesService = internalCluster().getInstance(IndicesService.class, indexNodeName);
        var indexService = indicesService.indexServiceSafe(resolveIndex(indexName));
        var indexShard = indexService.getShard(shardId);
        assertThat(indexShard.getEngineOrNull(), instanceOf(IndexEngine.class));
        var indexEngine = ((IndexEngine) indexShard.getEngineOrNull());
        return indexEngine.getLiveVersionMap();
    }
}
