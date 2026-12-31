/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.refresh.TransportUnpromotableShardRefreshAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.action.shard.FailedShardEntry;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.node.ShutdownPrepareService;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class RefreshDuringPrimaryRelocationIT extends AbstractStatelessPluginIntegTestCase {
    private static final String UNPROMOTABLE_REFRESH_ACTION = TransportUnpromotableShardRefreshAction.NAME + "[u]";

    public void testPendingRefreshDoesNotBlockPrimaryRelocation() {
        startMasterOnlyNode();
        final var sourceNode = startIndexNode();
        final var searchNode = startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        final int numDocs = randomIntBetween(1, 10);
        indexDocs(indexName, numDocs);

        final var refreshReachedSearchNode = new CountDownLatch(1);
        final var releaseRefresh = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(UNPROMOTABLE_REFRESH_ACTION, (handler, request, channel, task) -> {
                refreshReachedSearchNode.countDown();
                safeAwait(releaseRefresh);
                handler.messageReceived(request, channel, task);
            });
        final var refreshFuture = indicesAdmin().prepareRefresh(indexName).execute();
        safeAwait(refreshReachedSearchNode);

        final var targetNode = startIndexNode();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);
        ensureGreen(indexName);
        assertThat(findIndexShard(indexName).routingEntry().currentNodeId(), equalTo(getNodeId(targetNode)));
        assertFalse(refreshFuture.isDone());

        releaseRefresh.countDown();
        final var refreshResponse = safeGet(refreshFuture);
        assertNoFailures(refreshResponse);
        assertThat(refreshResponse.getSuccessfulShards(), equalTo(1));
        assertThat(refreshResponse.getFailedShards(), equalTo(0));
        assertHitCount(prepareSearch(indexName).setTrackTotalHits(true), numDocs);
    }

    public void testSearchShardRefreshFailureAfterPrimaryRelocation() {
        startMasterOnlyNode();
        final var sourceNode = startIndexNode();
        final var searchNode = startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        indexDocs(indexName, randomIntBetween(1, 10));

        final var refreshReachedSearchNode = new CountDownLatch(1);
        final var releaseRefresh = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(UNPROMOTABLE_REFRESH_ACTION, (handler, request, channel, task) -> {
                refreshReachedSearchNode.countDown();
                safeAwait(releaseRefresh);
                channel.sendResponse(new ElasticsearchException("simulated search shard failure"));
            });
        final var refreshFuture = indicesAdmin().prepareRefresh(indexName).execute();
        safeAwait(refreshReachedSearchNode);

        final var targetNode = startIndexNode();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);
        ensureGreen(indexName);
        assertThat(findIndexShard(indexName).routingEntry().currentNodeId(), equalTo(getNodeId(targetNode)));
        assertFalse(refreshFuture.isDone());

        releaseRefresh.countDown();
        final var refreshResponse = safeGet(refreshFuture);
        assertThat(refreshResponse.getSuccessfulShards(), equalTo(1));
        assertThat(refreshResponse.getFailedShards(), equalTo(1));
        assertThat(refreshResponse.getShardFailures().getFirst().reason(), containsString("simulated search shard failure"));
    }

    public void testWriteWithPendingRefreshDoesNotBlockPrimaryRelocation() {
        startMasterOnlyNode();
        final var sourceNode = startIndexNode();
        final var searchNode = startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        final var refreshReachedSearchNode = new CountDownLatch(1);
        final var releaseRefresh = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(UNPROMOTABLE_REFRESH_ACTION, (handler, request, channel, task) -> {
                refreshReachedSearchNode.countDown();
                safeAwait(releaseRefresh);
                handler.messageReceived(request, channel, task);
            });
        final var refreshPolicy = randomFrom(WriteRequest.RefreshPolicy.IMMEDIATE, WriteRequest.RefreshPolicy.WAIT_UNTIL);
        final var bulkFuture = client().prepareBulk()
            .add(client().prepareIndex(indexName).setSource("field", "value"))
            .setRefreshPolicy(refreshPolicy)
            .execute();
        safeAwait(refreshReachedSearchNode);

        final var targetNode = startIndexNode();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);
        ensureGreen(indexName);
        assertThat(findIndexShard(indexName).routingEntry().currentNodeId(), equalTo(getNodeId(targetNode)));
        assertFalse(bulkFuture.isDone());

        releaseRefresh.countDown();
        final var bulkResponse = safeGet(bulkFuture);
        assertNoFailures(bulkResponse);
        assertThat(
            bulkResponse.getItems()[0].getResponse().forcedRefresh(),
            equalTo(refreshPolicy == WriteRequest.RefreshPolicy.IMMEDIATE)
        );
        assertHitCount(prepareSearch(indexName).setTrackTotalHits(true), 1);
    }

    public void testWriteWithSearchShardRefreshFailureAfterPrimaryRelocation() throws Exception {
        startMasterOnlyNode();
        final var sourceNode = startIndexNode();
        final var searchNode = startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        final var refreshReachedSearchNode = new CountDownLatch(1);
        final var releaseRefresh = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(UNPROMOTABLE_REFRESH_ACTION, (handler, request, channel, task) -> {
                refreshReachedSearchNode.countDown();
                safeAwait(releaseRefresh);
                channel.sendResponse(new ElasticsearchException("simulated search shard failure"));
            });
        final var bulkFuture = client().prepareBulk()
            .add(client().prepareIndex(indexName).setSource("field", "value"))
            .setRefreshPolicy(randomFrom(WriteRequest.RefreshPolicy.IMMEDIATE, WriteRequest.RefreshPolicy.WAIT_UNTIL))
            .execute();
        safeAwait(refreshReachedSearchNode);

        final var targetNode = startIndexNode();
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);
        ensureGreen(indexName);
        assertThat(findIndexShard(indexName).routingEntry().currentNodeId(), equalTo(getNodeId(targetNode)));
        assertFalse(bulkFuture.isDone());
        final var searchShardAllocationId = findSearchShard(indexName).routingEntry().allocationId().getId();
        final var sourceFailedSearchShard = new CountDownLatch(1);
        MockTransportService.getInstance(sourceNode).addSendBehavior((connection, requestId, action, request, options) -> {
            if (ShardStateAction.SHARD_FAILED_ACTION_NAME.equals(action)
                && request instanceof FailedShardEntry entry
                && entry.getAllocationId().equals(searchShardAllocationId)) {
                sourceFailedSearchShard.countDown();
            }
            connection.sendRequest(requestId, action, request, options);
        });

        releaseRefresh.countDown();
        assertNoFailures(safeGet(bulkFuture));
        safeAwait(sourceFailedSearchShard);
        // the source node failed the search shard, which is then recovered as a new allocation
        assertBusy(
            () -> assertThat(findSearchShard(indexName).routingEntry().allocationId().getId(), not(equalTo(searchShardAllocationId)))
        );
        ensureGreen(indexName);
    }

    public void testShutdownWaitsForWriteWithPendingRefresh() {
        startMasterOnlyNode();
        final var sourceNode = startIndexNode();
        final var searchNode = startSearchNode();
        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        final var refreshReachedSearchNode = new CountDownLatch(1);
        final var releaseRefresh = new CountDownLatch(1);
        MockTransportService.getInstance(searchNode)
            .addRequestHandlingBehavior(UNPROMOTABLE_REFRESH_ACTION, (handler, request, channel, task) -> {
                refreshReachedSearchNode.countDown();
                safeAwait(releaseRefresh);
                handler.messageReceived(request, channel, task);
            });
        final var bulkFuture = client(searchNode).prepareBulk()
            .add(client(searchNode).prepareIndex(indexName).setId("1").setOpType(DocWriteRequest.OpType.CREATE).setSource("field", "value"))
            .setRefreshPolicy(randomFrom(WriteRequest.RefreshPolicy.IMMEDIATE, WriteRequest.RefreshPolicy.WAIT_UNTIL))
            .execute();
        safeAwait(refreshReachedSearchNode);

        final var shutdownFuture = new PlainActionFuture<Void>();
        try {
            final var targetNode = startIndexNode();
            updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNode), indexName);
            ensureGreen(indexName);
            assertThat(findIndexShard(indexName).routingEntry().currentNodeId(), equalTo(getNodeId(targetNode)));

            // shut down the source node like on a `SIGTERM`
            final var shutdownPrepareService = internalCluster().getInstance(ShutdownPrepareService.class, sourceNode);
            new Thread(() -> ActionListener.run(shutdownFuture, l -> {
                shutdownPrepareService.prepareForShutdown();
                l.onResponse(null);
            }), "prepare-for-shutdown-" + sourceNode).start();

            // the bulk is still waiting for the search shard, so the shutdown must not complete
            expectThrows(TimeoutException.class, () -> shutdownFuture.get(1, TimeUnit.SECONDS));
            assertFalse(bulkFuture.isDone());
        } finally {
            releaseRefresh.countDown();
        }
        assertNoFailures(safeGet(bulkFuture));
        safeGet(shutdownFuture);
    }
}
