/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.admin.indices.refresh.TransportUnpromotableShardRefreshAction;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;

import java.util.concurrent.CountDownLatch;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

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
}
