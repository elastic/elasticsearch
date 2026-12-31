/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.action.search;

import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.ScrollQueryFetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchRequest;
import org.elasticsearch.search.internal.InternalScrollSearchRequest;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.ScrollQuerySearchResult;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.Transport;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;

public class SearchScrollAsyncActionTests extends ESTestCase {

    public void testSendRequestsToNodes() throws InterruptedException {

        ParsedScrollId scrollId = getParsedScrollId(
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId(UUIDs.randomBase64UUID(), 1)),
            new SearchContextIdForNode(null, "node2", new ShardSearchContextId(UUIDs.randomBase64UUID(), 2)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId(UUIDs.randomBase64UUID(), 17)),
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId(UUIDs.randomBase64UUID(), 0)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId(UUIDs.randomBase64UUID(), 0))
        );
        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("node1"))
            .add(DiscoveryNodeUtils.create("node2"))
            .add(DiscoveryNodeUtils.create("node3"))
            .build();

        AtomicArray<SearchAsyncActionTests.TestSearchPhaseResult> results = new AtomicArray<>(scrollId.getContext().length);
        SearchScrollRequest request = new SearchScrollRequest();
        request.scroll(TimeValue.timeValueMinutes(1));
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger movedCounter = new AtomicInteger(0);
        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            dummyListener(),
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                new Thread(() -> {
                    SearchAsyncActionTests.TestSearchPhaseResult testSearchPhaseResult = new SearchAsyncActionTests.TestSearchPhaseResult(
                        internalRequest.contextId(),
                        connection.getNode()
                    );
                    testSearchPhaseResult.setSearchShardTarget(
                        new SearchShardTarget(connection.getNode().getId(), new ShardId("test", "_na_", 1), null)
                    );
                    searchActionListener.onResponse(testSearchPhaseResult);
                }).start();
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                assertEquals(1, movedCounter.incrementAndGet());
                return new SearchPhase("test") {
                    @Override
                    protected void run() {
                        latch.countDown();
                    }
                };
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                results.setOnce(shardId, result);
            }
        };

        action.run();
        latch.await();
        List<ShardSearchFailure> shardSearchFailures = action.buildShardFailures();
        assertEquals(0, shardSearchFailures.size());
        SearchContextIdForNode[] context = scrollId.getContext();
        for (int i = 0; i < results.length(); i++) {
            assertNotNull(results.get(i));
            assertEquals(context[i].getSearchContextId(), results.get(i).getContextId());
            assertEquals(context[i].getNode(), results.get(i).node.getId());
        }
    }

    public void testFailNextPhase() throws InterruptedException {

        ParsedScrollId scrollId = getParsedScrollId(
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 1)),
            new SearchContextIdForNode(null, "node2", new ShardSearchContextId("a", 2)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("b", 17)),
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("c", 0)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("d", 0))
        );
        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("node1"))
            .add(DiscoveryNodeUtils.create("node2"))
            .add(DiscoveryNodeUtils.create("node3"))
            .build();

        AtomicArray<SearchAsyncActionTests.TestSearchPhaseResult> results = new AtomicArray<>(scrollId.getContext().length);
        SearchScrollRequest request = new SearchScrollRequest();
        request.scroll(TimeValue.timeValueMinutes(1));
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger movedCounter = new AtomicInteger(0);
        ActionListener<SearchResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse o) {
                try {
                    fail("got a result");
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    assertTrue(e instanceof SearchPhaseExecutionException);
                    SearchPhaseExecutionException ex = (SearchPhaseExecutionException) e;
                    assertEquals("BOOM", ex.getCause().getMessage());
                    assertEquals("TEST_PHASE", ex.getPhaseName());
                    assertEquals("Phase failed", ex.getMessage());
                } finally {
                    latch.countDown();
                }
            }
        };
        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            listener,
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                new Thread(() -> {
                    SearchAsyncActionTests.TestSearchPhaseResult testSearchPhaseResult = new SearchAsyncActionTests.TestSearchPhaseResult(
                        internalRequest.contextId(),
                        connection.getNode()
                    );
                    testSearchPhaseResult.setSearchShardTarget(
                        new SearchShardTarget(connection.getNode().getId(), new ShardId("test", "_na_", 1), null)
                    );
                    searchActionListener.onResponse(testSearchPhaseResult);
                }).start();
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                assertEquals(1, movedCounter.incrementAndGet());
                return new SearchPhase("TEST_PHASE") {
                    @Override
                    protected void run() {
                        throw new IllegalArgumentException("BOOM");
                    }
                };
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                results.setOnce(shardId, result);
            }
        };

        action.run();
        latch.await();
        List<ShardSearchFailure> shardSearchFailures = action.buildShardFailures();
        assertEquals(0, shardSearchFailures.size());
        SearchContextIdForNode[] context = scrollId.getContext();
        for (int i = 0; i < results.length(); i++) {
            assertNotNull(results.get(i));
            assertEquals(context[i].getSearchContextId(), results.get(i).getContextId());
            assertEquals(context[i].getNode(), results.get(i).node.getId());
        }
    }

    public void testNodeNotAvailable() throws InterruptedException {
        ParsedScrollId scrollId = getParsedScrollId(
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 1)),
            new SearchContextIdForNode(null, "node2", new ShardSearchContextId("", 2)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 17)),
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 0)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 0))
        );
        // node2 is not available
        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("node1"))
            .add(DiscoveryNodeUtils.create("node3"))
            .build();

        AtomicArray<SearchAsyncActionTests.TestSearchPhaseResult> results = new AtomicArray<>(scrollId.getContext().length);
        SearchScrollRequest request = new SearchScrollRequest();
        request.scroll(TimeValue.timeValueMinutes(1));
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger movedCounter = new AtomicInteger(0);
        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            dummyListener(),
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                try {
                    assertNotEquals("node2 is not available", "node2", connection.getNode().getId());
                } catch (NullPointerException e) {
                    logger.warn(e);
                }
                new Thread(() -> {
                    SearchAsyncActionTests.TestSearchPhaseResult testSearchPhaseResult = new SearchAsyncActionTests.TestSearchPhaseResult(
                        internalRequest.contextId(),
                        connection.getNode()
                    );
                    testSearchPhaseResult.setSearchShardTarget(
                        new SearchShardTarget(connection.getNode().getId(), new ShardId("test", "_na_", 1), null)
                    );
                    searchActionListener.onResponse(testSearchPhaseResult);
                }).start();
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                assertEquals(1, movedCounter.incrementAndGet());
                return new SearchPhase("test") {
                    @Override
                    protected void run() {
                        latch.countDown();
                    }
                };
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                results.setOnce(shardId, result);
            }
        };

        action.run();
        latch.await();
        List<ShardSearchFailure> shardSearchFailures = action.buildShardFailures();
        assertEquals(1, shardSearchFailures.size());
        assertThat(
            shardSearchFailures.getFirst().reason(),
            startsWith("org.elasticsearch.action.search.SearchContextMissingNodesException")
        );

        SearchContextIdForNode[] context = scrollId.getContext();
        for (int i = 0; i < results.length(); i++) {
            if (context[i].getNode().equals("node2")) {
                assertNull(results.get(i));
            } else {
                assertNotNull(results.get(i));
                assertEquals(context[i].getSearchContextId(), results.get(i).getContextId());
                assertEquals(context[i].getNode(), results.get(i).node.getId());
            }
        }
    }

    public void testAllNodesUnavailableReturns404() throws InterruptedException {
        ParsedScrollId scrollId = getParsedScrollId(
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 1)),
            new SearchContextIdForNode(null, "node2", new ShardSearchContextId("", 2)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 17))
        );

        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("node4"))
            .add(DiscoveryNodeUtils.create("node5"))
            .build();

        SearchScrollRequest request = new SearchScrollRequest();
        request.scroll(TimeValue.timeValueMinutes(1));

        CountDownLatch latch = new CountDownLatch(1);
        ActionListener<SearchResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse o) {
                try {
                    fail("Expected failure but got success");
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    assertTrue(
                        "Expected SearchContextMissingNodesException but got: " + e.getClass().getName(),
                        e instanceof SearchContextMissingNodesException
                    );
                    SearchContextMissingNodesException ex = (SearchContextMissingNodesException) e;
                    assertEquals(RestStatus.NOT_FOUND, ex.status());
                    assertEquals(SearchContextMissingNodesException.ContextType.SCROLL, ex.getContextType());
                    assertEquals(Set.of("node3", "node2", "node1"), ex.getMissingNodeIds());
                } finally {
                    latch.countDown();
                }
            }
        };

        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            listener,
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                new Thread(() -> {
                    SearchAsyncActionTests.TestSearchPhaseResult testSearchPhaseResult = new SearchAsyncActionTests.TestSearchPhaseResult(
                        internalRequest.contextId(),
                        connection.getNode()
                    );
                    testSearchPhaseResult.setSearchShardTarget(
                        new SearchShardTarget(connection.getNode().getId(), new ShardId("test", "_na_", 1), null)
                    );
                    searchActionListener.onResponse(testSearchPhaseResult);
                }).start();
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                fail("Should not move to next phase when all shards fail");
                return null;
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                fail("Should not have results when all nodes are unavailable");
            }
        };

        action.run();
        latch.await();
    }

    public void testSearchContextMissingNodesExceptionMetadata() throws InterruptedException {
        String expectedScrollId = "test-scroll-id-12345";
        ParsedScrollId scrollId = new ParsedScrollId(
            expectedScrollId,
            new SearchContextIdForNode[] { new SearchContextIdForNode(null, "missing-node", new ShardSearchContextId("", 1)) }
        );

        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("other-node")).build();

        SearchScrollRequest request = new SearchScrollRequest(expectedScrollId);
        request.scroll(TimeValue.timeValueMinutes(1));
        CountDownLatch latch = new CountDownLatch(1);

        ActionListener<SearchResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse o) {
                try {
                    fail("Expected failure");
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    assertTrue(
                        "Expected SearchContextMissingNodesException but got: " + e.getClass().getName(),
                        e instanceof SearchContextMissingNodesException
                    );
                    SearchContextMissingNodesException ex = (SearchContextMissingNodesException) e;
                    assertEquals(RestStatus.NOT_FOUND, ex.status());
                    assertEquals(SearchContextMissingNodesException.ContextType.SCROLL, ex.getContextType());
                    assertTrue(ex.getMissingNodeIds().contains("missing-node"));
                } finally {
                    latch.countDown();
                }
            }
        };

        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            listener,
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                fail("Should not execute when node is unavailable");
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                fail("Should not move to next phase");
                return null;
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                fail("Should not have results");
            }
        };

        action.run();
        latch.await();
    }

    public void testShardFailures() throws InterruptedException {
        ParsedScrollId scrollId = getParsedScrollId(
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 1)),
            new SearchContextIdForNode(null, "node2", new ShardSearchContextId("", 2)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 17)),
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 0)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 0))
        );
        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("node1"))
            .add(DiscoveryNodeUtils.create("node2"))
            .add(DiscoveryNodeUtils.create("node3"))
            .build();

        AtomicArray<SearchAsyncActionTests.TestSearchPhaseResult> results = new AtomicArray<>(scrollId.getContext().length);
        SearchScrollRequest request = new SearchScrollRequest();
        request.scroll(TimeValue.timeValueMinutes(1));
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger movedCounter = new AtomicInteger(0);
        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            dummyListener(),
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                new Thread(() -> {
                    if (internalRequest.contextId().getId() == 17) {
                        searchActionListener.onFailure(new IllegalArgumentException("BOOM on shard"));
                    } else {
                        SearchAsyncActionTests.TestSearchPhaseResult testSearchPhaseResult =
                            new SearchAsyncActionTests.TestSearchPhaseResult(internalRequest.contextId(), connection.getNode());
                        testSearchPhaseResult.setSearchShardTarget(
                            new SearchShardTarget(connection.getNode().getId(), new ShardId("test", "_na_", 1), null)
                        );
                        searchActionListener.onResponse(testSearchPhaseResult);
                    }
                }).start();
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                assertEquals(1, movedCounter.incrementAndGet());
                return new SearchPhase("test") {
                    @Override
                    protected void run() {
                        latch.countDown();
                    }
                };
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                results.setOnce(shardId, result);
            }
        };

        action.run();
        latch.await();
        List<ShardSearchFailure> shardSearchFailures = action.buildShardFailures();
        assertEquals(1, shardSearchFailures.size());
        assertThat(shardSearchFailures.getFirst().reason(), containsString("IllegalArgumentException: BOOM on shard"));

        SearchContextIdForNode[] context = scrollId.getContext();
        for (int i = 0; i < results.length(); i++) {
            if (context[i].getSearchContextId().getId() == 17) {
                assertNull(results.get(i));
            } else {
                assertNotNull(results.get(i));
                assertEquals(context[i].getSearchContextId(), results.get(i).getContextId());
                assertEquals(context[i].getNode(), results.get(i).node.getId());
            }
        }
    }

    public void testAllShardsFailed() throws InterruptedException {
        ParsedScrollId scrollId = getParsedScrollId(
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 1)),
            new SearchContextIdForNode(null, "node2", new ShardSearchContextId("", 2)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 17)),
            new SearchContextIdForNode(null, "node1", new ShardSearchContextId("", 0)),
            new SearchContextIdForNode(null, "node3", new ShardSearchContextId("", 0))
        );
        DiscoveryNodes discoveryNodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("node1"))
            .add(DiscoveryNodeUtils.create("node2"))
            .add(DiscoveryNodeUtils.create("node3"))
            .build();

        AtomicArray<SearchAsyncActionTests.TestSearchPhaseResult> results = new AtomicArray<>(scrollId.getContext().length);
        SearchScrollRequest request = new SearchScrollRequest();
        request.scroll(TimeValue.timeValueMinutes(1));
        CountDownLatch latch = new CountDownLatch(1);
        ActionListener<SearchResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse o) {
                try {
                    fail("got a result");
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    assertTrue(e instanceof SearchPhaseExecutionException);
                    SearchPhaseExecutionException ex = (SearchPhaseExecutionException) e;
                    assertEquals("BOOM on shard", ex.getCause().getMessage());
                    assertEquals("query", ex.getPhaseName());
                    assertEquals("all shards failed", ex.getMessage());
                } finally {
                    latch.countDown();
                }
            }
        };
        SearchScrollAsyncAction<SearchAsyncActionTests.TestSearchPhaseResult> action = new SearchScrollAsyncAction<>(
            scrollId,
            logger,
            discoveryNodes,
            listener,
            request,
            null
        ) {
            @Override
            protected void executeInitialPhase(
                Transport.Connection connection,
                InternalScrollSearchRequest internalRequest,
                ActionListener<SearchAsyncActionTests.TestSearchPhaseResult> searchActionListener
            ) {
                new Thread(() -> searchActionListener.onFailure(new IllegalArgumentException("BOOM on shard"))).start();
            }

            @Override
            protected Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            protected SearchPhase moveToNextPhase(BiFunction<String, String, DiscoveryNode> clusterNodeLookup) {
                fail("don't move all shards failed");
                return null;
            }

            @Override
            protected void onFirstPhaseResult(int shardId, SearchAsyncActionTests.TestSearchPhaseResult result) {
                results.setOnce(shardId, result);
            }
        };

        action.run();
        latch.await();
        SearchContextIdForNode[] context = scrollId.getContext();

        List<ShardSearchFailure> shardSearchFailures = action.buildShardFailures();
        assertEquals(context.length, shardSearchFailures.size());
        assertThat(shardSearchFailures.getFirst().reason(), containsString("IllegalArgumentException: BOOM on shard"));

        for (int i = 0; i < results.length(); i++) {
            assertNull(results.get(i));
        }
    }

    /**
     * A node that leaves between the query and fetch phases of a scroll makes {@code getConnection} throw while the fetch phase is
     * still sending requests. Fetch results that already arrived for other shards must still be released.
     */
    public void testQueryThenFetchReleasesFetchResultsWhenConnectionFailsDuringFetchPhase() throws Exception {
        final DiscoveryNode node1 = DiscoveryNodeUtils.create("node1");
        final DiscoveryNode node2 = DiscoveryNodeUtils.create("node2");
        // The fetch phase visits shards in order, so node1's fetch completes before node2's connection fails
        final ParsedScrollId scrollId = new ParsedScrollId(
            "test",
            new SearchContextIdForNode[] {
                new SearchContextIdForNode(null, "node1", new ShardSearchContextId(UUIDs.randomBase64UUID(), 1)),
                new SearchContextIdForNode(null, "node2", new ShardSearchContextId(UUIDs.randomBase64UUID(), 2)) }
        );
        final AtomicBoolean fetchStarted = new AtomicBoolean();
        final List<FetchSearchResult> fetchResults = new CopyOnWriteArrayList<>();
        final SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                if (fetchStarted.get() && node.equals(node2)) {
                    throw new NodeNotConnectedException(node, "simulated disconnect");
                }
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            public void sendExecuteScrollQuery(
                Transport.Connection connection,
                InternalScrollSearchRequest request,
                SearchTask task,
                ActionListener<ScrollQuerySearchResult> listener
            ) {
                final DiscoveryNode node = connection.getNode();
                final SearchShardTarget target = new SearchShardTarget(
                    node.getId(),
                    new ShardId("test", "_na_", node.equals(node1) ? 0 : 1),
                    null
                );
                final QuerySearchResult queryResult = new QuerySearchResult(request.contextId(), target, null);
                try {
                    queryResult.topDocs(
                        new TopDocsAndMaxScore(
                            new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(42, 1.0F) }),
                            1.0F
                        ),
                        new DocValueFormat[0]
                    );
                    queryResult.size(10);
                    final ScrollQuerySearchResult result = new ScrollQuerySearchResult(queryResult, target);
                    try {
                        listener.onResponse(result);
                    } finally {
                        result.decRef();
                    }
                } finally {
                    queryResult.decRef();
                }
            }

            @Override
            public void sendExecuteFetchScroll(
                Transport.Connection connection,
                ShardFetchRequest request,
                SearchTask task,
                ActionListener<FetchSearchResult> listener
            ) {
                fetchStarted.set(true);
                final FetchSearchResult fetchResult = new FetchSearchResult(
                    request.contextId(),
                    new SearchShardTarget(connection.getNode().getId(), new ShardId("test", "_na_", 0), null)
                );
                fetchResult.shardResult(
                    new SearchHits(new SearchHit[] { new SearchHit(42) }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0F),
                    null
                );
                fetchResults.add(fetchResult);
                try {
                    listener.onResponse(fetchResult);
                } finally {
                    // as the transport layer does once the response handler returns
                    fetchResult.decRef();
                }
            }
        };

        final ThreadPool threadPool = new TestThreadPool(getTestName());
        try (ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool)) {
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state())
                    .nodes(DiscoveryNodes.builder(clusterService.state().nodes()).add(node1).add(node2))
            );
            final SearchScrollRequest request = new SearchScrollRequest();
            request.scroll(TimeValue.timeValueMinutes(1));
            final PlainActionFuture<int[]> future = new PlainActionFuture<>();
            new SearchScrollQueryThenFetchAsyncAction(
                logger,
                clusterService,
                searchTransportService,
                request,
                new SearchTask(1, "transport", TransportSearchScrollAction.TYPE.name(), () -> "", TaskId.EMPTY_TASK_ID, Map.of()),
                scrollId,
                future.map(response -> new int[] { response.getSuccessfulShards(), response.getFailedShards() })
            ).run();

            assertThat(fetchResults, hasSize(1));
            assertFalse("fetch result of node1 was not released", fetchResults.get(0).hasReferences());
            final int[] shards = future.actionGet(SAFE_AWAIT_TIMEOUT);
            assertEquals(1, shards[0]);
            assertEquals(1, shards[1]);
        } finally {
            terminate(threadPool);
        }
    }

    /** How the fetch phase of {@link #runScroll} answers a request to one of the two nodes. */
    private interface FetchBehaviour {
        void fetch(DiscoveryNode node, ShardFetchRequest request, ActionListener<FetchSearchResult> listener);
    }

    /**
     * Runs a two shard scroll whose query phase succeeds and whose fetch fails on both shards with {@code fetchFailure}. Requests to free a
     * scroll context are not answered but kept in {@code freeRequests}, so that a test can check what waits for them.
     */
    private PlainActionFuture<SearchResponse> runScrollWhereEveryFetchFails(
        Exception fetchFailure,
        ShardSearchContextId context1,
        ShardSearchContextId context2,
        Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests
    ) {
        final PlainActionFuture<SearchResponse> future = new PlainActionFuture<>();
        runScroll((node, request, listener) -> listener.onFailure(fetchFailure), context1, context2, freeRequests, future);
        return future;
    }

    /**
     * Runs a two shard scroll, "node1" and "node2", whose query phase succeeds and whose fetch is answered by {@code fetchBehaviour}.
     * Requests to free a scroll context are not answered but kept in {@code freeRequests}, so that a test can check what waits for them.
     */
    private void runScroll(
        FetchBehaviour fetchBehaviour,
        ShardSearchContextId context1,
        ShardSearchContextId context2,
        Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests,
        ActionListener<SearchResponse> listener
    ) {
        final DiscoveryNode node1 = DiscoveryNodeUtils.create("node1");
        final DiscoveryNode node2 = DiscoveryNodeUtils.create("node2");
        final ParsedScrollId scrollId = new ParsedScrollId(
            "test",
            new SearchContextIdForNode[] {
                new SearchContextIdForNode(null, "node1", context1),
                new SearchContextIdForNode(null, "node2", context2) }
        );
        final SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            public void sendExecuteScrollQuery(
                Transport.Connection connection,
                InternalScrollSearchRequest request,
                SearchTask task,
                ActionListener<ScrollQuerySearchResult> listener
            ) {
                final DiscoveryNode node = connection.getNode();
                final SearchShardTarget target = new SearchShardTarget(
                    node.getId(),
                    new ShardId("test", "_na_", node.equals(node1) ? 0 : 1),
                    null
                );
                final QuerySearchResult queryResult = new QuerySearchResult(request.contextId(), target, null);
                try {
                    queryResult.topDocs(
                        new TopDocsAndMaxScore(
                            new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(42, 1.0F) }),
                            1.0F
                        ),
                        new DocValueFormat[0]
                    );
                    queryResult.size(10);
                    final ScrollQuerySearchResult result = new ScrollQuerySearchResult(queryResult, target);
                    try {
                        listener.onResponse(result);
                    } finally {
                        result.decRef();
                    }
                } finally {
                    queryResult.decRef();
                }
            }

            @Override
            public void sendExecuteFetchScroll(
                Transport.Connection connection,
                ShardFetchRequest request,
                SearchTask task,
                ActionListener<FetchSearchResult> listener
            ) {
                fetchBehaviour.fetch(connection.getNode(), request, listener);
            }

            @Override
            public void sendFreeContext(
                Transport.Connection connection,
                ShardSearchContextId contextId,
                ActionListener<SearchTransportService.SearchFreeContextResponse> listener
            ) {
                freeRequests.put(contextId, listener);
            }
        };

        final ThreadPool threadPool = new TestThreadPool(getTestName());
        try (ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool)) {
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state())
                    .nodes(DiscoveryNodes.builder(clusterService.state().nodes()).add(node1).add(node2))
            );
            final SearchScrollRequest request = new SearchScrollRequest();
            request.scroll(TimeValue.timeValueMinutes(1));
            new SearchScrollQueryThenFetchAsyncAction(
                logger,
                clusterService,
                searchTransportService,
                request,
                new SearchTask(1, "transport", TransportSearchScrollAction.TYPE.name(), () -> "", TaskId.EMPTY_TASK_ID, Map.of()),
                scrollId,
                listener
            ).run();
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * A shard moves its scroll cursor past a page when it starts to fetch it. If the fetch then fails on every shard, for instance because
     * the response trips the request breaker, a retry with the same scroll id would continue after the page and skip it without an error.
     * So the contexts are freed, and the failure is reported only once they are, so that a retry cannot overtake the free.
     */
    public void testAllShardsFailingTheFetchFreesTheScrollContextsBeforeFailing() {
        final ShardSearchContextId context1 = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final ShardSearchContextId context2 = new ShardSearchContextId(UUIDs.randomBase64UUID(), 2);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runScrollWhereEveryFetchFails(
            new CircuitBreakingException("simulated trip", CircuitBreaker.Durability.TRANSIENT),
            context1,
            context2,
            freeRequests
        );

        assertEquals("every scroll context must be freed", Set.of(context1, context2), freeRequests.keySet());
        assertFalse("the failure must wait until the contexts are freed", future.isDone());

        freeRequests.values().forEach(l -> l.onResponse(SearchTransportService.SearchFreeContextResponse.of(true)));

        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
        assertThat(failure.getMessage(), containsString("all shards failed"));
        assertEquals(FetchSearchPhase.NAME, ((SearchPhaseExecutionException) failure).getPhaseName());
    }

    /**
     * The failure is still reported when the nodes fail to free the contexts.
     */
    public void testAllShardsFailingTheFetchStillFailsWhenFreeRequestsFail() {
        final ShardSearchContextId context1 = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final ShardSearchContextId context2 = new ShardSearchContextId(UUIDs.randomBase64UUID(), 2);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runScrollWhereEveryFetchFails(
            new CircuitBreakingException("simulated trip", CircuitBreaker.Durability.TRANSIENT),
            context1,
            context2,
            freeRequests
        );

        freeRequests.values().forEach(l -> l.onFailure(new NodeNotConnectedException(DiscoveryNodeUtils.create("node1"), "gone")));

        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
        assertThat(failure.getMessage(), containsString("all shards failed"));
    }

    /**
     * The search thread pool rejects a fetch before the shard moves its scroll cursor, so a retry with the same scroll id is safe and the
     * shards keep their contexts, as they do for a rejected query. The scroll must not be freed either.
     */
    public void testAllShardsRejectingTheFetchKeepsTheScrollContexts() {
        final ShardSearchContextId context1 = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final ShardSearchContextId context2 = new ShardSearchContextId(UUIDs.randomBase64UUID(), 2);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runScrollWhereEveryFetchFails(
            new EsRejectedExecutionException("search queue is full", false),
            context1,
            context2,
            freeRequests
        );

        assertThat("a rejected fetch left the cursors in place, so nothing is freed", freeRequests.keySet(), empty());
        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
    }

    /**
     * When only some shards fail the fetch, the page of the others is returned and the scroll goes on, so nothing is freed.
     */
    public void testSomeShardsFailingTheFetchKeepsTheScrollContexts() throws Exception {
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<int[]> future = new PlainActionFuture<>();
        runScroll((node, request, listener) -> {
            if (node.getId().equals("node1")) {
                listener.onFailure(new CircuitBreakingException("simulated trip", CircuitBreaker.Durability.TRANSIENT));
                return;
            }
            final FetchSearchResult fetchResult = new FetchSearchResult(
                request.contextId(),
                new SearchShardTarget(node.getId(), new ShardId("test", "_na_", 1), null)
            );
            fetchResult.shardResult(
                new SearchHits(new SearchHit[] { new SearchHit(42) }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0F),
                null
            );
            try {
                listener.onResponse(fetchResult);
            } finally {
                fetchResult.decRef();
            }
        },
            new ShardSearchContextId(UUIDs.randomBase64UUID(), 1),
            new ShardSearchContextId(UUIDs.randomBase64UUID(), 2),
            freeRequests,
            future.map(response -> new int[] { response.getSuccessfulShards(), response.getFailedShards() })
        );

        final int[] shards = future.actionGet(SAFE_AWAIT_TIMEOUT);
        assertEquals(1, shards[0]);
        assertEquals(1, shards[1]);
        assertThat("the scroll goes on, so its contexts must be kept", freeRequests.keySet(), empty());
    }

    /**
     * Runs a one shard scroll, which does the query and the fetch of a page in one request, whose only request fails with
     * {@code failure}. Requests to free a scroll context are not answered but kept in {@code freeRequests}.
     */
    private PlainActionFuture<SearchResponse> runSingleShardScrollWhereTheRequestFails(
        Exception failure,
        ShardSearchContextId context,
        Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests
    ) {
        final DiscoveryNode node = DiscoveryNodeUtils.create("node1");
        final ParsedScrollId scrollId = new ParsedScrollId(
            "test",
            new SearchContextIdForNode[] { new SearchContextIdForNode(null, "node1", context) }
        );
        final SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }

            @Override
            public void sendExecuteScrollFetch(
                Transport.Connection connection,
                InternalScrollSearchRequest request,
                SearchTask task,
                ActionListener<ScrollQueryFetchSearchResult> listener
            ) {
                listener.onFailure(failure);
            }

            @Override
            public void sendFreeContext(
                Transport.Connection connection,
                ShardSearchContextId contextId,
                ActionListener<SearchTransportService.SearchFreeContextResponse> listener
            ) {
                freeRequests.put(contextId, listener);
            }
        };

        final ThreadPool threadPool = new TestThreadPool(getTestName());
        try (ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool)) {
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state()).nodes(DiscoveryNodes.builder(clusterService.state().nodes()).add(node))
            );
            final SearchScrollRequest request = new SearchScrollRequest();
            request.scroll(TimeValue.timeValueMinutes(1));
            final PlainActionFuture<SearchResponse> future = new PlainActionFuture<>();
            new SearchScrollQueryAndFetchAsyncAction(
                logger,
                clusterService,
                searchTransportService,
                request,
                new SearchTask(1, "transport", TransportSearchScrollAction.TYPE.name(), () -> "", TaskId.EMPTY_TASK_ID, Map.of()),
                scrollId,
                future
            ).run();
            return future;
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * A one shard scroll queries and fetches a page in a single request, and the shard moves its scroll cursor past the page when it
     * starts to fetch it. If the response then trips a circuit breaker, for instance on a cross-cluster gateway, a retry with the same
     * scroll id would continue after the page and skip it without an error, as for a failed fetch of a scroll over several shards. So the
     * context must be freed, and the failure reported only once it is, so that a retry cannot overtake the free.
     */
    public void testSingleShardScrollTrippingTheBreakerFreesTheScrollContextBeforeFailing() {
        final ShardSearchContextId context = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runSingleShardScrollWhereTheRequestFails(
            new CircuitBreakingException("simulated trip", CircuitBreaker.Durability.TRANSIENT),
            context,
            freeRequests
        );

        assertEquals("the scroll context must be freed", Set.of(context), freeRequests.keySet());
        assertFalse("the failure must wait until the context is freed", future.isDone());

        freeRequests.values().forEach(l -> l.onResponse(SearchTransportService.SearchFreeContextResponse.of(true)));

        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
        assertThat(failure.getMessage(), containsString("all shards failed"));
    }

    /**
     * The search thread pool rejects the request before the shard moves its scroll cursor, so a retry with the same scroll id is safe and
     * the context is kept, as it is for a scroll over several shards.
     */
    public void testSingleShardScrollRejectedKeepsTheScrollContext() {
        final ShardSearchContextId context = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runSingleShardScrollWhereTheRequestFails(
            new EsRejectedExecutionException("search queue is full", false),
            context,
            freeRequests
        );

        assertThat("a rejected request left the cursor in place, so nothing is freed", freeRequests.keySet(), empty());
        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
    }

    /**
     * Only a circuit breaker trip tells that the shard moved its scroll cursor past the page, so a one shard scroll that fails for any
     * other reason, here a node that cannot be reached, keeps its context and a retry with the same scroll id can still succeed.
     */
    public void testSingleShardScrollFailingForAnotherReasonKeepsTheScrollContext() {
        final ShardSearchContextId context = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runSingleShardScrollWhereTheRequestFails(
            new NodeNotConnectedException(DiscoveryNodeUtils.create("node1"), "gone"),
            context,
            freeRequests
        );

        assertThat("the failure says nothing about the cursor, so nothing is freed", freeRequests.keySet(), empty());
        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
    }

    /**
     * A trip on a node that relays the page reaches the coordinator wrapped in a transport exception, and it still frees the context.
     */
    public void testSingleShardScrollTrippingTheBreakerOnARelayFreesTheScrollContext() {
        final ShardSearchContextId context = new ShardSearchContextId(UUIDs.randomBase64UUID(), 1);
        final Map<ShardSearchContextId, ActionListener<SearchTransportService.SearchFreeContextResponse>> freeRequests = Collections
            .synchronizedMap(new HashMap<>());

        final PlainActionFuture<SearchResponse> future = runSingleShardScrollWhereTheRequestFails(
            new RemoteTransportException("relay", new CircuitBreakingException("simulated trip", CircuitBreaker.Durability.TRANSIENT)),
            context,
            freeRequests
        );

        assertEquals("the scroll context must be freed", Set.of(context), freeRequests.keySet());
        freeRequests.values().forEach(l -> l.onResponse(SearchTransportService.SearchFreeContextResponse.of(true)));
        final Exception failure = expectThrows(Exception.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
        assertThat(failure, instanceOf(SearchPhaseExecutionException.class));
    }

    private static ParsedScrollId getParsedScrollId(SearchContextIdForNode... idsForNodes) {
        List<SearchContextIdForNode> searchContextIdForNodes = Arrays.asList(idsForNodes);
        Collections.shuffle(searchContextIdForNodes, random());
        return new ParsedScrollId("test", searchContextIdForNodes.toArray(new SearchContextIdForNode[0]));
    }

    private ActionListener<SearchResponse> dummyListener() {
        return ActionTestUtils.assertNoFailureListener(response -> fail("dummy"));
    }
}
