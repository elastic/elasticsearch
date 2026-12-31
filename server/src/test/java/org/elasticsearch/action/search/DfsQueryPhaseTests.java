/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.action.search;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.tests.store.MockDirectoryWrapper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.builder.SubSearchSourceBuilder;
import org.elasticsearch.search.dfs.AggregatedDfs;
import org.elasticsearch.search.dfs.DfsKnnResults;
import org.elasticsearch.search.dfs.DfsSearchResult;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.vectors.KnnScoreDocQueryBuilder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalAggregationTestCase;
import org.elasticsearch.transport.Transport;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class DfsQueryPhaseTests extends ESTestCase {

    private static DfsSearchResult newSearchResult(int shardIndex, ShardSearchContextId contextId, SearchShardTarget target) {
        DfsSearchResult result = new DfsSearchResult(
            contextId,
            target,
            new ShardSearchRequest(target.getShardId(), System.currentTimeMillis(), AliasFilter.EMPTY)
        );
        result.setShardIndex(shardIndex);
        return result;
    }

    public void testDfsWith2Shards() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);

        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                if (request.contextId().getId() == 1) {
                    QuerySearchResult queryResult = new QuerySearchResult(
                        new ShardSearchContextId("", 123),
                        new SearchShardTarget("node1", new ShardId("test", "na", 0), null),
                        null
                    );
                    try {
                        queryResult.topDocs(
                            new TopDocsAndMaxScore(
                                new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(42, 1.0F) }),
                                2.0F
                            ),
                            new DocValueFormat[0]
                        );
                        queryResult.size(2); // the size of the result set
                        listener.onResponse(queryResult);
                    } finally {
                        queryResult.decRef();
                    }
                } else if (request.contextId().getId() == 2) {
                    QuerySearchResult queryResult = new QuerySearchResult(
                        new ShardSearchContextId("", 123),
                        new SearchShardTarget("node2", new ShardId("test", "na", 0), null),
                        null
                    );
                    try {
                        queryResult.topDocs(
                            new TopDocsAndMaxScore(
                                new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(84, 2.0F) }),
                                2.0F
                            ),
                            new DocValueFormat[0]
                        );
                        queryResult.size(2); // the size of the result set
                        listener.onResponse(queryResult);
                    } finally {
                        queryResult.decRef();
                    }
                } else {
                    fail("no such request ID: " + request.contextId());
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(2);
        mockSearchPhaseContext.searchTransport = searchTransportService;
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            assertEquals("dfs_query", phase.getName());
            phase.run();
            mockSearchPhaseContext.assertNoFailure();
            assertNotNull(responseRef.get());
            assertNotNull(responseRef.get().get(0));
            assertNull(responseRef.get().get(0).fetchResult());
            assertEquals(1, responseRef.get().get(0).queryResult().topDocs().topDocs.totalHits.value());
            assertEquals(42, responseRef.get().get(0).queryResult().topDocs().topDocs.scoreDocs[0].doc);
            assertNotNull(responseRef.get().get(1));
            assertNull(responseRef.get().get(1).fetchResult());
            assertEquals(1, responseRef.get().get(1).queryResult().topDocs().topDocs.totalHits.value());
            assertEquals(84, responseRef.get().get(1).queryResult().topDocs().topDocs.scoreDocs[0].doc);
            assertTrue(mockSearchPhaseContext.releasedSearchContexts.isEmpty());
            assertEquals(2, mockSearchPhaseContext.numSuccess.get());
            mockSearchPhaseContext.results.close();
        }
    }

    public void testDfsWith1ShardFailed() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);

        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                if (request.contextId().getId() == 1) {
                    QuerySearchResult queryResult = new QuerySearchResult(
                        new ShardSearchContextId("", 123),
                        new SearchShardTarget("node1", new ShardId("test", "na", 0), null),
                        null
                    );
                    try {
                        queryResult.topDocs(
                            new TopDocsAndMaxScore(
                                new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(42, 1.0F) }),
                                2.0F
                            ),
                            new DocValueFormat[0]
                        );
                        queryResult.size(2); // the size of the result set
                        listener.onResponse(queryResult);
                    } finally {
                        queryResult.decRef();
                    }
                } else if (request.contextId().getId() == 2) {
                    listener.onFailure(new MockDirectoryWrapper.FakeIOException());
                } else {
                    fail("no such request ID: " + request.contextId());
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(2);
        mockSearchPhaseContext.searchTransport = searchTransportService;
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            assertEquals("dfs_query", phase.getName());
            phase.run();
            mockSearchPhaseContext.assertNoFailure();
            assertNotNull(responseRef.get());
            assertNotNull(responseRef.get().get(0));
            assertNull(responseRef.get().get(0).fetchResult());
            assertEquals(1, responseRef.get().get(0).queryResult().topDocs().topDocs.totalHits.value());
            assertEquals(42, responseRef.get().get(0).queryResult().topDocs().topDocs.scoreDocs[0].doc);
            assertNull(responseRef.get().get(1));

            assertEquals(1, mockSearchPhaseContext.numSuccess.get());
            assertEquals(1, mockSearchPhaseContext.failures.size());
            assertTrue(mockSearchPhaseContext.failures.get(0).getCause() instanceof MockDirectoryWrapper.FakeIOException);
            assertEquals(1, mockSearchPhaseContext.releasedSearchContexts.size());
            assertTrue(mockSearchPhaseContext.releasedSearchContexts.contains(new ShardSearchContextId("", 2L)));
            assertNull(responseRef.get().get(1));
            mockSearchPhaseContext.results.close();
        }
    }

    public void testShardResponseTripFailsSearch() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);

        AtomicReference<CircuitBreakingException> trip = new AtomicReference<>();
        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                if (request.contextId().getId() == 1) {
                    trip.set(ShardResponseReservationTests.tripWhileArriving(reservation, listener));
                } else if (request.contextId().getId() == 2) {
                    listener.onFailure(new MockDirectoryWrapper.FakeIOException());
                } else {
                    fail("no such request ID: " + request.contextId());
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(
            2,
            new SearchRequest().allowPartialSearchResults(true),
            newLimitedBreaker(ShardResponseReservationTests.TRIPPING_LIMIT)
        );
        mockSearchPhaseContext.searchTransport = searchTransportService;
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            phase.run();
            assertThat(mockSearchPhaseContext.phaseFailure.get(), sameInstance(trip.get()));
            // The shard that failed after the trip is not counted down, so the phase does not move on
            assertThat(mockSearchPhaseContext.failures, empty());
            assertNull("the phase must not finish after a trip", responseRef.get());
            assertThat(
                mockSearchPhaseContext.releasedSearchContexts,
                containsInAnyOrder(new ShardSearchContextId("", 1), new ShardSearchContextId("", 2))
            );
            mockSearchPhaseContext.results.close();
        }
    }

    public void testFailPhaseOnException() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);

        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                if (request.contextId().getId() == 1) {
                    QuerySearchResult queryResult = new QuerySearchResult(
                        new ShardSearchContextId("", 123),
                        new SearchShardTarget("node1", new ShardId("test", "na", 0), null),
                        null
                    );
                    try {
                        queryResult.topDocs(
                            new TopDocsAndMaxScore(
                                new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(42, 1.0F) }),
                                2.0F
                            ),
                            new DocValueFormat[0]
                        );
                        queryResult.size(2); // the size of the result set
                        listener.onResponse(queryResult);
                    } finally {
                        queryResult.decRef();
                    }
                } else if (request.contextId().getId() == 2) {
                    listener.onFailure(new UncheckedIOException(new MockDirectoryWrapper.FakeIOException()));
                } else {
                    fail("no such request ID: " + request.contextId());
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(2);
        mockSearchPhaseContext.searchTransport = searchTransportService;
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            assertEquals("dfs_query", phase.getName());
            phase.run();
            assertThat(mockSearchPhaseContext.failures, hasSize(1));
            assertThat(mockSearchPhaseContext.failures.get(0).getCause(), instanceOf(UncheckedIOException.class));
            assertThat(mockSearchPhaseContext.releasedSearchContexts, hasSize(1)); // phase execution will clean up on the contexts
            mockSearchPhaseContext.results.close();
        }
    }


    public void testMergeKnnResultsRespectsFromPagination() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);
        // each shard delivers 10 candidates while k=1: a merge truncated to k would shrink the
        // universe to a single doc and pages beyond k would come back empty
        List<ScoreDoc> shard0Docs = new ArrayList<>();
        List<ScoreDoc> shard1Docs = new ArrayList<>();
        for (int d = 0; d < 10; d++) {
            shard0Docs.add(new ScoreDoc(d, 1.0f - d / 100f));
            shard1Docs.add(new ScoreDoc(d, 0.9f - d / 100f));
        }
        results.get(0).knnResults(List.of(new DfsKnnResults(null, shard0Docs.toArray(new ScoreDoc[0]))));
        results.get(1).knnResults(List.of(new DfsKnnResults(null, shard1Docs.toArray(new ScoreDoc[0]))));

        int[] universeDocs = new int[1];
        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                SearchSourceBuilder rewritten = request.shardSearchRequest().source();
                for (SubSearchSourceBuilder subSearchSourceBuilder : rewritten.subSearches()) {
                    if (subSearchSourceBuilder.getQueryBuilder() instanceof KnnScoreDocQueryBuilder knnScoreDocQuery) {
                        universeDocs[0] += knnScoreDocQuery.scoreDocs().length;
                    }
                }
                QuerySearchResult queryResult = new QuerySearchResult(
                    request.contextId(),
                    new SearchShardTarget(request.contextId().getId() == 1 ? "node1" : "node2", new ShardId("test", "na", 0), null),
                    null
                );
                try {
                    queryResult.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), 0.0F),
                        new DocValueFormat[0]
                    );
                    queryResult.size(0);
                    listener.onResponse(queryResult);
                } finally {
                    queryResult.decRef();
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(2);
        mockSearchPhaseContext.searchTransport = searchTransportService;
        mockSearchPhaseContext.getRequest()
            .source(
                new SearchSourceBuilder().from(5).size(10).knnSearch(
                    List.of(new KnnSearchBuilder("vector", new float[] { 0.1f, 0.2f }, 10, 100, 10f, null, null))
                )
            );
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            phase.run();
            // from=5 size=10 needs a window of 15 pool docs: the universe keeps 15 of the 20
            // delivered candidates (10 docs from shard0 + top 5 from shard1) instead of truncating to k=10
            assertEquals(15, universeDocs[0]);
            mockSearchPhaseContext.results.close();
        }
    }

    public void testMergeKnnResultsWithoutFromKeepsOfficialUniverse() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);
        List<ScoreDoc> shard0Docs = new ArrayList<>();
        List<ScoreDoc> shard1Docs = new ArrayList<>();
        for (int d = 0; d < 10; d++) {
            shard0Docs.add(new ScoreDoc(d, 1.0f - d / 100f));
            shard1Docs.add(new ScoreDoc(d, 0.9f - d / 100f));
        }
        results.get(0).knnResults(List.of(new DfsKnnResults(null, shard0Docs.toArray(new ScoreDoc[0]))));
        results.get(1).knnResults(List.of(new DfsKnnResults(null, shard1Docs.toArray(new ScoreDoc[0]))));

        int[] universeDocs = new int[1];
        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                SearchSourceBuilder rewritten = request.shardSearchRequest().source();
                for (SubSearchSourceBuilder subSearchSourceBuilder : rewritten.subSearches()) {
                    if (subSearchSourceBuilder.getQueryBuilder() instanceof KnnScoreDocQueryBuilder knnScoreDocQuery) {
                        universeDocs[0] += knnScoreDocQuery.scoreDocs().length;
                    }
                }
                QuerySearchResult queryResult = new QuerySearchResult(
                    request.contextId(),
                    new SearchShardTarget(request.contextId().getId() == 1 ? "node1" : "node2", new ShardId("test", "na", 0), null),
                    null
                );
                try {
                    queryResult.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), 0.0F),
                        new DocValueFormat[0]
                    );
                    queryResult.size(0);
                    listener.onResponse(queryResult);
                } finally {
                    queryResult.decRef();
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(2);
        mockSearchPhaseContext.searchTransport = searchTransportService;
        mockSearchPhaseContext.getRequest()
            .source(
                new SearchSourceBuilder().from(0).size(10).knnSearch(
                    List.of(new KnnSearchBuilder("vector", new float[] { 0.1f, 0.2f }, 10, 100, 10f, null, null))
                )
            );
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            phase.run();
            // from=0 keeps the official semantics: the universe is truncated to k
            assertEquals(10, universeDocs[0]);
            mockSearchPhaseContext.results.close();
        }
    }

    private static DfsQueryPhase makeDfsPhase(
        AtomicArray<DfsSearchResult> results,
        SearchPhaseResults<SearchPhaseResult> consumer,
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext,
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef
    ) {
        int shards = mockSearchPhaseContext.numShards;
        for (int i = 0; i < shards; i++) {
            mockSearchPhaseContext.results.getAtomicArray().set(i, results.get(i));
        }
        return new DfsQueryPhase(consumer, null, mockSearchPhaseContext) {
            @Override
            protected SearchPhase nextPhase(AggregatedDfs dfs) {
                return new SearchPhase("test") {
                    @Override
                    public void run() {
                        responseRef.set(((QueryPhaseResultConsumer) consumer).results);
                    }
                };
            }
        };
    }

    public void testMergeKnnResultsAllShardsTimedOut() throws IOException {
        AtomicArray<DfsSearchResult> results = new AtomicArray<>(2);
        AtomicReference<AtomicArray<SearchPhaseResult>> responseRef = new AtomicReference<>();
        results.set(
            0,
            newSearchResult(0, new ShardSearchContextId("", 1), new SearchShardTarget("node1", new ShardId("test", "na", 0), null))
        );
        results.set(
            1,
            newSearchResult(1, new ShardSearchContextId("", 2), new SearchShardTarget("node2", new ShardId("test", "na", 0), null))
        );
        results.get(0).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(1).termsStatistics(new Term[0], new TermStatistics[0]);
        results.get(0).knnResults(List.of());
        results.get(0).searchTimedOut(true);
        results.get(1).knnResults(List.of());
        results.get(1).searchTimedOut(true);

        SearchTransportService searchTransportService = new SearchTransportService(null, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                QuerySearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                QuerySearchResult queryResult = new QuerySearchResult(
                    request.contextId(),
                    new SearchShardTarget(request.contextId().getId() == 1 ? "node1" : "node2", new ShardId("test", "na", 0), null),
                    null
                );
                try {
                    queryResult.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), 0.0F),
                        new DocValueFormat[0]
                    );
                    queryResult.size(0);
                    listener.onResponse(queryResult);
                } finally {
                    queryResult.decRef();
                }
            }
        };
        SearchPhaseController searchPhaseController = searchPhaseController();
        MockSearchDfsQueryThenFetchAsyncAction mockSearchPhaseContext = new MockSearchDfsQueryThenFetchAsyncAction(2);
        mockSearchPhaseContext.searchTransport = searchTransportService;
        mockSearchPhaseContext.getRequest()
            .source(
                new SearchSourceBuilder().knnSearch(
                    List.of(new KnnSearchBuilder("vector", new float[] { 0.1f, 0.2f }, 10, 100, 10f, null, null))
                )
            );
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = searchPhaseController.newSearchPhaseResults(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                mockSearchPhaseContext.getRequest(),
                results.length(),
                exc -> {}
            )
        ) {
            DfsQueryPhase phase = makeDfsPhase(results, consumer, mockSearchPhaseContext, responseRef);
            phase.run();
            mockSearchPhaseContext.assertNoFailure();
            assertNotNull(responseRef.get());
            assertNotNull(responseRef.get().get(0));
            assertTrue(responseRef.get().get(0).queryResult().searchTimedOut());
            assertNotNull(responseRef.get().get(1));
            assertTrue(responseRef.get().get(1).queryResult().searchTimedOut());
            assertEquals(0, mockSearchPhaseContext.failures.size());
            assertEquals(2, mockSearchPhaseContext.numSuccess.get());
            mockSearchPhaseContext.results.close();
        }
    }

    private SearchPhaseController searchPhaseController() {
        return new SearchPhaseController((task, request) -> InternalAggregationTestCase.emptyReduceContextBuilder());
    }
}
