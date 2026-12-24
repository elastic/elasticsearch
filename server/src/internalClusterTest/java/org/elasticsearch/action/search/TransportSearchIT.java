/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.ScoreMode;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.PeakRecordingCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MockSearchService;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.aggregations.AbstractAggregationBuilder;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.AggregationExecutionContext;
import org.elasticsearch.search.aggregations.Aggregator;
import org.elasticsearch.search.aggregations.AggregatorBase;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.AggregatorFactory;
import org.elasticsearch.search.aggregations.CardinalityUpperBound;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.LeafBucketCollector;
import org.elasticsearch.search.aggregations.bucket.terms.LongTerms;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.ValueType;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.FetchSubPhase;
import org.elasticsearch.search.fetch.FetchSubPhaseProcessor;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.Compression;
import org.elasticsearch.transport.TestTransportChannels;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class TransportSearchIT extends ESIntegTestCase {
    public static class TestPlugin extends Plugin implements SearchPlugin {
        @Override
        public List<AggregationSpec> getAggregations() {
            return Collections.singletonList(
                new AggregationSpec(TestAggregationBuilder.NAME, TestAggregationBuilder::new, TestAggregationBuilder.PARSER)
                    .addResultReader(Max::new)
            );
        }

        @Override
        public List<FetchSubPhase> getFetchSubPhases(FetchPhaseConstructionContext context) {
            /**
             * Set up a fetch sub phase that throws an exception on indices whose name that start with "boom".
             */
            return Collections.singletonList(fetchContext -> new FetchSubPhaseProcessor() {
                @Override
                public void setNextReader(LeafReaderContext readerContext) {}

                @Override
                public StoredFieldsSpec storedFieldsSpec() {
                    return StoredFieldsSpec.NO_REQUIREMENTS;
                }

                @Override
                public void process(FetchSubPhase.HitContext hitContext) {
                    if (fetchContext.getIndexName().startsWith("boom")) {
                        throw new RuntimeException("boom");
                    }
                }
            });
        }
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings)).put("indices.breaker.request.type", "memory").build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(TestPlugin.class, MockTransportService.TestPlugin.class);
    }

    public void testLocalClusterAlias() throws ExecutionException, InterruptedException {
        long nowInMillis = randomLongBetween(0, Long.MAX_VALUE);
        IndexRequest indexRequest = new IndexRequest("test");
        indexRequest.id("1");
        indexRequest.source("field", "value");
        indexRequest.setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL);
        DocWriteResponse indexResponse = client().index(indexRequest).actionGet();
        assertEquals(RestStatus.CREATED, indexResponse.status());
        TaskId parentTaskId = new TaskId("node", randomNonNegativeLong());

        {
            SearchRequest searchRequest = SearchRequest.subSearchRequest(
                parentTaskId,
                new SearchRequest(),
                Strings.EMPTY_ARRAY,
                SearchRequest.DEFAULT_INDICES_OPTIONS,
                "local",
                nowInMillis,
                randomBoolean()
            );
            assertResponse(client().search(searchRequest), searchResponse -> {
                assertEquals(1, searchResponse.getHits().getTotalHits().value());
                SearchHit[] hits = searchResponse.getHits().getHits();
                assertEquals(1, hits.length);
                SearchHit hit = hits[0];
                assertEquals("local", hit.getClusterAlias());
                assertEquals("test", hit.getIndex());
                assertEquals("1", hit.getId());
            });
        }
        {
            SearchRequest searchRequest = SearchRequest.subSearchRequest(
                parentTaskId,
                new SearchRequest(),
                Strings.EMPTY_ARRAY,
                SearchRequest.DEFAULT_INDICES_OPTIONS,
                "",
                nowInMillis,
                randomBoolean()
            );
            assertResponse(client().search(searchRequest), searchResponse -> {
                assertEquals(1, searchResponse.getHits().getTotalHits().value());
                SearchHit[] hits = searchResponse.getHits().getHits();
                assertEquals(1, hits.length);
                SearchHit hit = hits[0];
                assertEquals("", hit.getClusterAlias());
                assertEquals("test", hit.getIndex());
                assertEquals("1", hit.getId());
            });
        }
    }

    public void testAbsoluteStartMillis() throws ExecutionException, InterruptedException {
        TaskId parentTaskId = new TaskId("node", randomNonNegativeLong());
        {
            IndexRequest indexRequest = new IndexRequest("test-1970.01.01");
            indexRequest.id("1");
            indexRequest.source("date", "1970-01-01");
            indexRequest.setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL);
            DocWriteResponse indexResponse = client().index(indexRequest).actionGet();
            assertEquals(RestStatus.CREATED, indexResponse.status());
        }
        {
            IndexRequest indexRequest = new IndexRequest("test-1982.01.01");
            indexRequest.id("1");
            indexRequest.source("date", "1982-01-01");
            indexRequest.setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL);
            DocWriteResponse indexResponse = client().index(indexRequest).actionGet();
            assertEquals(RestStatus.CREATED, indexResponse.status());
        }
        {
            assertHitCount(client().search(new SearchRequest()), 2);
        }
        {
            SearchRequest searchRequest = new SearchRequest("<test-{now/d}>");
            searchRequest.indicesOptions(IndicesOptions.fromOptions(true, true, true, true));
            assertResponse(client().search(searchRequest), searchResponse -> assertEquals(0, searchResponse.getTotalShards()));
        }
        {
            SearchRequest searchRequest = SearchRequest.subSearchRequest(
                parentTaskId,
                new SearchRequest(),
                Strings.EMPTY_ARRAY,
                SearchRequest.DEFAULT_INDICES_OPTIONS,
                "",
                0,
                randomBoolean()
            );
            assertHitCount(client().search(searchRequest), 2);
        }
        {
            SearchRequest searchRequest = SearchRequest.subSearchRequest(
                parentTaskId,
                new SearchRequest(),
                Strings.EMPTY_ARRAY,
                SearchRequest.DEFAULT_INDICES_OPTIONS,
                "",
                0,
                randomBoolean()
            );
            searchRequest.indices("<test-{now/d}>");
            assertResponse(client().search(searchRequest), searchResponse -> {
                assertEquals(1, searchResponse.getHits().getTotalHits().value());
                assertEquals("test-1970.01.01", searchResponse.getHits().getHits()[0].getIndex());
            });
        }
        {
            SearchRequest searchRequest = SearchRequest.subSearchRequest(
                parentTaskId,
                new SearchRequest(),
                Strings.EMPTY_ARRAY,
                SearchRequest.DEFAULT_INDICES_OPTIONS,
                "",
                0,
                randomBoolean()
            );
            SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
            RangeQueryBuilder rangeQuery = new RangeQueryBuilder("date");
            rangeQuery.gte("1970-01-01");
            rangeQuery.lt("1982-01-01");
            sourceBuilder.query(rangeQuery);
            searchRequest.source(sourceBuilder);
            assertResponse(client().search(searchRequest), searchResponse -> {
                assertEquals(1, searchResponse.getHits().getTotalHits().value());
                assertEquals("test-1970.01.01", searchResponse.getHits().getHits()[0].getIndex());
            });
        }
    }

    public void testFinalReduce() throws ExecutionException, InterruptedException {
        long nowInMillis = randomLongBetween(0, Long.MAX_VALUE);
        TaskId taskId = new TaskId("node", randomNonNegativeLong());
        {
            IndexRequest indexRequest = new IndexRequest("test");
            indexRequest.id("1");
            indexRequest.source("price", 10);
            DocWriteResponse indexResponse = client().index(indexRequest).actionGet();
            assertEquals(RestStatus.CREATED, indexResponse.status());
        }
        {
            IndexRequest indexRequest = new IndexRequest("test");
            indexRequest.id("2");
            indexRequest.source("price", 100);
            DocWriteResponse indexResponse = client().index(indexRequest).actionGet();
            assertEquals(RestStatus.CREATED, indexResponse.status());
        }
        indicesAdmin().prepareRefresh("test").get();

        SearchRequest originalRequest = new SearchRequest();
        SearchSourceBuilder source = new SearchSourceBuilder();
        source.size(0);
        originalRequest.source(source);
        TermsAggregationBuilder terms = new TermsAggregationBuilder("terms").userValueTypeHint(ValueType.NUMERIC);
        terms.field("price");
        terms.size(1);
        source.aggregation(terms);

        {
            SearchRequest searchRequest = randomBoolean()
                ? originalRequest
                : SearchRequest.subSearchRequest(
                    taskId,
                    originalRequest,
                    Strings.EMPTY_ARRAY,
                    originalRequest.indicesOptions(),
                    "remote",
                    nowInMillis,
                    true
                );
            assertResponse(client().search(searchRequest), searchResponse -> {
                assertEquals(2, searchResponse.getHits().getTotalHits().value());
                InternalAggregations aggregations = searchResponse.getAggregations();
                LongTerms longTerms = aggregations.get("terms");
                assertEquals(1, longTerms.getBuckets().size());
            });
        }
        {
            SearchRequest searchRequest = SearchRequest.subSearchRequest(
                taskId,
                originalRequest,
                Strings.EMPTY_ARRAY,
                originalRequest.indicesOptions(),
                "remote",
                nowInMillis,
                false
            );
            assertResponse(client().search(searchRequest), searchResponse -> {
                assertEquals(2, searchResponse.getHits().getTotalHits().value());
                InternalAggregations aggregations = searchResponse.getAggregations();
                LongTerms longTerms = aggregations.get("terms");
                assertEquals(2, longTerms.getBuckets().size());
            });
        }
    }

    public void testWaitForRefreshIndexValidation() throws Exception {
        int numberOfShards = randomIntBetween(3, 10);
        assertAcked(
            prepareCreate("test1").setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards)),
            prepareCreate("test2").setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards)),
            prepareCreate("test3").setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards))
        );
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias("test1", "testAlias"),
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAlias(new String[] { "test2", "test3" }, "testFailedAlias")
        );

        long[] validCheckpoints = new long[numberOfShards];
        Arrays.fill(validCheckpoints, SequenceNumbers.UNASSIGNED_SEQ_NO);

        // no exception
        prepareSearch("testAlias").setWaitForCheckpoints(Collections.singletonMap("testAlias", validCheckpoints)).get().decRef();

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            prepareSearch("testFailedAlias").setWaitForCheckpoints(Collections.singletonMap("testFailedAlias", validCheckpoints))
        );
        assertThat(
            e.getMessage(),
            containsString(
                "Failed to resolve wait_for_checkpoints target [testFailedAlias]. Configured target "
                    + "must resolve to a single open index."
            )
        );

        IllegalArgumentException e2 = expectThrows(
            IllegalArgumentException.class,
            prepareSearch("test1").setWaitForCheckpoints(Collections.singletonMap("test1", new long[2]))
        );
        assertThat(
            e2.getMessage(),
            containsString(
                "Target configured with wait_for_checkpoints must search the same number of shards as "
                    + "checkpoints provided. [2] checkpoints provided. Target [test1] which resolved to index [test1] has ["
                    + numberOfShards
                    + "] shards."
            )
        );

        IllegalArgumentException e3 = expectThrows(
            IllegalArgumentException.class,
            prepareSearch("testAlias").setWaitForCheckpoints(Collections.singletonMap("testAlias", new long[2]))
        );
        assertThat(
            e3.getMessage(),
            containsString(
                "Target configured with wait_for_checkpoints must search the same number of shards as "
                    + "checkpoints provided. [2] checkpoints provided. Target [testAlias] which resolved to index [test1] has ["
                    + numberOfShards
                    + "] shards."
            )
        );

        IllegalArgumentException e4 = expectThrows(
            IllegalArgumentException.class,
            prepareSearch("testAlias").setWaitForCheckpoints(Collections.singletonMap("test2", validCheckpoints))
        );
        assertThat(
            e4.getMessage(),
            containsString(
                "Target configured with wait_for_checkpoints must be a concrete index resolved in "
                    + "this search. Target [test2] is not a concrete index resolved in this search."
            )
        );
    }

    public void testShardCountLimit() throws Exception {
        try {
            final int numPrimaries1 = randomIntBetween(2, 10);
            final int numPrimaries2 = randomIntBetween(1, 10);
            assertAcked(
                prepareCreate("test1").setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numPrimaries1)),
                prepareCreate("test2").setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numPrimaries2))
            );

            // no exception
            prepareSearch("test1").get().decRef();

            updateClusterSettings(Settings.builder().put(TransportSearchAction.SHARD_COUNT_LIMIT_SETTING.getKey(), numPrimaries1 - 1));

            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, prepareSearch("test1"));
            assertThat(
                e.getMessage(),
                containsString("Trying to query " + numPrimaries1 + " shards, which is over the limit of " + (numPrimaries1 - 1))
            );

            updateClusterSettings(Settings.builder().put(TransportSearchAction.SHARD_COUNT_LIMIT_SETTING.getKey(), numPrimaries1));

            // no exception
            prepareSearch("test1").get().decRef();

            e = expectThrows(IllegalArgumentException.class, prepareSearch("test1", "test2"));
            assertThat(
                e.getMessage(),
                containsString(
                    "Trying to query " + (numPrimaries1 + numPrimaries2) + " shards, which is over the limit of " + numPrimaries1
                )
            );

        } finally {
            updateClusterSettings(Settings.builder().putNull(TransportSearchAction.SHARD_COUNT_LIMIT_SETTING.getKey()));
        }
    }

    public void testSearchIdle() throws Exception {
        int numOfReplicas = randomIntBetween(0, 1);
        internalCluster().ensureAtLeastNumDataNodes(numOfReplicas + 1);
        final Settings.Builder settings = indexSettings(randomIntBetween(1, 5), numOfReplicas).put(
            IndexSettings.INDEX_SEARCH_IDLE_AFTER.getKey(),
            TimeValue.timeValueMillis(randomIntBetween(50, 500))
        );
        assertAcked(prepareCreate("test").setSettings(settings).setMapping("""
            {"properties":{"created_date":{"type": "date", "format": "yyyy-MM-dd"}}}"""));
        ensureGreen("test");
        assertBusy(() -> {
            for (String node : internalCluster().nodesInclude("test")) {
                final IndicesService indicesService = internalCluster().getInstance(IndicesService.class, node);
                for (IndexShard indexShard : indicesService.indexServiceSafe(resolveIndex("test"))) {
                    assertTrue(indexShard.isSearchIdle());
                }
            }
        });
        prepareIndex("test").setId("1").setSource("created_date", "2020-01-01").get();
        prepareIndex("test").setId("2").setSource("created_date", "2020-01-02").get();
        prepareIndex("test").setId("3").setSource("created_date", "2020-01-03").get();
        assertBusy(
            () -> assertResponse(
                prepareSearch("test").setQuery(new RangeQueryBuilder("created_date").gte("2020-01-02").lte("2020-01-03"))
                    .setPreFilterShardSize(randomIntBetween(1, 3)),
                resp -> assertThat(resp.getHits().getTotalHits().value(), equalTo(2L))
            )
        );
    }

    public void testCircuitBreakerReduceFail() throws Exception {
        updateClusterSettings(Settings.builder().put(SearchService.BATCHED_QUERY_PHASE.getKey(), false));
        int numShards = randomIntBetween(1, 10);
        indexSomeDocs("test", numShards, numShards * 3);

        {
            final AtomicArray<Boolean> responses = new AtomicArray<>(10);
            final CountDownLatch latch = new CountDownLatch(10);
            for (int i = 0; i < 10; i++) {
                int batchReduceSize = randomIntBetween(2, Math.max(numShards + 1, 3));
                SearchRequest request = prepareSearch("test").addAggregation(new TestAggregationBuilder("test"))
                    .setBatchedReduceSize(batchReduceSize)
                    .request();
                final int index = i;
                client().search(request, new ActionListener<>() {
                    @Override
                    public void onResponse(SearchResponse response) {
                        responses.set(index, true);
                        latch.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        responses.set(index, false);
                        latch.countDown();
                    }
                });
            }
            latch.await();
            assertThat(responses.asList().size(), equalTo(10));
            for (boolean resp : responses.asList()) {
                assertTrue(resp);
            }
            assertBusy(() -> assertThat(getRequestBreakerUsed(), equalTo(0L)));
        }

        try {
            updateClusterSettings(Settings.builder().put("indices.breaker.request.limit", "1b"));
            final Client client = client();
            assertBusy(() -> {
                Exception exc = expectThrows(
                    Exception.class,
                    client.prepareSearch("test").addAggregation(new TestAggregationBuilder("test"))
                );
                assertNotNull(
                    "root cause must be a CircuitBreakingException",
                    ExceptionsHelper.unwrap(exc, CircuitBreakingException.class)
                );
            });

            final AtomicArray<Exception> exceptions = new AtomicArray<>(10);
            final CountDownLatch latch = new CountDownLatch(10);
            for (int i = 0; i < 10; i++) {
                int batchReduceSize = randomIntBetween(2, Math.max(numShards + 1, 3));
                SearchRequest request = prepareSearch("test").addAggregation(new TestAggregationBuilder("test"))
                    .setBatchedReduceSize(batchReduceSize)
                    .request();
                final int index = i;
                client().search(request, new ActionListener<>() {
                    @Override
                    public void onResponse(SearchResponse response) {
                        latch.countDown();
                    }

                    @Override
                    public void onFailure(Exception exc) {
                        exceptions.set(index, exc);
                        latch.countDown();
                    }
                });
            }
            latch.await();
            assertThat(exceptions.asList().size(), equalTo(10));
            for (Exception exc : exceptions.asList()) {
                assertNotNull(
                    "root cause must be a CircuitBreakingException",
                    ExceptionsHelper.unwrap(exc, CircuitBreakingException.class)
                );
            }
            assertBusy(() -> assertThat(getRequestBreakerUsed(), equalTo(0L)));
            assertBusy(MockSearchService::assertNoInFlightContext);
        } finally {
            updateClusterSettings(
                Settings.builder().putNull("indices.breaker.request.limit").putNull(SearchService.BATCHED_QUERY_PHASE.getKey())
            );
        }
    }

    public void testReaderContextFreedOnSerializationFailure() throws Exception {
        String coordinatingNode = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        indexSomeDocs("test", 1, 3);
        ensureGreen("test");

        updateClusterSettings(Settings.builder().put("indices.breaker.request.limit", "1b"));
        try {
            expectThrows(Exception.class, client(coordinatingNode).prepareSearch("test")::get);
            assertBusy(MockSearchService::assertNoInFlightContext);
        } finally {
            updateClusterSettings(Settings.builder().putNull("indices.breaker.request.limit"));
        }
    }

    public void testCircuitBreakerFetchFail() throws Exception {
        int numShards = randomIntBetween(1, 10);
        int numDocs = numShards * 10;
        indexSomeDocs("boom", numShards, numDocs);

        final AtomicArray<Exception> exceptions = new AtomicArray<>(10);
        final CountDownLatch latch = new CountDownLatch(10);
        for (int i = 0; i < 10; i++) {
            int batchReduceSize = randomIntBetween(2, Math.max(numShards + 1, 3));
            SearchRequest request = prepareSearch("boom").setBatchedReduceSize(batchReduceSize)
                .setAllowPartialSearchResults(false)
                .request();
            final int index = i;
            client().search(request, new ActionListener<>() {
                @Override
                public void onResponse(SearchResponse response) {
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception exc) {
                    exceptions.set(index, exc);
                    latch.countDown();
                }
            });
        }
        latch.await();
        assertThat(exceptions.asList().size(), equalTo(10));
        for (Exception exc : exceptions.asList()) {
            assertThat(exc.getCause().getMessage(), containsString("boom"));
        }
        assertBusy(() -> assertThat(getRequestBreakerUsed(), equalTo(0L)));
    }

    public void testResponseOverNetworkPassesRequestBreaker() throws Exception {
        indexSomeDocs("test", randomIntBetween(1, 3), 5);
        String sender = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String receiver = internalCluster().getRandomDataNodeName();
        CircuitBreaker requestBreaker = internalCluster().getInstance(CircuitBreakerService.class, receiver)
            .getBreaker(CircuitBreaker.REQUEST);

        AtomicReference<CircuitBreaker> responseBreaker = new AtomicReference<>();
        MockTransportService receiverTransport = MockTransportService.getInstance(receiver);
        receiverTransport.addRequestHandlingBehavior(
            TransportSearchAction.TYPE.name(),
            (handler, request, channel, task) -> handler.messageReceived(
                request,
                TestTransportChannels.capturingResponseBreaker(channel, responseBreaker::set),
                task
            )
        );
        try {
            TransportService senderTransport = internalCluster().getInstance(TransportService.class, sender);
            DiscoveryNode receiverNode = internalCluster().getInstance(ClusterService.class, receiver).localNode();
            long totalHits = safeAwait(
                l -> senderTransport.sendRequest(
                    receiverNode,
                    TransportSearchAction.TYPE.name(),
                    new SearchRequest("test"),
                    new ActionListenerResponseHandler<SearchResponse>(
                        l.map(r -> r.getHits().getTotalHits().value()),
                        SearchResponse::new,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE
                    )
                )
            );
            assertThat(totalHits, equalTo(5L));
        } finally {
            receiverTransport.clearAllRules();
        }
        assertSame(requestBreaker, responseBreaker.get());
        assertBusy(() -> assertThat(getRequestBreakerUsed(), equalTo(0L)));
    }

    /**
     * A scroll never uses chunked fetch, so every shard fetch response is serialized whole on the data node, and its pages stay in memory
     * until the write completes, in the transport write queue when the coordinating node reads slowly (#171535). Those pages must be
     * charged to the data node's request breaker for as long as they are held, and released once they are written. Otherwise a data node
     * can hold many large fetch responses with nothing to stop it, and run out of memory. The test cannot hold the write itself, so it
     * measures the bytes each response charged and then released through its breaker.
     */
    public void testScrollShardFetchResponsesAreChargedWhileHeldAndReleasedAfterWrite() throws Exception {
        createIndex("test", Settings.builder().put("index.number_of_shards", randomIntBetween(2, 3)).build());
        // Each hit is about 50 KB, so the serialized response of a shard with a hit is far larger than any other charge
        String text = "x".repeat(50_000);
        for (int i = 0; i < 20; i++) {
            assertEquals(RestStatus.CREATED, prepareIndex("test").setSource("text", text).get().status());
        }
        indicesAdmin().prepareRefresh("test").get();
        long minChargedBytes = 40_000;
        // A response is compressed as its request was, and the test cluster randomly compresses. The repeated text would then shrink to
        // about one page, below what the assertions expect, so this coordinator does not compress the fetch requests it sends.
        String coordinator = internalCluster().startCoordinatingOnlyNode(
            Settings.builder().put(TransportSettings.TRANSPORT_COMPRESS.getKey(), Compression.Enabled.FALSE).build()
        );
        List<String> dataNodes = clusterService().state().nodes().getDataNodes().values().stream().map(DiscoveryNode::getName).toList();

        // The charged breaker is null when the response was sent without one
        record FetchResponseSend(String action, String node, PeakRecordingCircuitBreaker charged) {}
        Queue<FetchResponseSend> sends = new ConcurrentLinkedQueue<>();
        // The first page fetches with the first action, and the following pages with the second one
        List<String> fetchActions = List.of(
            SearchTransportService.FETCH_ID_ACTION_NAME,
            SearchTransportService.FETCH_ID_SCROLL_ACTION_NAME
        );
        for (String node : dataNodes) {
            for (String action : fetchActions) {
                MockTransportService.getInstance(node)
                    .addRequestHandlingBehavior(
                        action,
                        (handler, request, channel, task) -> handler.messageReceived(request, new TransportChannel() {
                            @Override
                            public String getProfileName() {
                                return channel.getProfileName();
                            }

                            @Override
                            public void sendResponse(TransportResponse response) {
                                sends.add(new FetchResponseSend(action, node, null));
                                channel.sendResponse(response);
                            }

                            @Override
                            public void sendResponse(TransportResponse response, CircuitBreaker circuitBreaker) {
                                // Wrapped only when the handler passes a breaker, so that a missing one is not hidden
                                PeakRecordingCircuitBreaker recording = circuitBreaker == null
                                    ? null
                                    : new PeakRecordingCircuitBreaker(circuitBreaker);
                                sends.add(new FetchResponseSend(action, node, recording));
                                channel.sendResponse(response, recording);
                            }

                            @Override
                            public void sendResponse(Exception exception) {
                                channel.sendResponse(exception);
                            }

                            @Override
                            public TransportVersion getVersion() {
                                return channel.getVersion();
                            }
                        }, task)
                    );
            }
        }
        String scrollId = null;
        try {
            SearchResponse page = client(coordinator).prepareSearch("test").setSize(2).setScroll(TimeValue.timeValueMinutes(1)).get();
            try {
                assertThat(page.getHits().getHits().length, equalTo(2));
                scrollId = page.getScrollId();
            } finally {
                page.decRef();
            }
            page = client(coordinator).prepareSearchScroll(scrollId).setScroll(TimeValue.timeValueMinutes(1)).get();
            try {
                assertThat(page.getHits().getHits().length, equalTo(2));
                scrollId = page.getScrollId();
            } finally {
                page.decRef();
            }
        } finally {
            for (String node : dataNodes) {
                MockTransportService.getInstance(node).clearAllRules();
            }
            if (scrollId != null) {
                client(coordinator).prepareClearScroll().addScrollId(scrollId).get();
            }
        }

        for (String action : fetchActions) {
            List<FetchResponseSend> actionSends = sends.stream().filter(s -> s.action().equals(action)).toList();
            assertThat("no shard fetch response was sent for [" + action + "]", actionSends, not(empty()));
            for (FetchResponseSend send : actionSends) {
                String description = "response to [" + action + "] on [" + send.node() + "]";
                assertNotNull(
                    description + " must be charged to the request breaker while it is held, but was sent without one",
                    send.charged()
                );
                assertThat(
                    description + " must be charged for its serialized bytes",
                    send.charged().peak(),
                    greaterThanOrEqualTo(minChargedBytes)
                );
                // The pages are freed once the write completes, which can be after the coordinating node has the response
                assertBusy(
                    () -> assertThat(
                        description + " must release its charge once written",
                        send.charged().released(),
                        greaterThanOrEqualTo(minChargedBytes)
                    )
                );
            }
        }
        assertBusy(() -> assertThat(getRequestBreakerUsed(), equalTo(0L)));
    }

    private void indexSomeDocs(String indexName, int numberOfShards, int numberOfDocs) {
        createIndex(indexName, Settings.builder().put("index.number_of_shards", numberOfShards).build());

        for (int i = 0; i < numberOfDocs; i++) {
            DocWriteResponse indexResponse = prepareIndex(indexName).setSource("number", randomInt()).get();
            assertEquals(RestStatus.CREATED, indexResponse.status());
        }
        indicesAdmin().prepareRefresh(indexName).get();
    }

    /**
     * A test aggregation that doesn't consume circuit breaker memory when running on shards.
     * It is used to test the behavior of the circuit breaker when reducing multiple aggregations
     * together (coordinator node).
     */
    private static class TestAggregationBuilder extends AbstractAggregationBuilder<TestAggregationBuilder> {
        static final String NAME = "test";

        private static final ObjectParser<TestAggregationBuilder, String> PARSER = ObjectParser.fromBuilder(
            NAME,
            TestAggregationBuilder::new
        );

        TestAggregationBuilder(String name) {
            super(name);
        }

        TestAggregationBuilder(StreamInput input) throws IOException {
            super(input);
        }

        @Override
        protected void doWriteTo(StreamOutput out) throws IOException {
            // noop
        }

        @Override
        protected AggregatorFactory doBuild(
            AggregationContext context,
            AggregatorFactory parent,
            AggregatorFactories.Builder subFactoriesBuilder
        ) throws IOException {
            return new AggregatorFactory(name, context, parent, subFactoriesBuilder, metadata) {
                @Override
                protected Aggregator createInternal(Aggregator parent, CardinalityUpperBound cardinality, Map<String, Object> metadata)
                    throws IOException {
                    return new TestAggregator(name, parent);
                }
            };
        }

        @Override
        protected XContentBuilder internalXContent(XContentBuilder builder, Params params) throws IOException {
            return builder;
        }

        @Override
        protected AggregationBuilder shallowCopy(AggregatorFactories.Builder factoriesBuilder, Map<String, Object> metadata) {
            return new TestAggregationBuilder(name);
        }

        @Override
        public BucketCardinality bucketCardinality() {
            return BucketCardinality.NONE;
        }

        @Override
        public String getType() {
            return "test";
        }

        @Override
        public long bytesToPreallocate() {
            return 0;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.zero();
        }
    }

    /**
     * A test aggregator that extends {@link Aggregator} instead of {@link AggregatorBase}
     * to avoid tripping the circuit breaker when executing on a shard.
     */
    private static class TestAggregator extends Aggregator {
        private final String name;
        private final Aggregator parent;

        private TestAggregator(String name, Aggregator parent) {
            this.name = name;
            this.parent = parent;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Aggregator parent() {
            return parent;
        }

        @Override
        public Aggregator subAggregator(String aggregatorName) {
            return null;
        }

        @Override
        public InternalAggregation[] buildAggregations(LongArray owningBucketOrds) {
            return new InternalAggregation[] { buildEmptyAggregation() };
        }

        @Override
        public void releaseAggregations() {}

        @Override
        public InternalAggregation buildEmptyAggregation() {
            return new Max(name(), Double.NaN, DocValueFormat.RAW, null);
        }

        @Override
        public void close() {}

        @Override
        public LeafBucketCollector getLeafCollector(AggregationExecutionContext aggCtx) throws IOException {
            return LeafBucketCollector.NO_OP_COLLECTOR;
        }

        @Override
        public ScoreMode scoreMode() {
            return ScoreMode.COMPLETE_NO_SCORES;
        }

        @Override
        public void preCollection() throws IOException {}

        @Override
        public void postCollection() throws IOException {}

        @Override
        public Aggregator[] subAggregators() {
            throw new UnsupportedOperationException();
        }
    }
}
