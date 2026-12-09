/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.DefaultProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressorFactory;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.io.stream.CountingStreamOutput;
import org.elasticsearch.common.io.stream.DelayableWriteable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightField;
import org.elasticsearch.search.profile.SearchProfileResults;
import org.elasticsearch.search.suggest.SortBy;
import org.elasticsearch.search.suggest.Suggest;
import org.elasticsearch.search.suggest.completion.CompletionSuggestion;
import org.elasticsearch.search.suggest.term.TermSuggestion;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.Text;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.elasticsearch.common.lucene.Lucene.writeExplanation;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransportMultiSearchActionTests extends ESTestCase {

    public void testParentTaskId() throws Exception {
        // Initialize dependencies of TransportMultiSearchAction
        Settings settings = Settings.builder().put("node.name", TransportMultiSearchActionTests.class.getSimpleName()).build();
        ActionFilters actionFilters = mock(ActionFilters.class);
        when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
        ThreadPool threadPool = new TestThreadPool(TransportMultiSearchActionTests.class.getSimpleName());
        try {
            TransportService transportService = new TransportService(
                Settings.EMPTY,
                mock(Transport.class),
                threadPool,
                TransportService.NOOP_TRANSPORT_INTERCEPTOR,
                boundAddress -> DiscoveryNodeUtils.builder(UUIDs.randomBase64UUID())
                    .applySettings(settings)
                    .address(boundAddress.publishAddress())
                    .build(),
                null,
                Collections.emptySet()
            );
            ClusterService clusterService = mock(ClusterService.class);
            when(clusterService.state()).thenReturn(ClusterState.builder(new ClusterName("test")).build());

            String localNodeId = randomAlphaOfLengthBetween(3, 10);
            int numSearchRequests = randomIntBetween(1, 100);
            MultiSearchRequest multiSearchRequest = new MultiSearchRequest();
            for (int i = 0; i < numSearchRequests; i++) {
                multiSearchRequest.add(new SearchRequest());
            }
            AtomicInteger counter = new AtomicInteger(0);
            Task task = multiSearchRequest.createTask(randomLong(), "type", "action", null, Collections.emptyMap());
            NodeClient client = new NodeClient(settings, threadPool, TestProjectResolvers.alwaysThrow()) {
                @Override
                public void search(final SearchRequest request, final ActionListener<SearchResponse> listener) {
                    assertEquals(task.getId(), request.getParentTask().getId());
                    assertEquals(localNodeId, request.getParentTask().getNodeId());
                    counter.incrementAndGet();
                    var response = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
                    try {
                        listener.onResponse(response);
                    } finally {
                        response.decRef();
                    }
                }

                @Override
                public String getLocalNodeId() {
                    return localNodeId;
                }
            };
            TransportMultiSearchAction action = new TransportMultiSearchAction(
                actionFilters,
                transportService,
                clusterService,
                10,
                System::nanoTime,
                client,
                DefaultProjectResolver.INSTANCE,
                NoopCircuitBreaker.INSTANCE
            );

            PlainActionFuture<MultiSearchResponse> future = new PlainActionFuture<>();
            action.execute(task, multiSearchRequest, future);
            future.get();
            assertEquals(numSearchRequests, counter.get());
        } finally {
            assertTrue(ESTestCase.terminate(threadPool));
        }
    }

    public void testBatchExecute() throws ExecutionException, InterruptedException {
        // Initialize dependencies of TransportMultiSearchAction
        Settings settings = Settings.builder().put("node.name", TransportMultiSearchActionTests.class.getSimpleName()).build();
        ActionFilters actionFilters = mock(ActionFilters.class);
        when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
        ThreadPool threadPool = new TestThreadPool(TransportMultiSearchActionTests.class.getSimpleName());
        TransportService transportService = new TransportService(
            Settings.EMPTY,
            mock(Transport.class),
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            boundAddress -> DiscoveryNodeUtils.builder(UUIDs.randomBase64UUID())
                .applySettings(settings)
                .address(boundAddress.publishAddress())
                .build(),
            null,
            Collections.emptySet()
        );
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(ClusterState.builder(new ClusterName("test")).build());

        // Keep track of the number of concurrent searches started by multi search api,
        // and if there are more searches than is allowed create an error and remember that.
        int maxAllowedConcurrentSearches = scaledRandomIntBetween(1, 16);
        AtomicInteger counter = new AtomicInteger();
        AtomicReference<AssertionError> errorHolder = new AtomicReference<>();
        // randomize whether or not requests are executed asynchronously
        final List<Executor> executorServices = Arrays.asList(threadPool.generic(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        Randomness.shuffle(executorServices);
        final Executor commonExecutor = executorServices.get(0);
        final Executor rarelyExecutor = executorServices.get(1);
        final Set<SearchRequest> requests = Collections.newSetFromMap(Collections.synchronizedMap(new IdentityHashMap<>()));
        NodeClient client = new NodeClient(settings, threadPool, TestProjectResolvers.alwaysThrow()) {
            @Override
            public void search(final SearchRequest request, final ActionListener<SearchResponse> listener) {
                requests.add(request);
                int currentConcurrentSearches = counter.incrementAndGet();
                if (currentConcurrentSearches > maxAllowedConcurrentSearches) {
                    errorHolder.set(
                        new AssertionError(
                            "Current concurrent search ["
                                + currentConcurrentSearches
                                + "] is higher than is allowed ["
                                + maxAllowedConcurrentSearches
                                + "]"
                        )
                    );
                }
                final Executor executorService = rarely() ? rarelyExecutor : commonExecutor;
                executorService.execute(() -> {
                    counter.decrementAndGet();
                    var response = SearchResponseUtils.emptyWithTotalHits(null, 0, 0, 0, 0L, List.of(), SearchResponse.Clusters.EMPTY);
                    try {
                        listener.onResponse(response);
                    } finally {
                        response.decRef();
                    }
                });
            }

            @Override
            public String getLocalNodeId() {
                return "local_node_id";
            }
        };

        TransportMultiSearchAction action = new TransportMultiSearchAction(
            actionFilters,
            transportService,
            clusterService,
            10,
            System::nanoTime,
            client,
            DefaultProjectResolver.INSTANCE,
            NoopCircuitBreaker.INSTANCE
        );

        // Execute the multi search api and fail if we find an error after executing:
        try {
            /*
             * Allow for a large number of search requests in a single batch as previous implementations could stack overflow if the number
             * of requests in a single batch was large
             */
            int numSearchRequests = scaledRandomIntBetween(1, 8192);
            MultiSearchRequest multiSearchRequest = new MultiSearchRequest();
            multiSearchRequest.maxConcurrentSearchRequests(maxAllowedConcurrentSearches);
            for (int i = 0; i < numSearchRequests; i++) {
                multiSearchRequest.add(new SearchRequest());
            }

            final PlainActionFuture<Void> future = new PlainActionFuture<>();
            ActionTestUtils.execute(action, multiSearchRequest, future.delegateFailure((l, response) -> {
                assertThat(response.getResponses().length, equalTo(numSearchRequests));
                assertThat(requests.size(), equalTo(numSearchRequests));
                assertThat(errorHolder.get(), nullValue());
                l.onResponse(null);
            }));
            future.get();
        } finally {
            assertTrue(ESTestCase.terminate(threadPool));
        }
    }

    public void testDefaultMaxConcurrentSearches() {
        int numDataNodes = randomIntBetween(1, 10);
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder();
        for (int i = 0; i < numDataNodes; i++) {
            builder.add(DiscoveryNodeUtils.builder("_id" + i).roles(Collections.singleton(DiscoveryNodeRole.DATA_ROLE)).build());
        }
        builder.add(DiscoveryNodeUtils.builder("master").roles(Collections.singleton(DiscoveryNodeRole.MASTER_ROLE)).build());
        builder.add(DiscoveryNodeUtils.builder("ingest").roles(Collections.singleton(DiscoveryNodeRole.INGEST_ROLE)).build());

        ClusterState state = ClusterState.builder(new ClusterName("_name")).nodes(builder).build();
        int result = TransportMultiSearchAction.defaultMaxConcurrentSearches(10, state);
        assertThat(result, equalTo(10 * numDataNodes));

        state = ClusterState.builder(new ClusterName("_name")).build();
        result = TransportMultiSearchAction.defaultMaxConcurrentSearches(10, state);
        assertThat(result, equalTo(1));
    }

    public void testEstimateBaseOverhead() throws Exception {
        SearchResponse emptyHits = SearchResponse.emptyResponseBuilder().build();
        try {
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(emptyHits),
                equalTo(TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD)
            );
        } finally {
            emptyHits.decRef();
        }
    }

    public void testEstimateIsAtLeastActualHeap() throws Exception {
        // Sanity-check that estimateActualBytes() never under-counts compared to what
        // RamUsageEstimator measures by reflection. Under-counting would mean the circuit
        // breaker could trip too late, so estimate >= measured is the safety invariant.
        // RamUsageEstimator may itself under-count for interned/shared objects (e.g.
        // ref-counting infrastructure), so this bound is conservative rather than tight.

        // Hit with source bytes and stored field values covering String, Number, and Text types.
        SearchHit hit = new SearchHit(0, "my-document-id");
        hit.sourceRef(new BytesArray(new byte[4096]));
        hit.addDocumentFields(
            Map.of(
                "keyword_field",
                new DocumentField("keyword_field", List.of("some keyword value")),
                "long_field",
                new DocumentField("long_field", List.of(42L)),
                "text_field",
                new DocumentField("text_field", List.of(new Text("text field content")))
            ),
            Map.of("_routing", new DocumentField("_routing", List.of("my-routing")))
        );

        // Shard failure with a real captured call stack — tests estimateExceptionBytes.
        RuntimeException cause = new RuntimeException("simulated shard failure with a longer message for realism");
        ShardSearchFailure failure = new ShardSearchFailure(cause);

        SearchHits searchHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1f);
        SearchResponse response = SearchResponseUtils.response(searchHits).shardFailures(failure).build();
        searchHits.decRef();
        try {
            long estimate = TransportMultiSearchAction.estimateActualBytes(response);
            long measured = RamUsageEstimator.sizeOfObject(response);
            assertTrue(
                "estimateActualBytes (" + estimate + ") must not under-count RamUsageEstimator (" + measured + ")",
                estimate >= measured
            );
        } finally {
            response.decRef();
        }
    }

    public void testEstimateHitSource() throws Exception {
        assertEstimateBytes(
            new SearchHit(0, "id"),
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD
        );

        byte[] sourceBytes = new byte[5120];
        SearchHit withSource = new SearchHit(0, "id");
        withSource.sourceRef(new BytesArray(sourceBytes));
        assertEstimateBytes(
            withSource,
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD + sourceBytes.length
        );

        BytesReference compressed = CompressorFactory.COMPRESSOR.compress(new BytesArray("{\"k\":\"v\"}"));
        SearchHit compressedHit = new SearchHit(0, "id");
        compressedHit.sourceRef(compressed);
        // Verify rawSourceLength() returns the compressed (stored) byte count without decompressing.
        assertThat(compressedHit.rawSourceLength(), equalTo(compressed.length()));
        assertEstimateBytes(
            compressedHit,
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD + compressed.length()
        );
        // Note: do not use compressedHit after assertEstimateBytes — responseWithHits transfers
        // ownership into SearchHits, and response.decRef() releases the hit transitively.
    }

    public void testEstimateHitFields() throws Exception {
        // SearchHit is final so Mockito spy is not usable here. The correct code path
        // (getDocumentFields/getMetadataFields instead of the allocating getFields()) is
        // verified indirectly: the estimate uses only the non-allocating accessors and
        // still produces the correct count.
        SearchHit oneDocField = new SearchHit(0, "id");
        oneDocField.addDocumentFields(Map.of("foo", new DocumentField("foo", List.of("v"))), Map.of());
        assertEstimateBytes(
            oneDocField,
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD
                + TransportMultiSearchAction.PER_FIELD_OVERHEAD + TransportMultiSearchAction.estimateValueBytes("v")
        );

        SearchHit withFields = new SearchHit(0, "id");
        withFields.addDocumentFields(
            Map.of("foo", new DocumentField("foo", List.of("v"))),
            Map.of("meta", new DocumentField("meta", List.of(1)))
        );
        assertEstimateBytes(
            withFields,
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD + 2L
                * TransportMultiSearchAction.PER_FIELD_OVERHEAD + TransportMultiSearchAction.estimateValueBytes("v")
                + TransportMultiSearchAction.estimateValueBytes(1)
        );
    }

    public void testEstimateInnerHits() throws Exception {
        SearchHit inner = new SearchHit(0, "inner");
        SearchHit outer = new SearchHit(0, "outer");
        inner.sourceRef(new BytesArray("inner"));
        outer.sourceRef(new BytesArray("outer"));
        outer.setInnerHits(Map.of("nested", new SearchHits(new SearchHit[] { inner }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1f)));
        assertEstimateBytes(
            outer,
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + 2 * TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD + "outer".length()
                + "inner".length()
        );

        SearchHit deepest = new SearchHit(0, "deepest");
        SearchHit middle = new SearchHit(0, "middle");
        SearchHit top = new SearchHit(0, "top");
        deepest.sourceRef(new BytesArray("d"));
        middle.sourceRef(new BytesArray("m"));
        top.sourceRef(new BytesArray("t"));
        middle.setInnerHits(
            Map.of("level2", new SearchHits(new SearchHit[] { deepest }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1f))
        );
        top.setInnerHits(Map.of("level1", new SearchHits(new SearchHit[] { middle }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1f)));
        assertEstimateBytes(
            top,
            TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + 3 * TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD + "t".length() + "m"
                .length() + "d".length()
        );
    }

    public void testEstimateSortValues() throws Exception {
        Object[] sortVals = new Object[] { 42L, "keyword-value" };
        DocValueFormat[] formats = new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW };

        SearchHit withSort = new SearchHit(0, "id");
        withSort.sortValues(sortVals, formats);
        SearchHit withoutSort = new SearchHit(0, "id");
        SearchResponse withResponse = responseWithHits(withSort);
        SearchResponse withoutResponse = responseWithHits(withoutSort);
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withResponse);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutResponse);

            assertThat(withBytes, greaterThan(withoutBytes));

            int n = sortVals.length;
            // SearchSortValues shell + two Object[] headers + paired ref slots
            long structuralOverhead = 64L + (long) n * 8;
            long formattedBytes = 0;
            long rawBytes = 0;
            for (Object sv : withSort.getSortValues()) {
                formattedBytes += TransportMultiSearchAction.estimateValueBytes(sv);
            }
            for (Object sv : withSort.getRawSortValues()) {
                rawBytes += TransportMultiSearchAction.estimateValueBytes(sv);
            }
            assertThat(withBytes - withoutBytes, equalTo(structuralOverhead + formattedBytes + rawBytes));
        } finally {
            withResponse.decRef();
            withoutResponse.decRef();
        }
    }

    public void testEstimateAggregations() throws Exception {
        InternalAggregations aggs = InternalAggregations.from(List.of(new Max("max", 42.0, DocValueFormat.RAW, Map.of())));
        SearchResponse withAggs = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).aggregations(aggs).build();
        try {
            long aggBytes = DelayableWriteable.getUncompressedSerializedSize(aggs);
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(withAggs),
                equalTo(TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + aggBytes)
            );
        } finally {
            withAggs.decRef();
        }

        SearchHit hit = new SearchHit(0, "id");
        hit.sourceRef(new BytesArray("x"));
        SearchHits combinedHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1f);
        SearchResponse combined = SearchResponseUtils.response(combinedHits).aggregations(aggs).build();
        combinedHits.decRef();
        try {
            long expected = TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + TransportMultiSearchAction.PER_HIT_OBJECT_OVERHEAD + 1
                + DelayableWriteable.getUncompressedSerializedSize(aggs);
            assertThat(TransportMultiSearchAction.estimateActualBytes(combined), equalTo(expected));
        } finally {
            combined.decRef();
        }
    }

    public void testEstimateAggregationsSkippedWhenQueryPhaseHandoffPresent() throws Exception {
        InternalAggregations aggs = InternalAggregations.from(List.of(new Max("max", 42.0, DocValueFormat.RAW, Map.of())));
        SearchResponse withAggs = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).aggregations(aggs).build();
        try {
            long aggBytes = DelayableWriteable.getUncompressedSerializedSize(aggs);
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(withAggs),
                equalTo(TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD + aggBytes)
            );
            withAggs.setQueryPhaseAggregationBreakerBytes(aggBytes);
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(withAggs),
                equalTo(TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD)
            );
        } finally {
            withAggs.decRef();
        }
    }

    public void testEstimateHitsSkippedWhenCoordinatorFetchChargePresent() throws Exception {
        SearchHit hit = new SearchHit(0, "id");
        hit.sourceRef(new BytesArray(new byte[5120]));
        SearchResponse response = responseWithCoordinatorFetchCharge(hit);
        try {
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(response),
                equalTo(TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD)
            );
        } finally {
            response.decRef();
        }
    }

    public void testEstimateShardFailures() throws Exception {
        RuntimeException cause = new RuntimeException("shard failure message");
        ShardSearchFailure failure = new ShardSearchFailure(cause);
        SearchResponse withFailure = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).shardFailures(failure).build();
        SearchResponse withoutFailure = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).build();
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withFailure);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutFailure);

            assertThat(withBytes, greaterThan(withoutBytes));

            // Exact delta: per-failure overhead + structural exception bytes + reason String.
            // reason() is ExceptionsHelper.stackTrace(cause) — the full formatted stack trace,
            // stored as a distinct String on the heap regardless of what's in the cause chain.
            // Sized via RamUsageEstimator.sizeOf() to match the production estimator.
            // estimateExceptionBytes depends on actual stack depth at test time, so we call it
            // directly rather than hardcoding a frame count.
            long expectedDelta = TransportMultiSearchAction.PER_SHARD_FAILURE_OVERHEAD + TransportMultiSearchAction.estimateExceptionBytes(
                cause
            ) + RamUsageEstimator.sizeOf(failure.reason());
            assertThat(withBytes - withoutBytes, equalTo(expectedDelta));
        } finally {
            withFailure.decRef();
            withoutFailure.decRef();
        }
    }

    public void testEstimateShardFailuresScaleWithStackDepth() {
        // Verify that deeper stack traces produce larger estimates — the structural estimator
        // charges PER_STACK_FRAME_BYTES per frame, so depth should drive the delta.
        // Both exceptions share the same message so the only delta is the frame count.
        RuntimeException shallow = new RuntimeException("same message for both");
        StackTraceElement[] shortTrace = { new StackTraceElement("com.example.Foo", "bar", "Foo.java", 1) };
        shallow.setStackTrace(shortTrace);

        RuntimeException deep = new RuntimeException("same message for both");
        StackTraceElement[] longTrace = new StackTraceElement[50];
        for (int i = 0; i < longTrace.length; i++) {
            longTrace[i] = new StackTraceElement("com.example.Class" + i, "method", "Class.java", i);
        }
        deep.setStackTrace(longTrace);

        long shallowBytes = TransportMultiSearchAction.estimateExceptionBytes(shallow);
        long deepBytes = TransportMultiSearchAction.estimateExceptionBytes(deep);

        assertThat(deepBytes, greaterThan(shallowBytes));
        // Delta should be exactly (50 - 1) frames × PER_STACK_FRAME_BYTES
        // plus the difference in array ref slots (49 × 4 B) and array header (same for both).
        // +4 per frame for the array ref slot in StackTraceElement[]
        long expectedFrameDelta = (long) (longTrace.length - shortTrace.length) * (TransportMultiSearchAction.PER_STACK_FRAME_BYTES + 4);
        assertThat(deepBytes - shallowBytes, equalTo(expectedFrameDelta));
    }

    public void testEstimateFailureBytesIncludesShardFailures() {
        RuntimeException bare = new RuntimeException("bare failure, no shard detail");
        long bareBytes = TransportMultiSearchAction.estimateFailureBytes(bare);

        SearchPhaseExecutionException fewFailures = searchPhaseExecutionExceptionWithShardFailures(4);
        long fewFailuresBytes = TransportMultiSearchAction.estimateFailureBytes(fewFailures);
        assertThat(fewFailuresBytes, greaterThan(bareBytes));

        SearchPhaseExecutionException manyFailures = searchPhaseExecutionExceptionWithShardFailures(28);
        long manyFailuresBytes = TransportMultiSearchAction.estimateFailureBytes(manyFailures);
        assertThat("estimate should scale with shard failure count", manyFailuresBytes, greaterThan(fewFailuresBytes));
    }

    public void testEstimateFailureBytesIsAtLeastActualHeap() {
        SearchPhaseExecutionException failure = searchPhaseExecutionExceptionWithShardFailures(5);
        long estimate = TransportMultiSearchAction.estimateFailureBytes(failure);
        long measured = RamUsageEstimator.sizeOfObject(failure);
        assertTrue(
            "estimateFailureBytes (" + estimate + ") must not under-count RamUsageEstimator (" + measured + ")",
            estimate >= measured
        );
    }

    public void testEstimateSuggestLeavesOutCompletionOptionHitsCoveredByTheFetchCharge() throws Exception {
        Suggest suggest = completionSuggestWithOptionHit(5120);
        SearchHit optionHit = suggest.collectCompletionOptionHits(false).getFirst();

        SearchResponse uncharged = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).suggest(suggest).build();
        SearchResponse charged = responseWithCoordinatorFetchCharge(suggest, SearchResponse.Clusters.EMPTY);
        SearchResponse withoutSuggest = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).build();
        try {
            long hitBytes;
            try (CountingStreamOutput out = new CountingStreamOutput()) {
                out.setTransportVersion(TransportVersion.current());
                optionHit.writeTo(out);
                hitBytes = out.position();
            }
            long unchargedBytes = TransportMultiSearchAction.estimateActualBytes(uncharged);
            long chargedBytes = TransportMultiSearchAction.estimateActualBytes(charged);
            // The fetch charge covers the option hit, so only the rest of the suggestion is counted.
            assertThat(unchargedBytes - chargedBytes, equalTo(TransportMultiSearchAction.SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * hitBytes));
            assertThat(chargedBytes, greaterThan(TransportMultiSearchAction.estimateActualBytes(withoutSuggest)));
        } finally {
            uncharged.decRef();
            charged.decRef();
            withoutSuggest.decRef();
        }
    }

    public void testEstimateSuggestCountsCompletionOptionHitsWhenCrossClusterMinimizesRoundtrips() throws Exception {
        // The charge of a cross-cluster search that minimizes roundtrips covers only its top-level hits.
        assertCrossClusterOptionHitsCounted(true);
    }

    public void testEstimateSuggestLeavesOutCompletionOptionHitsWhenCrossClusterRunsTheFetchPhase() throws Exception {
        // Without minimizing roundtrips, this node runs the fetch phase, whose charge covers the option hits.
        assertCrossClusterOptionHitsCounted(false);
    }

    private static void assertCrossClusterOptionHitsCounted(boolean ccsMinimizeRoundtrips) throws Exception {
        Suggest suggest = completionSuggestWithOptionHit(5120);
        SearchResponse.Clusters clusters = new SearchResponse.Clusters(
            null,
            Map.of("remote", new OriginalIndices(new String[] { "index" }, IndicesOptions.strictExpandOpen())),
            ccsMinimizeRoundtrips,
            alias -> false
        );
        SearchResponse uncharged = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS)
            .suggest(suggest)
            .clusters(clusters)
            .build();
        SearchResponse charged = responseWithCoordinatorFetchCharge(suggest, clusters);
        try {
            long hitBytes;
            try (CountingStreamOutput out = new CountingStreamOutput()) {
                out.setTransportVersion(TransportVersion.current());
                suggest.collectCompletionOptionHits(false).getFirst().writeTo(out);
                hitBytes = out.position();
            }
            long leftOut = ccsMinimizeRoundtrips ? 0L : TransportMultiSearchAction.SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * hitBytes;
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(uncharged) - TransportMultiSearchAction.estimateActualBytes(charged),
                equalTo(leftOut)
            );
        } finally {
            uncharged.decRef();
            charged.decRef();
        }
    }

    public void testEstimateSuggestWithoutCompletionOptionsIsTheSameWhenCharged() {
        // Suggest sorts the list in-place, so it must be mutable.
        Suggest suggest = new Suggest(new ArrayList<>(List.of(new TermSuggestion("my-suggest", 5, SortBy.SCORE))));
        SearchResponse uncharged = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).suggest(suggest).build();
        SearchResponse charged = responseWithCoordinatorFetchCharge(suggest, SearchResponse.Clusters.EMPTY);
        try {
            assertThat(
                TransportMultiSearchAction.estimateActualBytes(charged),
                equalTo(TransportMultiSearchAction.estimateActualBytes(uncharged))
            );
        } finally {
            uncharged.decRef();
            charged.decRef();
        }
    }

    public void testEstimateSuggest() throws Exception {
        TermSuggestion termSuggestion = new TermSuggestion("my-suggest", 5, SortBy.SCORE);
        // Suggest sorts the list in-place, so it must be mutable.
        Suggest suggest = new Suggest(new ArrayList<>(List.of(termSuggestion)));
        SearchResponse withSuggest = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).suggest(suggest).build();
        SearchResponse withoutSuggest = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).build();
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withSuggest);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutSuggest);

            assertThat(withBytes, greaterThan(withoutBytes));

            long expectedSuggestBytes;
            try (CountingStreamOutput out = new CountingStreamOutput()) {
                out.setTransportVersion(TransportVersion.current());
                suggest.writeTo(out);
                expectedSuggestBytes = out.position();
            }
            assertThat(
                withBytes - withoutBytes,
                equalTo(TransportMultiSearchAction.SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * expectedSuggestBytes)
            );
        } finally {
            withSuggest.decRef();
            withoutSuggest.decRef();
        }
    }

    public void testEstimateProfileResults() throws Exception {
        SearchProfileResults profileResults = new SearchProfileResults(Map.of());
        SearchResponse withProfile = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).profileResults(profileResults).build();
        SearchResponse withoutProfile = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS).build();
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withProfile);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutProfile);

            assertThat(withBytes, greaterThan(withoutBytes));

            long expectedProfileBytes;
            try (CountingStreamOutput out = new CountingStreamOutput()) {
                out.setTransportVersion(TransportVersion.current());
                profileResults.writeTo(out);
                expectedProfileBytes = out.position();
            }
            assertThat(
                withBytes - withoutBytes,
                equalTo(TransportMultiSearchAction.SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * expectedProfileBytes)
            );
        } finally {
            withProfile.decRef();
            withoutProfile.decRef();
        }
    }

    public void testEstimateFieldValues() throws Exception {
        SearchHit withValues = new SearchHit(0, "id");
        withValues.addDocumentFields(
            Map.of("foo", new DocumentField("foo", List.of("a long keyword value stored in doc values"))),
            Map.of()
        );
        SearchHit withoutValues = new SearchHit(0, "id");
        withoutValues.addDocumentFields(Map.of("foo", new DocumentField("foo", List.of())), Map.of());
        SearchResponse withResponse = responseWithHits(withValues);
        SearchResponse withoutResponse = responseWithHits(withoutValues);
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withResponse);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutResponse);

            assertThat(withBytes, greaterThan(withoutBytes));

            long expectedValueBytes = TransportMultiSearchAction.estimateValueBytes("a long keyword value stored in doc values");
            assertThat(withBytes - withoutBytes, equalTo(expectedValueBytes));
        } finally {
            withResponse.decRef();
            withoutResponse.decRef();
        }

        // Text values (string form cached): sized as String + 32 B Text shell.
        // The bytes-only form (Text(UTF8Bytes)) is constructed internally during parsing and is
        // covered by the hasString() == false branch in estimateValueBytes, but is not easily
        // constructable from a unit test without internal APIs.
        String textContent = "text field value";
        assertThat(
            TransportMultiSearchAction.estimateValueBytes(new Text(textContent)),
            equalTo(TransportMultiSearchAction.estimateValueBytes(textContent) + 32L)
        );
    }

    public void testEstimateHighlights() throws Exception {
        SearchHit withHighlight = new SearchHit(0, "id");
        withHighlight.highlightFields(
            Map.of("body", new HighlightField("body", new Text[] { new Text("this is a <em>highlighted</em> fragment") }))
        );
        SearchHit withoutHighlight = new SearchHit(0, "id");
        SearchResponse withResponse = responseWithHits(withHighlight);
        SearchResponse withoutResponse = responseWithHits(withoutHighlight);
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withResponse);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutResponse);

            assertThat(withBytes, greaterThan(withoutBytes));

            long expectedHighlightBytes;
            try (CountingStreamOutput out = new CountingStreamOutput()) {
                out.setTransportVersion(TransportVersion.current());
                out.writeCollection(withHighlight.getHighlightFields().values());
                expectedHighlightBytes = out.position();
            }
            assertThat(
                withBytes - withoutBytes,
                equalTo(TransportMultiSearchAction.SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * expectedHighlightBytes)
            );
        } finally {
            withResponse.decRef();
            withoutResponse.decRef();
        }
    }

    public void testEstimateExplanation() throws Exception {
        Explanation explanation = Explanation.match(1.5f, "weight(body:foo in 42) [PerFieldSimilarity], result of:");
        SearchHit withExplanation = new SearchHit(0, "id");
        withExplanation.explanation(explanation);
        SearchHit withoutExplanation = new SearchHit(0, "id");
        SearchResponse withResponse = responseWithHits(withExplanation);
        SearchResponse withoutResponse = responseWithHits(withoutExplanation);
        try {
            long withBytes = TransportMultiSearchAction.estimateActualBytes(withResponse);
            long withoutBytes = TransportMultiSearchAction.estimateActualBytes(withoutResponse);

            assertThat(withBytes, greaterThan(withoutBytes));

            long expectedExplanationBytes;
            try (CountingStreamOutput out = new CountingStreamOutput()) {
                out.setTransportVersion(TransportVersion.current());
                writeExplanation(out, explanation);
                expectedExplanationBytes = out.position();
            }
            assertThat(
                withBytes - withoutBytes,
                equalTo(TransportMultiSearchAction.SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * expectedExplanationBytes)
            );
        } finally {
            withResponse.decRef();
            withoutResponse.decRef();
        }
    }

    private static void assertEstimateBytes(SearchHit hit, long expectedBytes) throws Exception {
        SearchResponse response = responseWithHits(hit);
        try {
            assertThat(TransportMultiSearchAction.estimateActualBytes(response), equalTo(expectedBytes));
        } finally {
            response.decRef();
        }
    }

    public void testBreakerReservesOnEachResponse() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1);
        int numRequests = 3;
        SearchResponse emptyResponse = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
        try {
            long perResponseBytes = TransportMultiSearchAction.estimateActualBytes(emptyResponse);
            runMsearchWithBreaker(
                breaker,
                numRequests,
                () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build(),
                null,
                items -> assertThat(breaker.getUsed(), equalTo(perResponseBytes * numRequests))
            );
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat(breaker.totalReserved(), equalTo(perResponseBytes * numRequests));
        } finally {
            emptyResponse.decRef();
        }
    }

    public void testBreakerReleasedOnSuccess() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1);
        runMsearchWithBreaker(breaker, 2, () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBreakerReleasedOnSubSearchFailure() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1);
        Exception failure = searchPhaseExecutionExceptionWithShardFailures(5);
        long failureBytes = TransportMultiSearchAction.estimateFailureBytes(failure);
        SearchResponse emptyResponse = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
        try {
            long perResponseBytes = TransportMultiSearchAction.estimateActualBytes(emptyResponse);
            runMsearchWithBreaker(
                breaker,
                2,
                () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build(),
                index -> index == 0,
                () -> failure,
                null
            );
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat(breaker.totalReserved(), equalTo(perResponseBytes + failureBytes));
        } finally {
            emptyResponse.decRef();
        }
    }

    public void testBreakerAccountsForQueryPhaseAggHandoff() throws Exception {
        long handoffBytes = 1024L;
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1);
        // Simulate query-phase agg bytes already reserved on the breaker before the response arrives.
        breaker.addWithoutBreaking(handoffBytes);

        SearchResponse emptyBase = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
        long incrementalBytes;
        try {
            incrementalBytes = TransportMultiSearchAction.estimateActualBytes(emptyBase);
        } finally {
            emptyBase.decRef();
        }

        runMsearchWithBreaker(breaker, 1, () -> {
            SearchResponse r = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
            r.setQueryPhaseAggregationBreakerBytes(handoffBytes);
            return r;
        });

        // All bytes (incremental estimate + query-phase handoff) must be released on completion.
        assertThat(breaker.getUsed(), equalTo(0L));
        // addEstimateBytesAndMaybeBreak is only called for incremental bytes; handoff is never re-reserved.
        assertThat(breaker.totalReserved(), equalTo(incrementalBytes));
    }

    public void testBreakerSkipsHitsHeldByCoordinatorFetchCharge() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1);
        int numRequests = 3;
        runMsearchWithBreaker(breaker, numRequests, () -> {
            SearchHit hit = new SearchHit(0, "id");
            hit.sourceRef(new BytesArray(new byte[5120]));
            return responseWithCoordinatorFetchCharge(hit);
        });
        // The fetch charge already covers the hits, so only the response overhead is reserved.
        assertThat(breaker.totalReserved(), equalTo(TransportMultiSearchAction.BASE_RESPONSE_OVERHEAD * numRequests));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBreakerReleasesHandoffOnCircuitBreak() throws Exception {
        long handoffBytes = 1024L;
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(1); // CBE on the first reservation call
        // Simulate query-phase agg bytes already on the breaker before the response arrives.
        breaker.addWithoutBreaking(handoffBytes);

        AtomicReference<CancellableTask> msearchTask = new AtomicReference<>();
        expectThrows(CircuitBreakingException.class, () -> runMsearchWithBreaker(breaker, 1, () -> {
            SearchResponse r = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
            r.setQueryPhaseAggregationBreakerBytes(handoffBytes);
            return r;
        }, null, null, null, msearchTask::set));

        assertThat(breaker.getUsed(), equalTo(0L));
        assertTrue(msearchTask.get().isCancelled());
    }

    public void testBreakerReleasesHandoffOnUnexpectedException() throws Exception {
        long handoffBytes = 1024L;
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1, new IllegalStateException("simulated reservation failure"));
        breaker.addWithoutBreaking(handoffBytes);

        MultiSearchResponse.Item[] items = new MultiSearchResponse.Item[1];
        runMsearchWithBreaker(breaker, 1, () -> {
            SearchResponse r = SearchResponse.emptyResponseBuilder().tookInMillis(1L).build();
            r.setQueryPhaseAggregationBreakerBytes(handoffBytes);
            return r;
        }, null, captured -> items[0] = captured[0]);

        // map() routes the exception to onFailure; msearch still completes with a failure item.
        assertTrue(items[0].isFailure());
        assertThat(items[0].getFailure(), instanceOf(IllegalStateException.class));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBreakerTripDuringExecutionAbortsMsearch() throws Exception {
        int tripOn = 2;
        int numRequests = 3;
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(tripOn);
        AtomicReference<CancellableTask> msearchTask = new AtomicReference<>();
        expectThrows(
            CircuitBreakingException.class,
            () -> runMsearchWithBreaker(
                breaker,
                numRequests,
                () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build(),
                null,
                null,
                null,
                msearchTask::set
            )
        );
        assertThat(breaker.getUsed(), equalTo(0L));
        assertTrue(msearchTask.get().isCancelled());
    }

    public void testBreakerAccountsFailureItems() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(-1);
        int numRequests = 4;
        MultiSearchResponse.Item[] items = new MultiSearchResponse.Item[numRequests];
        AtomicLong usedWhilePending = new AtomicLong(-1);
        runMsearchWithBreaker(
            breaker,
            numRequests,
            () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build(),
            index -> true,
            () -> searchPhaseExecutionExceptionWithShardFailures(3),
            captured -> {
                System.arraycopy(captured, 0, items, 0, numRequests);
                usedWhilePending.set(breaker.getUsed());
            }
        );
        long expectedTotal = 0;
        for (MultiSearchResponse.Item item : items) {
            assertTrue(item.isFailure());
            expectedTotal += TransportMultiSearchAction.estimateFailureBytes(item.getFailure());
        }
        assertThat(usedWhilePending.get(), equalTo(expectedTotal));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(breaker.totalReserved(), equalTo(expectedTotal));
    }

    public void testFailureItemTripAbortsMsearch() throws Exception {
        int numRequests = 20;
        int numFailuresThatFit = 2;
        long originalFailureBytes = TransportMultiSearchAction.estimateFailureBytes(searchPhaseExecutionExceptionWithShardFailures(10));
        long byteLimit = numFailuresThatFit * originalFailureBytes;
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(byteLimit);
        AtomicReference<CancellableTask> msearchTask = new AtomicReference<>();
        expectThrows(
            CircuitBreakingException.class,
            () -> runMsearchWithBreaker(
                breaker,
                numRequests,
                () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build(),
                index -> true,
                () -> searchPhaseExecutionExceptionWithShardFailures(10),
                null,
                msearchTask::set
            )
        );
        assertThat(breaker.getUsed(), equalTo(0L));
        assertTrue(msearchTask.get().isCancelled());
    }

    public void testOversizedFailureItemAbortsMsearch() throws Exception {
        long largeFailureBytes = TransportMultiSearchAction.estimateFailureBytes(searchPhaseExecutionExceptionWithShardFailures(50));
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(largeFailureBytes - 1);
        AtomicReference<CancellableTask> msearchTask = new AtomicReference<>();
        expectThrows(
            CircuitBreakingException.class,
            () -> runMsearchWithBreaker(
                breaker,
                1,
                () -> SearchResponse.emptyResponseBuilder().tookInMillis(1L).build(),
                index -> true,
                () -> searchPhaseExecutionExceptionWithShardFailures(50),
                null,
                msearchTask::set
            )
        );
        assertThat(breaker.getUsed(), equalTo(0L));
        assertTrue(msearchTask.get().isCancelled());
    }

    private static SearchPhaseExecutionException searchPhaseExecutionExceptionWithShardFailures(int numShardFailures) {
        List<ShardSearchFailure> failures = IntStream.range(0, numShardFailures)
            .mapToObj(i -> new ShardSearchFailure(new RuntimeException("simulated shard failure " + i)))
            .toList();
        return new SearchPhaseExecutionException("query", "all shards failed", failures);
    }

    private static SearchResponse responseWithHits(SearchHit... hits) {
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1f);
        SearchResponse response = SearchResponseUtils.response(searchHits).build();
        searchHits.decRef();
        return response;
    }

    /**
     * A completion suggestion with one option whose hit has a source of {@code sourceLength} bytes.
     */
    private static Suggest completionSuggestWithOptionHit(int sourceLength) {
        SearchHit optionHit = SearchHit.unpooled(0, "id");
        optionHit.sourceRef(new BytesArray(new byte[sourceLength]));
        CompletionSuggestion.Entry.Option option = new CompletionSuggestion.Entry.Option(0, new Text("suggested"), 1f, Map.of());
        option.setHit(optionHit);
        CompletionSuggestion.Entry entry = new CompletionSuggestion.Entry(new Text("sug"), 0, 3);
        entry.addOption(option);
        CompletionSuggestion completionSuggestion = new CompletionSuggestion("my-completion", 5, false);
        completionSuggestion.addTerm(entry);
        // Suggest sorts the list in-place, so it must be mutable.
        return new Suggest(new ArrayList<>(List.of(completionSuggestion)));
    }

    private static SearchResponse responseWithCoordinatorFetchCharge(SearchHit... hits) {
        return responseWithCoordinatorFetchCharge(null, SearchResponse.Clusters.EMPTY, hits);
    }

    private static SearchResponse responseWithCoordinatorFetchCharge(Suggest suggest, SearchResponse.Clusters clusters, SearchHit... hits) {
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1f);
        SearchResponseSections sections = new SearchResponseSections(searchHits, null, suggest, false, null, null, 1, null);
        sections.adoptCoordinatorFetchCharge(() -> {});
        try {
            return new SearchResponse(sections, null, 1, 1, 0, 0, List.of(), List.of(), clusters, null, null, null);
        } finally {
            sections.close();
        }
    }

    private void runMsearchWithBreaker(TrackingCircuitBreaker breaker, int numRequests, Supplier<SearchResponse> responseSupplier)
        throws Exception {
        runMsearchWithBreaker(breaker, numRequests, responseSupplier, null, null, null);
    }

    private void runMsearchWithBreaker(
        TrackingCircuitBreaker breaker,
        int numRequests,
        Supplier<SearchResponse> responseSupplier,
        IntPredicate failSearch,
        Consumer<MultiSearchResponse.Item[]> responseItemsConsumer
    ) throws Exception {
        runMsearchWithBreaker(breaker, numRequests, responseSupplier, failSearch, null, responseItemsConsumer);
    }

    private void runMsearchWithBreaker(
        TrackingCircuitBreaker breaker,
        int numRequests,
        Supplier<SearchResponse> responseSupplier,
        IntPredicate failSearch,
        Supplier<Exception> failureSupplier,
        Consumer<MultiSearchResponse.Item[]> responseItemsConsumer
    ) throws Exception {
        runMsearchWithBreaker(breaker, numRequests, responseSupplier, failSearch, failureSupplier, responseItemsConsumer, null);
    }

    private void runMsearchWithBreaker(
        TrackingCircuitBreaker breaker,
        int numRequests,
        Supplier<SearchResponse> responseSupplier,
        IntPredicate failSearch,
        Supplier<Exception> failureSupplier,
        Consumer<MultiSearchResponse.Item[]> responseItemsConsumer,
        Consumer<CancellableTask> onTaskRegistered
    ) {
        Settings settings = Settings.builder().put("node.name", "msearch-breaker-test").build();
        ActionFilters actionFilters = mock(ActionFilters.class);
        when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
        ThreadPool threadPool = new TestThreadPool(TransportMultiSearchActionTests.class.getSimpleName());
        MockTransportService transportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        try {
            transportService.getTaskManager().setTaskCancellationService(new TaskCancellationService(transportService));
            transportService.start();
            transportService.acceptIncomingRequests();
            ClusterService clusterService = mock(ClusterService.class);
            when(clusterService.state()).thenReturn(ClusterState.builder(new ClusterName("test")).build());
            MultiSearchRequest multiSearchRequest = new MultiSearchRequest();
            for (int i = 0; i < numRequests; i++) {
                multiSearchRequest.add(new SearchRequest());
            }
            AtomicInteger callIndex = new AtomicInteger();
            NodeClient client = new NodeClient(settings, threadPool, TestProjectResolvers.alwaysThrow()) {
                @Override
                public void search(SearchRequest request, ActionListener<SearchResponse> listener) {
                    if (failSearch != null && failSearch.test(callIndex.getAndIncrement())) {
                        Exception failure = failureSupplier != null ? failureSupplier.get() : new RuntimeException("simulated failure");
                        listener.onFailure(failure);
                        return;
                    }
                    SearchResponse response = responseSupplier.get();
                    try {
                        listener.onResponse(response);
                    } finally {
                        response.decRef();
                    }
                }

                @Override
                public String getLocalNodeId() {
                    return transportService.getLocalNode().getId();
                }
            };
            TransportMultiSearchAction action = new TransportMultiSearchAction(
                actionFilters,
                transportService,
                clusterService,
                10,
                System::nanoTime,
                client,
                DefaultProjectResolver.INSTANCE,
                breaker
            );
            CancellableTask task = (CancellableTask) transportService.getTaskManager()
                .register("transport", TransportMultiSearchAction.TYPE.name(), multiSearchRequest);
            if (onTaskRegistered != null) {
                onTaskRegistered.accept(task);
            }
            PlainActionFuture<MultiSearchResponse> future = new PlainActionFuture<>();
            try {
                action.execute(
                    task,
                    multiSearchRequest,
                    responseItemsConsumer == null ? future : future.delegateFailureAndWrap((l, response) -> {
                        responseItemsConsumer.accept(response.getResponses());
                        l.onResponse(response);
                    })
                );
                future.actionGet();
            } finally {
                transportService.getTaskManager().unregister(task);
            }
        } finally {
            transportService.close();
            assertTrue(ESTestCase.terminate(threadPool));
        }
    }

    private static final class TrackingCircuitBreaker implements CircuitBreaker {
        private final AtomicLong used = new AtomicLong();
        private final AtomicLong totalReserved = new AtomicLong();
        private final AtomicInteger reservationCalls = new AtomicInteger();
        private final int tripOnCall;
        private final long byteLimit;

        private final RuntimeException reservationRuntimeException;

        TrackingCircuitBreaker(int tripOnCall) {
            this(tripOnCall, null, -1L);
        }

        TrackingCircuitBreaker(int tripOnCall, RuntimeException reservationRuntimeException) {
            this(tripOnCall, reservationRuntimeException, -1L);
        }

        TrackingCircuitBreaker(long byteLimit) {
            this(-1, null, byteLimit);
        }

        private TrackingCircuitBreaker(int tripOnCall, RuntimeException reservationRuntimeException, long byteLimit) {
            this.tripOnCall = tripOnCall;
            this.reservationRuntimeException = reservationRuntimeException;
            this.byteLimit = byteLimit;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {}

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (reservationRuntimeException != null) {
                throw reservationRuntimeException;
            }
            if (tripOnCall >= 0 && reservationCalls.incrementAndGet() == tripOnCall) {
                throw new CircuitBreakingException("tripped", getDurability());
            }
            if (byteLimit >= 0 && used.get() + bytes > byteLimit) {
                throw new CircuitBreakingException("tripped", getDurability());
            }
            used.addAndGet(bytes);
            totalReserved.addAndGet(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used.addAndGet(bytes);
        }

        @Override
        public long getUsed() {
            return used.get();
        }

        @Override
        public long getLimit() {
            return -1L;
        }

        @Override
        public double getOverhead() {
            return 0.0;
        }

        @Override
        public long getTrippedCount() {
            return 0L;
        }

        @Override
        public String getName() {
            return "msearch-test";
        }

        @Override
        public CircuitBreaker.Durability getDurability() {
            return CircuitBreaker.Durability.TRANSIENT;
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {}

        long totalReserved() {
            return totalReserved.get();
        }
    }

}
