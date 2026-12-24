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
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.DelayableWriteable;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsExecutors.TaskTrackingConfig;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.BucketOrder;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.histogram.InternalHistogram;
import org.elasticsearch.search.aggregations.bucket.terms.LongTerms;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.InternalTopHits;
import org.elasticsearch.search.aggregations.metrics.Sum;
import org.elasticsearch.search.aggregations.metrics.SumAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.elasticsearch.search.aggregations.pipeline.PipelineAggregator;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TestEsExecutors;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static java.util.Collections.emptyList;
import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;

public class QueryPhaseResultConsumerTests extends ESTestCase {

    private static final TransportVersion BATCHED_QUERY_EXECUTION_DELAYABLE_WRITEABLE = TransportVersion.fromName(
        "batched_query_execution_delayable_writeable"
    );

    private SearchPhaseController searchPhaseController;
    private ThreadPool threadPool;
    private EsThreadPoolExecutor executor;

    @Override
    protected NamedWriteableRegistry writableRegistry() {
        List<NamedWriteableRegistry.Entry> entries = new ArrayList<>(new SearchModule(Settings.EMPTY, emptyList()).getNamedWriteables());
        return new NamedWriteableRegistry(entries);
    }

    @Before
    public void setup() {
        searchPhaseController = new SearchPhaseController((t, s) -> new AggregationReduceContext.Builder() {
            @Override
            public AggregationReduceContext forPartialReduction(
                @Nullable Collection<org.elasticsearch.search.SearchHits> topHitsToRelease
            ) {
                return new AggregationReduceContext.ForPartial(
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null,
                    t,
                    mock(AggregationBuilder.class),
                    b -> {},
                    topHitsToRelease
                );
            }

            @Override
            public AggregationReduceContext forFinalReduction(@Nullable Collection<org.elasticsearch.search.SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForFinal(
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null,
                    t,
                    mock(AggregationBuilder.class),
                    b -> {},
                    PipelineAggregator.PipelineTree.EMPTY,
                    topHitsToRelease
                );
            }
        });
        threadPool = new TestThreadPool(SearchPhaseControllerTests.class.getName());
        executor = EsExecutors.newFixed(
            "test",
            1,
            10,
            TestEsExecutors.testOnlyDaemonThreadFactory("test"),
            threadPool.getThreadContext(),
            randomFrom(TaskTrackingConfig.DEFAULT, TaskTrackingConfig.DO_NOT_TRACK)
        );
    }

    @After
    public void cleanup() {
        executor.shutdownNow();
        terminate(threadPool);
    }

    public void testProgressListenerExceptionsAreCaught() throws Exception {

        ThrowingSearchProgressListener searchProgressListener = new ThrowingSearchProgressListener();

        List<SearchShard> searchShards = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            searchShards.add(new SearchShard(null, new ShardId("index", "uuid", i)));
        }
        long timestamp = randomLongBetween(1000, Long.MAX_VALUE - 1000);
        TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(
            timestamp,
            timestamp,
            () -> timestamp + 1000
        );
        searchProgressListener.notifyListShards(searchShards, Collections.emptyMap(), SearchResponse.Clusters.EMPTY, false, timeProvider);

        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.setBatchedReduceSize(2);
        AtomicReference<Exception> onPartialMergeFailure = new AtomicReference<>();
        try (
            QueryPhaseResultConsumer queryPhaseResultConsumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                NoopCircuitBreaker.INSTANCE,
                searchPhaseController,
                () -> false,
                searchProgressListener,
                10,
                e -> onPartialMergeFailure.accumulateAndGet(e, (prev, curr) -> {
                    curr.addSuppressed(prev);
                    return curr;
                })
            )
        ) {

            CountDownLatch partialReduceLatch = new CountDownLatch(10);

            for (int i = 0; i < 10; i++) {
                SearchShardTarget searchShardTarget = new SearchShardTarget("node", new ShardId("index", "uuid", i), null);
                QuerySearchResult querySearchResult = new QuerySearchResult();
                TopDocs topDocs = new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]);
                querySearchResult.topDocs(new TopDocsAndMaxScore(topDocs, Float.NaN), new DocValueFormat[0]);
                querySearchResult.setSearchShardTarget(searchShardTarget);
                querySearchResult.setShardIndex(i);
                queryPhaseResultConsumer.consumeResult(querySearchResult, partialReduceLatch::countDown);
            }

            assertEquals(10, searchProgressListener.onQueryResult.get());
            assertTrue(partialReduceLatch.await(10, TimeUnit.SECONDS));
            assertNull(onPartialMergeFailure.get());
            assertEquals(8, searchProgressListener.onPartialReduce.get());

            queryPhaseResultConsumer.reduce();
            assertEquals(1, searchProgressListener.onFinalReduce.get());
        }
    }

    public void testResultArrivingAfterCloseIsDiscarded() {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));

        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                circuitBreaker,
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                2,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            QuerySearchResult early = queryResultWithAggs(0);
            consumer.consumeResult(early, () -> {});
            early.decRef();
            assertThat(circuitBreaker.getUsed(), greaterThan(0L));

            // a failed phase closes the consumer while its shard requests are still in flight
            consumer.close();
            assertEquals(0L, circuitBreaker.getUsed());
            assertFalse(early.hasReferences());

            // this result arrives too late to be buffered into state doClose released, or charged to a breaker that
            // nothing will credit back
            QuerySearchResult late = queryResultWithAggs(1);
            AtomicBoolean nextRan = new AtomicBoolean();
            consumer.consumeResult(late, () -> nextRan.set(true));

            assertTrue("the shard still has to be counted down", nextRan.get());
            assertEquals("a discarded result must not charge the breaker", 0L, circuitBreaker.getUsed());
            assertNull("a discarded result must release its aggregations", late.aggregations());
            late.decRef();
            assertFalse("the caller's reference must be the last one", late.hasReferences());
        }
    }

    /**
     * Once handed over, the charge for the reduced aggregations, their estimated heap, outlives the consumer.
     */
    public void testReducedAggregationsChargeIsHandedOver() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        int numShards = randomIntBetween(1, 4);
        SearchPhaseController controller = reducingController(() -> {});

        SearchResponse response = SearchResponseUtils.emptyWithTotalHits(null, 1, 1, 0, 0, List.of(), SearchResponse.Clusters.EMPTY);
        long estimate;
        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                circuitBreaker,
                controller,
                () -> false,
                SearchProgressListener.NOOP,
                numShards,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            for (int i = 0; i < numShards; i++) {
                QuerySearchResult result = queryResultWithAggs(i);
                consumer.consumeResult(result, () -> {});
                result.decRef();
            }
            SearchPhaseController.ReducedQueryPhase reduced = consumer.reduce();
            estimate = reduced.aggregations().estimateHeapBytes();
            assertThat(estimate, greaterThan(DelayableWriteable.getUncompressedSerializedSize(reduced.aggregations())));
            assertEquals(estimate, circuitBreaker.getUsed());

            consumer.transferAggregationChargeTo(response);
            assertTrue(response.hasAggregationCharge());
        }
        assertEquals("closing the consumer must leave the handed over charge", estimate, circuitBreaker.getUsed());
        assertTrue(response.decRef());
        assertEquals(0L, circuitBreaker.getUsed());
    }

    /**
     * Before the final reduce the breaker holds 1.5x the serialized size of the shard aggregations, and the heap of the reduced result
     * can be well above that. The search whose result would take the breaker past its limit fails, rather than the next search.
     */
    public void testFinalReduceBreaksWhenTheHeapGoesOverTheLimit() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        int numShards = randomIntBetween(1, 2);

        // A search under a large limit measures the charge held before the final reduce and the estimate that replaces it.
        CircuitBreaker largeBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        long beforeFinalReduce;
        long estimate;
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, largeBreaker, numShards)) {
            consumeResultsWithAggs(consumer, numShards);
            long serialized = largeBreaker.getUsed();
            beforeFinalReduce = serialized + Math.round(0.5d * serialized);
            estimate = consumer.reduce().aggregations().estimateHeapBytes();
            assertEquals(estimate, largeBreaker.getUsed());
        }
        assertThat(estimate, greaterThan(beforeFinalReduce));

        // Room for the charge before the final reduce, but not for the estimate.
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofBytes((beforeFinalReduce + estimate) / 2));
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, numShards)) {
            consumeResultsWithAggs(consumer, numShards);
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, consumer::reduce);
            assertEquals(estimate - beforeFinalReduce, e.getBytesWanted());
            assertEquals("the rejected bytes must not stay charged", beforeFinalReduce, circuitBreaker.getUsed());
        }
        assertEquals(0L, circuitBreaker.getUsed());
    }

    /**
     * With many shards the reduced result is often smaller than the charge held before the final reduce, so the final add gives bytes
     * back. That add must not be checked, since a real breaker also checks the real memory limit of its parent on it, and under memory
     * pressure the search would fail although it frees memory.
     */
    public void testFinalReduceThatShrinksTheChargeDoesNotBreak() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        int numShards = randomIntBetween(20, 40);
        // Rejects every checked add that doesn't grow the charge, like a real breaker whose parent is over its real memory limit.
        LimitedBreaker circuitBreaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (bytes <= 0) {
                    throw new CircuitBreakingException("checked an add of [" + bytes + "] bytes", bytes, getLimit(), Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, numShards)) {
            consumeResultsWithAggs(consumer, numShards);
            long serialized = circuitBreaker.getUsed();
            long estimate = consumer.reduce().aggregations().estimateHeapBytes();
            assertThat("the reduce must shrink the charge", estimate, lessThan(serialized + Math.round(0.5d * serialized)));
            assertEquals(estimate, circuitBreaker.getUsed());
        }
        assertEquals(0L, circuitBreaker.getUsed());
    }

    /**
     * The final reduce of six nested histograms of empty buckets returns about a thousand objects that stand for about 160 billion
     * buckets, since the empty buckets of one histogram share their sub-aggregations. Sizing every bucket would take minutes, so the
     * sizing stops at the limit of the breaker, and the search is rejected with the size counted until then.
     */
    public void testFinalReduceStopsSizingAResultFarOverTheLimit() throws Exception {
        long limit = ByteSizeValue.ofMb(between(1, 64)).getBytes();
        CircuitBreaker circuitBreaker = newRequestBreaker(limit, 1.0);
        CircuitBreakingException e = expectSixNestedHistogramsRejected(circuitBreaker);
        assertThat(
            e.getMessage(),
            containsString("[request] Data too large, data for [<reduce_aggs>] would be [" + e.getBytesWanted() + "/")
        );
        assertThat(e.getMessage(), endsWith(stoppedNote(limit)));
        // Every object counts for at least 80 bytes, so this bounds the objects that were visited.
        assertThat(e.getBytesWanted(), both(greaterThan(limit)).and(lessThan(2 * limit)));
        assertEquals(limit, e.getByteLimit());
        assertEquals(1L, circuitBreaker.getTrippedCount());
    }

    /**
     * Once the sizing stopped at the limit it read, the result is rejected even if the breaker would accept it by now, charged only
     * what was counted.
     */
    public void testFinalReduceRejectsAStoppedSizingAfterTheLimitIsRaised() throws Exception {
        long limit = ByteSizeValue.ofMb(1).getBytes();
        long raised = ByteSizeValue.ofMb(64).getBytes();
        CircuitBreaker circuitBreaker = new ChildMemoryCircuitBreaker(
            CircuitBreakerMetrics.NOOP,
            new BreakerSettings(CircuitBreaker.REQUEST, limit, 1.0),
            logger,
            newBreakerService(),
            CircuitBreaker.REQUEST
        ) {
            // Raises the limit right after the final reduce read it, like a settings update that arrives while the result is sized.
            @Override
            public long getLimit() {
                long read = super.getLimit();
                setLimitAndOverhead(raised, 1.0);
                return read;
            }
        };
        CircuitBreakingException e = expectSixNestedHistogramsRejected(circuitBreaker);
        assertThat(e.getMessage(), containsString("data for [<reduce_aggs>] would be [" + e.getBytesWanted() + "/"));
        assertThat(e.getMessage(), endsWith(stoppedNote(limit)));
        assertThat(e.getBytesWanted(), both(greaterThan(limit)).and(lessThan(2 * limit)));
        assertEquals(1L, circuitBreaker.getTrippedCount());
    }

    /**
     * A breaker that does nothing when it is told to trip still rejects a result whose sizing stopped.
     */
    public void testFinalReduceRejectsAStoppedSizingWhenTheBreakerDoesNotThrow() throws Exception {
        ByteSizeValue limit = ByteSizeValue.ofMb(between(1, 64));
        // The breaker of the other tests, which trips only on a checked add, with a limit to read.
        CircuitBreaker circuitBreaker = new LimitedBreaker(CircuitBreaker.REQUEST, limit) {
            @Override
            public long getLimit() {
                return limit.getBytes();
            }

            @Override
            public double getOverhead() {
                return 1.0;
            }
        };
        CircuitBreakingException e = expectSixNestedHistogramsRejected(circuitBreaker);
        assertThat(
            e.getMessage(),
            containsString("[request] Data too large, data for [<reduce_aggs>] would be [" + e.getBytesWanted() + "]")
        );
        assertThat(e.getMessage(), endsWith(stoppedNote(limit.getBytes())));
        assertThat(e.getBytesWanted(), both(greaterThan(limit.getBytes())).and(lessThan(2 * limit.getBytes())));
        assertEquals(limit.getBytes(), e.getByteLimit());
    }

    private static String stoppedNote(long limit) {
        return " (sizing the reduced aggregations stopped at [" + limit + "] bytes, so they take more than reported)";
    }

    /**
     * Runs a search with six nested histograms of 100, 200, 1, 400, 100 and 200 keys over a shard without documents, and expects the
     * final reduce to be rejected, to leave the charge held before it and to release that charge when the consumer is closed.
     */
    private CircuitBreakingException expectSixNestedHistogramsRejected(CircuitBreaker circuitBreaker) throws Exception {
        int[] keys = { 100, 200, 1, 400, 100, 200 };
        HistogramAggregationBuilder histograms = null;
        // What a shard without documents sends: histograms without buckets that know which empty buckets to add.
        InternalAggregations shardAggregations = InternalAggregations.EMPTY;
        for (int level = keys.length - 1; level >= 0; level--) {
            HistogramAggregationBuilder histogram = new HistogramAggregationBuilder("l" + level).field("l" + level)
                .interval(1)
                .minDocCount(0)
                .extendedBounds(0, keys[level] - 1);
            histograms = histograms == null ? histogram : histogram.subAggregation(histograms);
            shardAggregations = InternalAggregations.from(
                new InternalHistogram(
                    "l" + level,
                    List.of(),
                    BucketOrder.key(true),
                    0,
                    new InternalHistogram.EmptyBucketInfo(1, 0, 0, keys[level] - 1, shardAggregations),
                    DocValueFormat.RAW,
                    false,
                    null
                )
            );
        }
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(histograms));

        CircuitBreakingException e;
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, 1)) {
            QuerySearchResult result = queryResultWithAggs(0, new TotalHits(0, TotalHits.Relation.EQUAL_TO), shardAggregations);
            consumer.consumeResult(result, () -> {});
            result.decRef();
            long serialized = circuitBreaker.getUsed();
            e = expectThrows(CircuitBreakingException.class, consumer::reduce);
            assertEquals("nothing must stay charged for the result", serialized + Math.round(0.5d * serialized), circuitBreaker.getUsed());
        }
        assertEquals(0L, circuitBreaker.getUsed());
        return e;
    }

    /**
     * The sizing of the reduced aggregations stops only where the breaker is sure to reject them, so a result that it accepts is
     * charged its whole estimate.
     */
    public void testFinalReduceChargesTheWholeEstimateOfAnAcceptedResult() throws Exception {
        int numShards = randomIntBetween(1, 2);
        long estimate = sumEstimate(numShards);
        // A limit that the estimate fills.
        assertEquals(estimate, chargeAfterReduceOfSums(newRequestBreaker(estimate, 1.0), numShards));
        // No limit.
        assertEquals(estimate, chargeAfterReduceOfSums(newRequestBreaker(-1, 1.0), numShards));
        // Counts half of every charge, so the estimate just fits a limit that it is far over.
        assertEquals(estimate, chargeAfterReduceOfSums(newRequestBreaker(estimate / 2 + 1, 0.5), numShards));
    }

    /**
     * A result that takes less than the charge held before the final reduce shrinks that charge, which is not checked. It is sized as a
     * whole even if it is over the limit, as it is here once the limit drops to half its estimate.
     */
    public void testFinalReduceChargesTheWholeEstimateBelowAHeldChargeOverTheLimit() throws Exception {
        long estimate = sumEstimate(1);
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        int numShards = randomIntBetween(20, 40);
        CircuitBreaker circuitBreaker = newRequestBreaker(ByteSizeValue.ofMb(64).getBytes(), 1.0);
        try (
            QueryPhaseResultConsumer consumer = newReducingConsumer(
                searchRequest,
                circuitBreaker,
                numShards,
                () -> circuitBreaker.setLimitAndOverhead(estimate / 2, 1.0)
            )
        ) {
            consumeResultsWithAggs(consumer, numShards);
            assertThat(circuitBreaker.getUsed(), greaterThan(estimate));
            consumer.reduce();
            assertEquals(estimate, circuitBreaker.getUsed());
            assertEquals(0L, circuitBreaker.getTrippedCount());
        }
        assertEquals(0L, circuitBreaker.getUsed());
    }

    /**
     * A result that is sized as a whole and then rejected fails with the message of the breaker, which reports its size, and nothing
     * about a sizing that stopped. One byte over the limit takes no aggregation or list of them over it, so the sizing doesn't stop.
     */
    public void testFinalReduceRejectionOfAWholeEstimateIsTheBreakers() throws Exception {
        int numShards = randomIntBetween(1, 2);
        long estimate = sumEstimate(numShards);
        assertRejectedWithTheBreakersMessage(newRequestBreaker(estimate - 1, 1.0), numShards, estimate);
        // Counts every charge twice.
        assertRejectedWithTheBreakersMessage(newRequestBreaker(2 * estimate - 1, 2.0), numShards, 2 * estimate);
    }

    private void assertRejectedWithTheBreakersMessage(CircuitBreaker circuitBreaker, int numShards, long wanted) throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, numShards)) {
            consumeResultsWithAggs(consumer, numShards);
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, consumer::reduce);
            assertEquals(wanted, e.getBytesWanted());
            assertThat(e.getMessage(), containsString("data for [<reduce_aggs>] would be [" + wanted + "/"));
            assertThat(e.getMessage(), not(containsString("sizing")));
            assertEquals(1L, circuitBreaker.getTrippedCount());
        }
        assertEquals(0L, circuitBreaker.getUsed());
    }

    /** The estimate of the reduced {@code sum} of {@code numShards} shards. */
    private long sumEstimate(int numShards) throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, NoopCircuitBreaker.INSTANCE, numShards)) {
            consumeResultsWithAggs(consumer, numShards);
            return consumer.reduce().aggregations().estimateHeapBytes();
        }
    }

    /** The bytes that {@code circuitBreaker} holds after the final reduce of the {@code sum} of {@code numShards} shards. */
    private long chargeAfterReduceOfSums(CircuitBreaker circuitBreaker, int numShards) throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        long charge;
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, numShards)) {
            consumeResultsWithAggs(consumer, numShards);
            consumer.reduce();
            charge = circuitBreaker.getUsed();
        }
        assertEquals(0L, circuitBreaker.getUsed());
        return charge;
    }

    /**
     * The request breaker as a node has it, which has a limit to read, unlike a {@link LimitedBreaker}.
     */
    private CircuitBreaker newRequestBreaker(long limit, double overhead) {
        return new ChildMemoryCircuitBreaker(
            CircuitBreakerMetrics.NOOP,
            new BreakerSettings(CircuitBreaker.REQUEST, limit, overhead),
            logger,
            newBreakerService(),
            CircuitBreaker.REQUEST
        );
    }

    /** The parent of a request breaker, which never rejects by itself here. */
    private static HierarchyCircuitBreakerService newBreakerService() {
        return new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.builder().put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build(),
            List.of(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
    }

    private QueryPhaseResultConsumer newReducingConsumer(SearchRequest searchRequest, CircuitBreaker circuitBreaker, int numShards) {
        return newReducingConsumer(searchRequest, circuitBreaker, numShards, () -> {});
    }

    private QueryPhaseResultConsumer newReducingConsumer(
        SearchRequest searchRequest,
        CircuitBreaker circuitBreaker,
        int numShards,
        Runnable beforeFinalReduction
    ) {
        return new QueryPhaseResultConsumer(
            searchRequest,
            executor,
            circuitBreaker,
            reducingController(beforeFinalReduction),
            () -> false,
            SearchProgressListener.NOOP,
            numShards,
            e -> {
                throw new AssertionError("unexpected partial merge failure", e);
            }
        );
    }

    private static void consumeResultsWithAggs(QueryPhaseResultConsumer consumer, int numShards) {
        for (int i = 0; i < numShards; i++) {
            QuerySearchResult result = queryResultWithAggs(i);
            consumer.consumeResult(result, () -> {});
            result.decRef();
        }
    }

    /**
     * A controller that reduces with the request's aggregation builders, unlike the one of the other tests, so the reduced aggregations
     * are real. {@code beforeFinalReduction} runs when the final reduction starts, after the reduce charged its estimate.
     */
    private static SearchPhaseController reducingController(Runnable beforeFinalReduction) {
        return new SearchPhaseController((t, agg) -> new AggregationReduceContext.Builder() {
            @Override
            public AggregationReduceContext forPartialReduction(@Nullable Collection<SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForPartial(BigArrays.NON_RECYCLING_INSTANCE, null, t, agg, b -> {}, topHitsToRelease);
            }

            @Override
            public AggregationReduceContext forFinalReduction(@Nullable Collection<SearchHits> topHitsToRelease) {
                beforeFinalReduction.run();
                return new AggregationReduceContext.ForFinal(BigArrays.NON_RECYCLING_INSTANCE, null, t, agg, b -> {}, topHitsToRelease);
            }
        });
    }

    /** Without aggregations nothing is charged, so there is no charge to hand over. */
    public void testNoAggregationChargeToHandOverWithoutAggregations() throws Exception {
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                new SearchRequest("index"),
                executor,
                circuitBreaker,
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                1,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("", 0),
                new SearchShardTarget("node", new ShardId("index", "uuid", 0), null),
                null
            );
            result.topDocs(
                new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
                new DocValueFormat[0]
            );
            result.setShardIndex(0);
            consumer.consumeResult(result, () -> {});
            result.decRef();
            consumer.reduce();

            SearchResponse response = SearchResponseUtils.emptyWithTotalHits(null, 1, 1, 0, 0, List.of(), SearchResponse.Clusters.EMPTY);
            consumer.transferAggregationChargeTo(response);
            assertFalse(response.hasAggregationCharge());
            assertEquals(0L, circuitBreaker.getUsed());
            assertTrue(response.decRef());
        }
    }

    public void testConcurrentConsumeAndCloseDiscardsLateResults() {
        // repeated because a single round usually misses the window below
        for (int round = 0; round < 50; round++) {
            int numShards = randomIntBetween(2, 8);
            SearchRequest searchRequest = new SearchRequest("index");
            searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
            CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));

            // One expected result per shard, so batchReduceSize is numShards and no partial merge is ever queued.
            // A merge still running at close is a separate, pre-existing problem.
            List<QuerySearchResult> shardResults = new ArrayList<>(numShards);
            for (int i = 0; i < numShards; i++) {
                shardResults.add(queryResultWithAggs(i));
            }

            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                circuitBreaker,
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                numShards,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            );

            // the check inside consume's lock only matters when a close lands between the unlocked check and the
            // lock, where the consume charges the breaker and then hits the buffer doClose already released
            startInParallel(numShards + 1, i -> {
                if (i == numShards) {
                    consumer.close();
                } else {
                    consumer.consumeResult(shardResults.get(i), () -> {});
                }
            });

            assertEquals("nothing may stay charged to the breaker", 0L, circuitBreaker.getUsed());
            for (QuerySearchResult result : shardResults) {
                assertNull("every result must have released its aggregations", result.aggregations());
                result.decRef();
                assertFalse(result.hasReferences());
            }
        }
    }

    public void testBatchedPartialResultIsReleasedOnceBeforeOrAfterClose() {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));

        QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
            searchRequest,
            executor,
            NoopCircuitBreaker.INSTANCE,
            searchPhaseController,
            () -> false,
            SearchProgressListener.NOOP,
            2,
            e -> {
                throw new AssertionError("unexpected partial merge failure", e);
            }
        );

        AtomicInteger released = new AtomicInteger();
        consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), countingMergeResult(released));
        assertEquals("a result added before close is still needed by the reduce", 0, released.get());

        consumer.close();
        assertEquals("close must release what it collected", 1, released.get());

        // a node response for the batched path lands after the failed phase closed the consumer
        consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), countingMergeResult(released));
        assertEquals("a result arriving after close must be released too", 2, released.get());
    }

    public void testFinalReduceWithOnlyBatchedResultsWithoutAggregations() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        int nodeResponses = randomIntBetween(1, 10);
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));

        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                circuitBreaker,
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                nodeResponses,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            for (int i = 0; i < nodeResponses; i++) {
                consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), emptyMergeResult());
            }

            assertNull(consumer.reduce().aggregations());
        }
        assertEquals("empty node responses must not leave a charge", 0L, circuitBreaker.getUsed());
    }

    /**
     * Node responses without aggregations, from nodes whose shards all failed or were skipped, must not change the reduced aggregations.
     */
    public void testFinalReduceIgnoresBatchedResultsWithoutAggregations() throws Exception {
        SearchRequest originalRequest = new SearchRequest("index");
        originalRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        // from three shard results on, the first ones are partially reduced into a local merge result
        originalRequest.setBatchedReduceSize(2);
        SearchRequest searchRequest = randomBoolean() ? originalRequest : withoutFinalReduce(originalRequest);
        int shards = randomIntBetween(0, 5);
        // without buffered shard results, a node response has to carry the aggregations
        boolean batchedWithAggs = shards == 0 || randomBoolean();
        int emptyResponses = randomIntBetween(1, 10);
        double batchedSum = randomDoubleBetween(1, 100, true);
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));

        // the buffered shards plus one shard per node response
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, shards + 1 + emptyResponses)) {
            CountDownLatch consumed = new CountDownLatch(shards);
            for (int i = 0; i < shards; i++) {
                QuerySearchResult result = queryResultWithAggs(i);
                consumer.consumeResult(result, consumed::countDown);
                result.decRef();
            }
            assertTrue(consumed.await(10, TimeUnit.SECONDS));

            List<QueryPhaseResultConsumer.MergeResult> nodeResults = new ArrayList<>();
            for (int i = 0; i < emptyResponses; i++) {
                nodeResults.add(emptyMergeResult());
            }
            if (batchedWithAggs) {
                consumePartiallyReducedResult(consumer, shards);
                nodeResults.add(mergeResultOf(new Sum("test", batchedSum, DocValueFormat.RAW, Map.of())));
            }
            Collections.shuffle(nodeResults, random());
            for (QueryPhaseResultConsumer.MergeResult nodeResult : nodeResults) {
                consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), nodeResult);
            }

            InternalAggregations reduced = consumer.reduce().aggregations();
            Sum sum = reduced.get("test");
            assertEquals(shards + (batchedWithAggs ? batchedSum : 0), sum.value(), 1e-9);
            assertEquals(reduced.estimateHeapBytes(), circuitBreaker.getUsed());
        }
        assertEquals(0L, circuitBreaker.getUsed());
    }

    /**
     * Reducing a single terms result resets its doc count error, unless a data node partially reduced it. Then the error must survive
     * the reduce on the coordinator, also when that reduce isn't final and the node's response is the only one with aggregations.
     */
    public void testDocCountErrorOfSingleTermsResult() throws Exception {
        SearchRequest finalReduceRequest = new SearchRequest("index");
        finalReduceRequest.source(new SearchSourceBuilder().aggregation(new TermsAggregationBuilder("terms").field("f")));
        long docCountError = randomLongBetween(1, 100);
        for (SearchRequest searchRequest : List.of(finalReduceRequest, withoutFinalReduce(finalReduceRequest))) {
            String finalReduce = "final reduce [" + searchRequest.isFinalReduce() + "]";
            assertEquals(
                "batched, " + finalReduce,
                Long.valueOf(docCountError),
                reduceSingleTermsResult(searchRequest, true, between(0, 5), docCountError)
            );
            assertEquals("unbatched, " + finalReduce, Long.valueOf(0), reduceSingleTermsResult(searchRequest, false, 0, docCountError));
            // node responses without aggregations don't mark the reduce as batched
            assertEquals(
                "unbatched with empty node responses, " + finalReduce,
                Long.valueOf(0),
                reduceSingleTermsResult(searchRequest, false, between(1, 5), docCountError)
            );
        }
    }

    private Long reduceSingleTermsResult(SearchRequest searchRequest, boolean batched, int emptyResponses, long docCountError)
        throws Exception {
        CircuitBreaker circuitBreaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        LongTerms terms = new LongTerms(
            "terms",
            BucketOrder.key(true),
            BucketOrder.count(false),
            1,
            1,
            Map.of(),
            DocValueFormat.RAW,
            // the error is only kept when the node returned shard_size buckets
            1,
            false,
            0,
            List.of(new LongTerms.Bucket(1, 10, InternalAggregations.EMPTY, false, 0, DocValueFormat.RAW)),
            docCountError
        );

        Long reducedDocCountError;
        try (QueryPhaseResultConsumer consumer = newReducingConsumer(searchRequest, circuitBreaker, 1 + emptyResponses)) {
            List<QueryPhaseResultConsumer.MergeResult> nodeResults = new ArrayList<>();
            for (int i = 0; i < emptyResponses; i++) {
                nodeResults.add(emptyMergeResult());
            }
            if (batched) {
                consumePartiallyReducedResult(consumer, 0);
                nodeResults.add(mergeResultOf(terms));
            } else {
                QuerySearchResult result = new QuerySearchResult(
                    new ShardSearchContextId("", 0),
                    new SearchShardTarget("node", new ShardId("index", "uuid", 0), null),
                    null
                );
                result.topDocs(
                    new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
                    new DocValueFormat[0]
                );
                result.aggregations(InternalAggregations.from(List.of(terms)));
                result.setShardIndex(0);
                consumer.consumeResult(result, () -> {});
                result.decRef();
            }
            Collections.shuffle(nodeResults, random());
            for (QueryPhaseResultConsumer.MergeResult nodeResult : nodeResults) {
                consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), nodeResult);
            }

            InternalAggregations reduced = consumer.reduce().aggregations();
            assertEquals(reduced.estimateHeapBytes(), circuitBreaker.getUsed());
            reducedDocCountError = reduced.<LongTerms>get("terms").getDocCountError();
        }
        assertEquals(0L, circuitBreaker.getUsed());
        return reducedDocCountError;
    }

    // with several clusters and ccs_minimize_roundtrips, each cluster skips the final reduce and the merging node does it
    private static SearchRequest withoutFinalReduce(SearchRequest request) {
        return SearchRequest.subSearchRequest(
            new TaskId("n", 1),
            request,
            new String[] { "index" },
            request.indicesOptions(),
            "remote",
            0,
            false
        );
    }

    // a data node returns its shards as partially reduced results, with the top docs and aggregations in its merge result
    private static void consumePartiallyReducedResult(QueryPhaseResultConsumer consumer, int shardIndex) {
        QuerySearchResult result = new QuerySearchResult(
            new ShardSearchContextId("", shardIndex),
            new SearchShardTarget("node", new ShardId("index", "uuid", shardIndex), null),
            null
        );
        result.setShardIndex(shardIndex);
        result.markAsPartiallyReduced();
        consumer.consumeResult(result, () -> {});
        result.decRef();
    }

    private static QueryPhaseResultConsumer.MergeResult mergeResultOf(InternalAggregation aggregation) {
        InternalAggregations aggs = InternalAggregations.from(List.of(aggregation));
        return new QueryPhaseResultConsumer.MergeResult(
            List.of(),
            null,
            DelayableWriteable.referencing(aggs),
            DelayableWriteable.getUncompressedSerializedSize(aggs)
        );
    }

    private static QueryPhaseResultConsumer.MergeResult emptyMergeResult() {
        return new QueryPhaseResultConsumer.MergeResult(List.of(), null, null, 0L);
    }

    public void testBatchedTopHitsFromOldConnectionAreReleasedOnDiscard() throws IOException {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new TopHitsAggregationBuilder("th").size(1)).size(0));

        QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
            searchRequest,
            executor,
            NoopCircuitBreaker.INSTANCE,
            searchPhaseController,
            () -> false,
            SearchProgressListener.NOOP,
            2,
            e -> {
                throw new AssertionError("unexpected partial merge failure", e);
            }
        );

        QueryPhaseResultConsumer.MergeResult drainedOnClose = mergeResultFromOldConnection();
        SearchHits drainedHits = topHitsOf(drainedOnClose);
        consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), drainedOnClose);
        assertTrue("a result added before close is still needed by the reduce", drainedHits.hasReferences());

        consumer.close();
        assertFalse("close must release the hits the referencing wrapper leaves behind", drainedHits.hasReferences());

        QueryPhaseResultConsumer.MergeResult arrivingAfterClose = mergeResultFromOldConnection();
        SearchHits lateHits = topHitsOf(arrivingAfterClose);
        consumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), arrivingAfterClose);
        assertFalse("a result arriving after close must be released too", lateHits.hasReferences());
    }

    // MergeResult.readFrom below batched_query_execution_delayable_writeable is the only production site that
    // produces a referencing wrapper, so the fixture goes through the wire rather than building one by hand
    private QueryPhaseResultConsumer.MergeResult mergeResultFromOldConnection() throws IOException {
        TransportVersion version = TransportVersionUtils.randomVersionNotSupporting(BATCHED_QUERY_EXECUTION_DELAYABLE_WRITEABLE);
        TopDocsAndMaxScore topDocs = new TopDocsAndMaxScore(
            new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, 1.0f) }),
            1.0f
        );
        SearchHit hit = new SearchHit(0, "id");
        hit.sourceRef(Source.fromMap(Map.of("f", "v"), XContentType.JSON).internalSourceRef());
        hit.score(1.0f);
        SearchHits sent = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0f);
        InternalAggregations aggs = InternalAggregations.from(List.of(new InternalTopHits("th", 0, 1, topDocs, sent, Map.of())));

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        try {
            // the pre-batched branch of writeAggs writes a referencing wrapper out as a plain tree and releases nothing
            new QueryPhaseResultConsumer.MergeResult(List.of(), null, DelayableWriteable.referencing(aggs), 0L).writeTo(out);
        } finally {
            sent.decRef();
        }
        try (StreamInput in = out.bytes().streamInput()) {
            in.setTransportVersion(version);
            return QueryPhaseResultConsumer.MergeResult.readFrom(new NamedWriteableAwareStreamInput(in, writableRegistry()));
        }
    }

    private static SearchHits topHitsOf(QueryPhaseResultConsumer.MergeResult mergeResult) {
        SearchHits hits = mergeResult.reducedAggs().expand().<InternalTopHits>get("th").getHits();
        assertTrue("the round-trip must hand back pooled hits, otherwise nothing is at risk", hits.isPooled());
        return hits;
    }

    private static QueryPhaseResultConsumer.MergeResult countingMergeResult(AtomicInteger released) {
        var reducedAggs = new DelegatingDelayableWriteable<InternalAggregations>(() -> null) {
            @Override
            public void close() {
                released.incrementAndGet();
            }
        };
        return new QueryPhaseResultConsumer.MergeResult(List.of(), null, reducedAggs, 0L);
    }

    /**
     * The docs each shard matched weigh the merge, until a shard runs with hit counting disabled, as later shards of a sorted
     * search do once enough hits are counted: from then on every consumed shard counts as one result.
     */
    public void testDocsMatchedAreUnknownOnceAShardDoesNotCountHits() {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        int shards = between(2, 5);
        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                newLimitedBreaker(ByteSizeValue.ofMb(64)),
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                shards + 1,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            consumer.mergeLoad(new QueryLoad().charging((nanos, cpuNanos, finishNanos) -> {}));
            long[] counts = new long[shards];
            for (int i = 0; i < shards; i++) {
                counts[i] = randomLongBetween(0, 1000);
                QuerySearchResult result = queryResultWithAggs(i, new TotalHits(counts[i], TotalHits.Relation.EQUAL_TO));
                consumer.consumeResult(result, () -> {});
                result.decRef();
            }
            for (int i = 0; i < shards; i++) {
                assertThat(consumer.docsMatched(new ShardId("index", "uuid", i)), equalTo(counts[i]));
            }

            QuerySearchResult uncounted = queryResultWithAggs(shards, Lucene.TOTAL_HITS_GREATER_OR_EQUAL_TO_ZERO);
            consumer.consumeResult(uncounted, () -> {});
            uncounted.decRef();
            for (int i = 0; i <= shards; i++) {
                assertThat(consumer.docsMatched(new ShardId("index", "uuid", i)), equalTo(1L));
            }
            assertThat("not consumed yet", consumer.docsMatched(new ShardId("index", "uuid", shards + 1)), equalTo(0L));
        }
    }

    /**
     * A merge task charges its merge before it completes the shards it merged, as the last of them may complete the request,
     * which then reports the merge load before the pool charges the task.
     */
    public void testMergeIsChargedBeforeItCompletesItsShards() throws Exception {
        long mergeNanos = TimeUnit.MILLISECONDS.toNanos(1);
        CircuitBreaker breaker = new NoopCircuitBreaker(CircuitBreaker.REQUEST) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (Thread.currentThread() instanceof EsExecutors.EsThread) {
                    spin(mergeNanos);
                }
            }
        };
        ExecutorService trackingExecutor = EsExecutors.newFixed(
            "tracking",
            1,
            10,
            EsExecutors.daemonThreadFactory("test", "tracking"),
            threadPool.getThreadContext(),
            TaskTrackingConfig.builder().trackExecutionTime(0.3).attributeTaskLoad().build()
        );
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        searchRequest.setBatchedReduceSize(2);
        QueryLoad load = new QueryLoad();
        AtomicLong loadWhenCompleted = new AtomicLong(-1);
        CountDownLatch completed = new CountDownLatch(1);
        try (
            QueryPhaseResultConsumer consumer = new QueryPhaseResultConsumer(
                searchRequest,
                trackingExecutor,
                breaker,
                reducingController(() -> {}),
                () -> false,
                SearchProgressListener.NOOP,
                4,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            consumer.mergeLoad(load.charging((nanos, cpuNanos, finishNanos) -> {}));
            // the third result forks a merge of the first two, which then completes the third
            for (int i = 0; i < 3; i++) {
                QuerySearchResult result = queryResultWithAggs(i);
                consumer.consumeResult(result, i < 2 ? () -> {} : () -> {
                    loadWhenCompleted.set(load.snapshot().loadNanos());
                    completed.countDown();
                });
                result.decRef();
            }
            assertTrue(completed.await(10, TimeUnit.SECONDS));
            assertThat(loadWhenCompleted.get(), greaterThanOrEqualTo(mergeNanos));
        } finally {
            terminate(trackingExecutor);
        }
    }

    private static QuerySearchResult queryResultWithAggs(int shardIndex) {
        return queryResultWithAggs(shardIndex, new TotalHits(0, TotalHits.Relation.EQUAL_TO));
    }

    private static QuerySearchResult queryResultWithAggs(int shardIndex, TotalHits totalHits) {
        return queryResultWithAggs(
            shardIndex,
            totalHits,
            InternalAggregations.from(List.of(new Sum("test", 1.0D, DocValueFormat.RAW, Map.of())))
        );
    }

    private static QuerySearchResult queryResultWithAggs(int shardIndex, TotalHits totalHits, InternalAggregations aggregations) {
        QuerySearchResult result = new QuerySearchResult(
            new ShardSearchContextId("", shardIndex),
            new SearchShardTarget("node", new ShardId("index", "uuid", shardIndex), null),
            null
        );
        result.topDocs(new TopDocsAndMaxScore(new TopDocs(totalHits, new ScoreDoc[0]), Float.NaN), new DocValueFormat[0]);
        result.aggregations(aggregations);
        result.setShardIndex(shardIndex);
        return result;
    }

    /**
     * A remote reduction failure must complete callbacks held by a coordinator reduction that has not run yet.
     */
    public void testRemoteReductionFailureWithPendingMerge() {
        assertPendingMergeCompletes(true);
    }

    /**
     * Checks that the same queued reduction completes normally without a remote failure.
     */
    public void testPendingMergeWithoutRemoteFailure() {
        assertPendingMergeCompletes(false);
    }

    /**
     * A callback failure after the merge worker has selected its next task must cancel that task and complete its callback.
     */
    public void testMergeCallbackFailureCancelsCurrentMerge() {
        assertMergeCallbackFailureCancelsCurrentMerge(false);
    }

    /**
     * The next merge must retain its buffer until it starts so cancellation after a callback failure can release the buffered aggregations.
     */
    public void testMergeCallbackFailureReleasesCurrentMergeBuffer() {
        assertMergeCallbackFailureCancelsCurrentMerge(true);
    }

    private void assertMergeCallbackFailureCancelsCurrentMerge(boolean withAggregations) {
        var taskQueue = new DeterministicTaskQueue();
        var request = new SearchRequest("index");
        request.setBatchedReduceSize(2);
        if (withAggregations) {
            request.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("sum")));
        }
        var completedShards = new AtomicInteger();
        var callbackFailure = new RuntimeException("simulated callback failure");
        var mergeFailure = new AtomicReference<Exception>();
        var results = new ArrayList<QuerySearchResult>();
        try (
            var consumer = new QueryPhaseResultConsumer(
                request,
                taskQueue.getThreadPool().executor(ThreadPool.Names.SEARCH),
                NoopCircuitBreaker.INSTANCE,
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                4,
                mergeFailure::set
            )
        ) {
            for (int i = 0; i < 4; i++) {
                var target = new SearchShardTarget("node", new ShardId("index", "uuid", i), null);
                var result = new QuerySearchResult(new ShardSearchContextId("", i), target, null);
                results.add(result);
                try {
                    result.setShardIndex(i);
                    result.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
                        new DocValueFormat[0]
                    );
                    if (withAggregations) {
                        result.aggregations(InternalAggregations.EMPTY);
                    }
                    final int shardIndex = i;
                    consumer.consumeResult(result, () -> {
                        completedShards.incrementAndGet();
                        if (shardIndex == 2) {
                            throw callbackFailure;
                        }
                    });
                } finally {
                    result.decRef();
                }
            }

            assertEquals(2, completedShards.get());
            taskQueue.runAllRunnableTasks();
            assertFalse(taskQueue.hasRunnableTasks());
            assertEquals("the selected merge task's callback must be completed", 4, completedShards.get());
            assertSame(callbackFailure, mergeFailure.get());
            assertSame(callbackFailure, expectThrows(RuntimeException.class, consumer::reduce));
            if (withAggregations) {
                assertNull("the selected merge task's buffer must be released", results.get(2).aggregations());
            }
        }
    }

    private void assertPendingMergeCompletes(boolean failRemoteReduction) {
        var taskQueue = new DeterministicTaskQueue();
        var request = new SearchRequest("index");
        request.setBatchedReduceSize(2);
        var completedShards = new AtomicInteger();
        var remoteFailure = new EsRejectedExecutionException("remote partial reduction rejected");
        try (
            var consumer = new QueryPhaseResultConsumer(
                request,
                taskQueue.getThreadPool().executor(ThreadPool.Names.SEARCH),
                NoopCircuitBreaker.INSTANCE,
                searchPhaseController,
                () -> false,
                SearchProgressListener.NOOP,
                4,
                e -> {
                    throw new AssertionError("unexpected local reduction failure", e);
                }
            )
        ) {
            for (int i = 0; i < 4; i++) {
                if (i == 3) {
                    assertEquals(2, completedShards.get());
                    assertTrue(taskQueue.hasRunnableTasks());
                    if (failRemoteReduction) {
                        // Mirror SearchQueryThenFetchAsyncAction.handleResponse when a batched response carries a reduction failure.
                        // The deterministic executor keeps the coordinator's local merge pending until that response arrives.
                        consumer.setFailure(remoteFailure);
                    }
                }
                var target = new SearchShardTarget("node", new ShardId("index", "uuid", i), null);
                var result = new QuerySearchResult(new ShardSearchContextId("", i), target, null);
                try {
                    result.setShardIndex(i);
                    result.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
                        new DocValueFormat[0]
                    );
                    consumer.consumeResult(result, completedShards::incrementAndGet);
                } finally {
                    result.decRef();
                }
            }

            taskQueue.runAllRunnableTasks();
            assertFalse(taskQueue.hasRunnableTasks());
            assertEquals("all shard callbacks must complete after the reduction executor drains", 4, completedShards.get());
            if (failRemoteReduction) {
                assertSame(remoteFailure, expectThrows(EsRejectedExecutionException.class, consumer::reduce));
            }
        }
    }

    /**
     * Adds batches with a high simulated size, expecting the CB to trip before deserialization.
     */
    public void testBatchedEstimateSizeTooBig() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("sum")));

        var aggCount = randomIntBetween(1, 10);
        var circuitBreakerLimit = ByteSizeValue.ofMb(256);
        var circuitBreaker = newLimitedBreaker(circuitBreakerLimit);
        // More than what the CircuitBreaker should allow
        long aggregationEstimatedSize = (long) (circuitBreakerLimit.getBytes() * 1.05 / aggCount);

        try (
            QueryPhaseResultConsumer queryPhaseResultConsumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                circuitBreaker,
                searchPhaseController,
                () -> false,
                new SearchProgressListener() {},
                10,
                e -> {}
            )
        ) {
            for (int i = 0; i < aggCount; i++) {
                // Add a dummy merge result with a high estimated size
                var mergeResult = new QueryPhaseResultConsumer.MergeResult(List.of(), null, new DelegatingDelayableWriteable<>(() -> {
                    fail("This shouldn't be called");
                    return null;
                }), aggregationEstimatedSize);
                queryPhaseResultConsumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), mergeResult);
            }

            try {
                queryPhaseResultConsumer.reduce();
                fail("Expecting a circuit breaking exception to be thrown");
            } catch (CircuitBreakingException e) {
                // The last merge result estimate should break
                assertThat(e.getBytesWanted(), equalTo(aggregationEstimatedSize));
            }
        }
    }

    /**
     * Adds batches with a high simulated size, expecting the CB to trip before deserialization.
     * <p>
     *     Similar to {@link #testBatchedEstimateSizeTooBig()}, but this tests the extra size
     * </p>
     */
    public void testBatchedEstimateSizeTooBigAfterDeserialization() throws Exception {
        SearchRequest searchRequest = new SearchRequest("index");
        searchRequest.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("sum")));

        var aggCount = randomIntBetween(1, 10);
        var circuitBreakerLimit = ByteSizeValue.ofMb(256);
        var circuitBreaker = newLimitedBreaker(circuitBreakerLimit);
        // Less than the CB, but more after the 1.5x
        long aggregationEstimatedSize = (long) (circuitBreakerLimit.getBytes() * 0.75 / aggCount);
        long totalAggregationsEstimatedSize = aggregationEstimatedSize * aggCount;

        try (
            QueryPhaseResultConsumer queryPhaseResultConsumer = new QueryPhaseResultConsumer(
                searchRequest,
                executor,
                circuitBreaker,
                searchPhaseController,
                () -> false,
                new SearchProgressListener() {},
                10,
                e -> {}
            )
        ) {
            for (int i = 0; i < aggCount; i++) {
                // Add a dummy merge result with a high estimated size
                var mergeResult = new QueryPhaseResultConsumer.MergeResult(List.of(), null, new DelegatingDelayableWriteable<>(() -> {
                    fail("This shouldn't be called");
                    return null;
                }), aggregationEstimatedSize);
                queryPhaseResultConsumer.addBatchedPartialResult(new SearchPhaseController.TopDocsStats(0), mergeResult);
            }

            try {
                queryPhaseResultConsumer.reduce();
                fail("Expecting a circuit breaking exception to be thrown");
            } catch (CircuitBreakingException e) {
                assertThat(circuitBreaker.getUsed(), greaterThanOrEqualTo(aggregationEstimatedSize));
                // A final +0.5x is added to account for the serialized->deserialized extra size
                assertThat(e.getBytesWanted(), equalTo(Math.round(totalAggregationsEstimatedSize * 0.5)));
            }
        }
    }

    /**
     * After partial merges on the coordinating node, the final reduce must only add its 0.5x estimate on top of what is
     * already charged: the partial merge result is charged once, when it replaces the estimate of the merge. The charge is
     * read when the final aggregation reduce starts, so it doesn't depend on how the reduced result is charged afterwards.
     */
    public void testFinalReduceDoesNotChargePartialMergeResultTwice() throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        AtomicLong chargedAtFinalReduce = new AtomicLong(-1);
        int numShards = randomIntBetween(3, 10);
        SearchRequest request = new SearchRequest("index");
        request.source(new SearchSourceBuilder().aggregation(new SumAggregationBuilder("test")));
        request.setBatchedReduceSize(2);

        try (
            QueryPhaseResultConsumer consumer = newReducingConsumer(
                request,
                breaker,
                numShards,
                () -> chargedAtFinalReduce.set(breaker.getUsed())
            )
        ) {
            CountDownLatch latch = new CountDownLatch(numShards);
            for (int i = 0; i < numShards; i++) {
                QuerySearchResult result = queryResultWithAggs(i);
                consumer.consumeResult(result, latch::countDown);
                result.decRef();
            }
            assertTrue(latch.await(10, TimeUnit.SECONDS));
            assertThat("partial merges must have run", consumer.getNumReducePhases(), greaterThan(0));

            long chargedBeforeReduce = breaker.getUsed();
            consumer.reduce();
            assertEquals(chargedBeforeReduce + Math.round(0.5d * chargedBeforeReduce), chargedAtFinalReduce.get());
        }
    }

    /**
     * Exercises {@link QueryPhaseResultConsumer} with real {@link InternalTopHits} reductions (production-shaped
     * {@link AggregationReduceContext}) and verifies pooled per-shard {@link SearchHits} are released after the
     * coordinator builds a {@link SearchResponse} and drops its reference.
     */
    public void testTopHitsShardSearchHitsReleasedAfterSearchResponseDecRef() throws Exception {
        final String aggName = "th";
        SearchPhaseController productionLikeController = new SearchPhaseController((t, agg) -> new AggregationReduceContext.Builder() {
            @Override
            public AggregationReduceContext forPartialReduction(
                @Nullable Collection<org.elasticsearch.search.SearchHits> topHitsToRelease
            ) {
                return new AggregationReduceContext.ForPartial(BigArrays.NON_RECYCLING_INSTANCE, null, t, agg, b -> {}, topHitsToRelease);
            }

            @Override
            public AggregationReduceContext forFinalReduction(@Nullable Collection<org.elasticsearch.search.SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForFinal(BigArrays.NON_RECYCLING_INSTANCE, null, t, agg, b -> {}, topHitsToRelease);
            }
        });

        int numShards = 3;
        SearchRequest request = new SearchRequest("index");
        request.source(new SearchSourceBuilder().aggregation(new TopHitsAggregationBuilder(aggName).size(1)).size(0));
        request.setBatchedReduceSize(2);

        List<SearchHits> shardHitsToTrack = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(numShards);
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = productionLikeController.newSearchPhaseResults(
                executor,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                request,
                numShards,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            for (int i = 0; i < numShards; i++) {
                SearchShardTarget searchShardTarget = new SearchShardTarget("node", new ShardId("index", "uuid", i), null);
                QuerySearchResult querySearchResult = new QuerySearchResult(new ShardSearchContextId("", i), searchShardTarget, null);
                try {
                    SearchHit hit = new SearchHit(0, "id-" + i);
                    hit.sourceRef(Source.fromMap(Map.of("f", "v"), XContentType.JSON).internalSourceRef());
                    hit.score(1.0f);
                    SearchHits searchHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0f);
                    assertTrue(searchHits.isPooled());
                    shardHitsToTrack.add(searchHits);

                    TopDocsAndMaxScore topDocsAndMaxScore = new TopDocsAndMaxScore(
                        new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, 1.0f) }),
                        1.0f
                    );
                    InternalTopHits internalTopHits = new InternalTopHits(aggName, 0, 1, topDocsAndMaxScore, searchHits, null);
                    querySearchResult.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
                        new DocValueFormat[0]
                    );
                    querySearchResult.aggregations(InternalAggregations.from(Collections.singletonList(internalTopHits)));
                    querySearchResult.setShardIndex(i);
                    querySearchResult.size(0);
                    consumer.consumeResult(querySearchResult, latch::countDown);
                } finally {
                    querySearchResult.decRef();
                }
            }
            assertTrue(latch.await(10, TimeUnit.SECONDS));

            SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
            assertNotNull(reduce.aggregations());
            InternalTopHits reducedTopHits = reduce.aggregations().get(aggName);
            assertNotNull(reducedTopHits);
            assertThat(reducedTopHits.getHits().getHits().length, equalTo(1));

            SearchResponseSections sections = reduce.buildResponse(SearchHits.EMPTY_WITH_TOTAL_HITS, Collections.emptyList(), null);
            SearchResponse response = new SearchResponse(
                sections,
                null,
                numShards,
                numShards,
                0,
                0,
                List.of(),
                List.of(),
                SearchResponse.Clusters.EMPTY,
                null,
                null,
                null
            );
            try {
                assertNotNull(response.getAggregations());
            } finally {
                response.decRef();
            }
        }

        for (SearchHits shardHits : shardHitsToTrack) {
            assertFalse(shardHits.hasReferences());
        }
    }

    /**
     * A fetch-phase abort can skip response construction after query reduction has handed off its top_hits.
     * Search failure must still release the hits created by both partial and final reductions.
     */
    public void testTopHitsReleasedWhenFetchPhaseFailsBeforeBuildingResponse() throws Exception {
        final String aggName = "th";
        SearchPhaseController productionLikeController = new SearchPhaseController((t, agg) -> new AggregationReduceContext.Builder() {
            @Override
            public AggregationReduceContext forPartialReduction(@Nullable Collection<SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForPartial(BigArrays.NON_RECYCLING_INSTANCE, null, t, agg, b -> {}, topHitsToRelease);
            }

            @Override
            public AggregationReduceContext forFinalReduction(@Nullable Collection<SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForFinal(BigArrays.NON_RECYCLING_INSTANCE, null, t, agg, b -> {}, topHitsToRelease);
            }
        });

        int numShards = 3;
        SearchRequest request = new SearchRequest("index");
        request.source(new SearchSourceBuilder().aggregation(new TopHitsAggregationBuilder(aggName).size(1)).size(0));
        request.setBatchedReduceSize(2);

        List<SearchHits> shardHitsToTrack = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(numShards);
        try (
            SearchPhaseResults<SearchPhaseResult> consumer = productionLikeController.newSearchPhaseResults(
                executor,
                NoopCircuitBreaker.INSTANCE,
                () -> false,
                SearchProgressListener.NOOP,
                request,
                numShards,
                e -> {
                    throw new AssertionError("unexpected partial merge failure", e);
                }
            )
        ) {
            for (int i = 0; i < numShards; i++) {
                SearchShardTarget searchShardTarget = new SearchShardTarget("node", new ShardId("index", "uuid", i), null);
                QuerySearchResult querySearchResult = new QuerySearchResult(new ShardSearchContextId("", i), searchShardTarget, null);
                try {
                    SearchHit hit = new SearchHit(0, "id-" + i);
                    hit.sourceRef(Source.fromMap(Map.of("f", "v"), XContentType.JSON).internalSourceRef());
                    hit.score(1.0f);
                    SearchHits searchHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0f);
                    assertTrue(searchHits.isPooled());
                    shardHitsToTrack.add(searchHits);

                    TopDocsAndMaxScore topDocsAndMaxScore = new TopDocsAndMaxScore(
                        new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(0, 1.0f) }),
                        1.0f
                    );
                    InternalTopHits internalTopHits = new InternalTopHits(aggName, 0, 1, topDocsAndMaxScore, searchHits, null);
                    querySearchResult.topDocs(
                        new TopDocsAndMaxScore(new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]), Float.NaN),
                        new DocValueFormat[0]
                    );
                    querySearchResult.aggregations(InternalAggregations.from(Collections.singletonList(internalTopHits)));
                    querySearchResult.setShardIndex(i);
                    querySearchResult.size(0);
                    consumer.consumeResult(querySearchResult, latch::countDown);
                } finally {
                    querySearchResult.decRef();
                }
            }
            assertTrue(latch.await(10, TimeUnit.SECONDS));

            SearchPhaseController.ReducedQueryPhase reduce = consumer.reduce();
            assertNotNull(reduce.aggregations());
            InternalTopHits reducedTopHits = reduce.aggregations().get(aggName);
            assertNotNull(reducedTopHits);
            assertThat(reducedTopHits.getHits().getHits().length, equalTo(1));

            // A failed fetch can terminate the search before buildResponse is called.
            List<SearchHits> ownedHits = List.copyOf(reduce.topHitsToRelease());
            assertFalse(ownedHits.isEmpty());
            assertTrue(ownedHits.stream().allMatch(SearchHits::isPooled));
            // The production transition skips this supplier on fatal shard failures. MockSearchPhaseContext
            // normally always invokes it, so explicitly simulate the abort, as FetchSearchPhaseTests does.
            MockSearchPhaseContext context = new MockSearchPhaseContext(numShards) {
                @Override
                public void executeNextPhase(String currentPhase, Supplier<SearchPhase> nextPhaseSupplier) {
                    onPhaseFailure(currentPhase, "simulated fetch failure", new RuntimeException("simulated fetch failure"));
                }
            };
            context.addReleasable(consumer);
            try {
                new FetchSearchPhase(consumer, null, context, reduce).run();
                assertNotNull(context.phaseFailure.get());
                assertNull(context.searchResponse.get());
                assertTrue(((QueryPhaseResultConsumer) consumer).isClosed());
                for (SearchHits hits : ownedHits) {
                    assertFalse("top_hits must be released when fetch fails before building a response", hits.hasReferences());
                }
            } finally {
                // Release any leaked references so the failing assertion does not also trigger leak-tracker failures.
                for (SearchHits hits : ownedHits) {
                    if (hits.hasReferences()) {
                        hits.decRef();
                    }
                }
                context.results.close();
            }
        }

        for (SearchHits shardHits : shardHitsToTrack) {
            assertFalse(shardHits.hasReferences());
        }
    }

    /**
     * DelayableWriteable that delegates expansion to a supplier.
     */
    private static class DelegatingDelayableWriteable<T extends Writeable> extends DelayableWriteable<T> {
        private final Supplier<T> supplier;

        private DelegatingDelayableWriteable(Supplier<T> supplier) {
            this.supplier = supplier;
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("Not to be called");
        }

        @Override
        public T expand() {
            return supplier.get();
        }

        @Override
        public Serialized<T> asSerialized(Reader<T> reader, NamedWriteableRegistry registry) {
            throw new UnsupportedOperationException("Not to be called");
        }

        @Override
        public boolean isSerialized() {
            return true;
        }

        @Override
        public long getUncompressedSerializedSize() {
            return 0;
        }

        @Override
        public void close() {
            // noop
        }
    }

    private static class ThrowingSearchProgressListener extends SearchProgressListener {
        private final AtomicInteger onQueryResult = new AtomicInteger(0);
        private final AtomicInteger onPartialReduce = new AtomicInteger(0);
        private final AtomicInteger onFinalReduce = new AtomicInteger(0);

        @Override
        protected void onListShards(
            List<SearchShard> shards,
            Map<String, Integer> skippedByClusterAlias,
            SearchResponse.Clusters clusters,
            boolean fetchPhase,
            TransportSearchAction.SearchTimeProvider timeProvider
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void onQueryResult(int shardIndex, QuerySearchResult queryResult) {
            onQueryResult.incrementAndGet();
            throw new UnsupportedOperationException();
        }

        @Override
        protected void onPartialReduce(List<SearchShard> shards, TotalHits totalHits, InternalAggregations aggs, int reducePhase) {
            onPartialReduce.incrementAndGet();
            throw new UnsupportedOperationException();
        }

        @Override
        protected void onFinalReduce(List<SearchShard> shards, TotalHits totalHits, InternalAggregations aggs, int reducePhase) {
            onFinalReduce.incrementAndGet();
            throw new UnsupportedOperationException();
        }
    }
}
