/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.job.retention;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.DeleteByQueryAction;
import org.elasticsearch.index.reindex.DeleteByQueryRequest;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.bucket.filter.InternalFilter;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.config.JobTests;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndex;
import org.elasticsearch.xpack.core.ml.job.results.Result;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.test.MockOriginSettingClient;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.ml.job.persistence.JobResultsProvider.BUCKETS_FOR_ESTABLISHED_MEMORY_SIZE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ExpiredModelSizeStatsRemoverTests extends ESTestCase {
    private final Client client = mock(Client.class);
    private static final String LATEST_LOG_TIME = "5000000";
    private static final long LATEST_BUCKET_TIME = 1_000_000L;

    private final List<String> searchedAliases = new ArrayList<>();
    private final List<DeleteByQueryRequest> deleteRequests = new ArrayList<>();

    public void testUnavailableShardsShouldSkipAffectedJobs() {
        var unavailableShard = new ShardSearchFailure(new NoShardAvailableActionException(new ShardId("results", "_na_", 0)));
        givenSearches(
            List.of(
                listener -> ActionListener.respondAndRelease(
                    listener,
                    mergedResponse(SearchResponseUtils.response().shards(2, 1, 0).shardFailures(unavailableShard))
                ),
                listener -> listener.onFailure(new SearchPhaseExecutionException("query", "all shards failed", List.of(unavailableShard))),
                listener -> ActionListener.respondAndRelease(listener, SearchResponseUtils.response().build())
            )
        );
        var listener = new PlainActionFuture<Boolean>();

        remover("unavailable-partial", "unavailable-all", "no-buckets").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(
            List.of("unavailable-partial", "unavailable-all", "no-buckets")
                .stream()
                .map(AnomalyDetectorsIndex::jobResultsAliasedName)
                .toList(),
            searchedAliases
        );
        verify(client, never()).execute(same(DeleteByQueryAction.INSTANCE), any(), any());
    }

    public void testBucketHistoryShorterThanEstablishedWindowShouldSkipJob() {
        givenSearches(
            List.of(listener -> ActionListener.respondAndRelease(listener, SearchResponseUtils.response().shards(1, 1, 0).build()))
        );
        var listener = new PlainActionFuture<Boolean>();

        remover("short-history").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(1, searchedAliases.size());
        verify(client, never()).execute(same(DeleteByQueryAction.INSTANCE), any(), any());
    }

    public void testMixedShardFailuresShouldSkipJobAndProcessNextJob() {
        var unavailableShard = new ShardSearchFailure(new NoShardAvailableActionException(new ShardId("results", "_na_", 0)));
        var queryFailure = new IllegalArgumentException("Invalid query");
        givenSearches(
            List.of(
                listener -> ActionListener.respondAndRelease(
                    listener,
                    SearchResponseUtils.response()
                        .shards(3, 1, 0)
                        .shardFailures(unavailableShard, new ShardSearchFailure(queryFailure))
                        .build()
                ),
                listener -> ActionListener.respondAndRelease(listener, mergedResponse(SearchResponseUtils.response().shards(1, 1, 0)))
            )
        );
        givenDeleteByQuery(listener -> listener.onResponse(deleteResponse()));
        var listener = new PlainActionFuture<Boolean>();

        remover("mixed-failure", "next").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(List.of("mixed-failure", "next").stream().map(AnomalyDetectorsIndex::jobResultsAliasedName).toList(), searchedAliases);
        assertEquals(1, deleteRequests.size());
        assertArrayEquals(new String[] { AnomalyDetectorsIndex.jobResultsAliasedName("next") }, deleteRequests.get(0).indices());
    }

    public void testFailedDeleteByQueryShouldNotStopNextJob() {
        givenSuccessfulSearchesForJobs(2);
        var deletes = new ArrayList<Consumer<ActionListener<BulkByPaginatedSearchResponse>>>();
        deletes.add(listener -> listener.onFailure(new IllegalStateException("delete failed")));
        deletes.add(listener -> listener.onResponse(deleteResponse()));
        var remaining = deletes.iterator();
        givenDeleteByQuery(listener -> remaining.next().accept(listener));
        var listener = new PlainActionFuture<Boolean>();

        remover("failing-delete", "next").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(2, deleteRequests.size());
    }

    public void testTimedOutDeleteByQueryShouldNotStopNextJob() {
        givenSuccessfulSearchesForJobs(2);
        var timedOut = mock(BulkByPaginatedSearchResponse.class);
        when(timedOut.isTimedOut()).thenReturn(true);
        var responses = List.of(timedOut, deleteResponse()).iterator();
        givenDeleteByQuery(listener -> listener.onResponse(responses.next()));
        var listener = new PlainActionFuture<Boolean>();

        remover("timed-out-delete", "next").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(2, deleteRequests.size());
    }

    public void testJobWithoutSnapshotRetentionShouldBeSkipped() {
        var job = JobTests.buildJobBuilder("no-retention").setModelSnapshotRetentionDays(null).build();
        var listener = new PlainActionFuture<Boolean>();

        remover(List.of(job)).remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(List.of(), searchedAliases);
        verify(client, never()).execute(same(DeleteByQueryAction.INSTANCE), any(), any());
    }

    public void testStatsOlderThanCutoffAndLatestLogTimeShouldBeDeleted() {
        givenSuccessfulSearchesForJobs(1);
        givenDeleteByQuery(listener -> listener.onResponse(deleteResponse()));
        var listener = new PlainActionFuture<Boolean>();

        remover("job").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(1, deleteRequests.size());
        var request = deleteRequests.get(0);
        long latestBucket = LATEST_BUCKET_TIME;
        long retentionCutoff = latestBucket - TimeValue.timeValueDays(10).millis();
        long cutoff = Math.min(retentionCutoff, latestBucket - (BUCKETS_FOR_ESTABLISHED_MEMORY_SIZE - 1));
        var expectedQuery = QueryBuilders.boolQuery()
            .filter(QueryBuilders.termQuery("job_id", "job"))
            .filter(QueryBuilders.termQuery("result_type", "model_size_stats"))
            .filter(QueryBuilders.rangeQuery("timestamp").lt(cutoff).format("epoch_millis"))
            .filter(QueryBuilders.rangeQuery("log_time").lt(Long.parseLong(LATEST_LOG_TIME)).format("epoch_millis"));
        assertEquals(expectedQuery, request.getSearchRequest().source().query());
        assertArrayEquals(new String[] { AnomalyDetectorsIndex.jobResultsAliasedName("job") }, request.indices());
        assertEquals(1, request.getSlices());
    }

    private void givenSuccessfulSearchesForJobs(int jobCount) {
        var searches = new ArrayList<Consumer<ActionListener<SearchResponse>>>();
        for (int i = 0; i < jobCount; i++) {
            searches.add(l -> ActionListener.respondAndRelease(l, mergedResponse(SearchResponseUtils.response().shards(1, 1, 0))));
        }
        givenSearches(searches);
    }

    private void givenDeleteByQuery(Consumer<ActionListener<BulkByPaginatedSearchResponse>> answer) {
        doAnswer(invocation -> {
            deleteRequests.add(invocation.getArgument(1));
            answer.accept(invocation.getArgument(2));
            return null;
        }).when(client).execute(same(DeleteByQueryAction.INSTANCE), any(), any());
    }

    private static BulkByPaginatedSearchResponse deleteResponse() {
        var response = mock(BulkByPaginatedSearchResponse.class);
        when(response.getDeleted()).thenReturn(1L);
        return response;
    }

    private void givenSearches(List<Consumer<ActionListener<SearchResponse>>> responses) {
        var remaining = responses.iterator();
        doAnswer(invocation -> {
            SearchRequest search = invocation.getArgument(1);
            searchedAliases.add(search.indices()[0]);
            remaining.next().accept(invocation.getArgument(2));
            return null;
        }).when(client).execute(same(TransportSearchAction.TYPE), any(), any());
    }

    private ExpiredModelSizeStatsRemover remover(String... jobIds) {
        return remover(Arrays.stream(jobIds).map(jobId -> JobTests.buildJobBuilder(jobId).build()).toList());
    }

    private ExpiredModelSizeStatsRemover remover(List<Job> jobList) {
        MockWritableIndexExpander.create(true);
        var jobs = jobList.iterator();
        var threadPool = mock(ThreadPool.class);
        when(threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        return new ExpiredModelSizeStatsRemover(
            MockOriginSettingClient.mockOriginSettingClient(client, ClientHelper.ML_ORIGIN),
            jobs,
            TaskId.EMPTY_TASK_ID,
            threadPool
        );
    }

    /** The oldest bucket of the window is the only hit; the aggregations hold the latest bucket and stats times. */
    private static SearchResponse mergedResponse(SearchResponseUtils.SearchResponseBuilder response) {
        var hit = SearchHit.unpooled(0);
        long oldestBucket = LATEST_BUCKET_TIME - (BUCKETS_FOR_ESTABLISHED_MEMORY_SIZE - 1);
        hit.setDocumentField(new DocumentField(Result.TIMESTAMP.getPreferredName(), List.of(Long.toString(oldestBucket))));
        var hits = new SearchHits(new SearchHit[] { hit }, null, Float.NaN);
        try {
            return response.searchHits(hits)
                .aggregations(
                    InternalAggregations.from(
                        List.of(
                            filterWithMax("latest_bucket", LATEST_BUCKET_TIME),
                            filterWithMax("latest_stats", Long.parseLong(LATEST_LOG_TIME))
                        )
                    )
                )
                .build();
        } finally {
            hits.decRef();
        }
    }

    private static InternalAggregation filterWithMax(String name, long max) {
        var filter = mock(InternalFilter.class);
        when(filter.getName()).thenReturn(name);
        when(filter.getAggregations()).thenReturn(
            InternalAggregations.from(List.of(new Max("max_time", max, DocValueFormat.RAW, Map.of())))
        );
        return filter;
    }
}
