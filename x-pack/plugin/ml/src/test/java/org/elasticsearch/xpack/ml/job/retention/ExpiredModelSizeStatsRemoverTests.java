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
import org.elasticsearch.index.reindex.DeleteByQueryAction;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.ml.job.config.JobTests;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndex;
import org.elasticsearch.xpack.core.ml.job.results.Result;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.test.MockOriginSettingClient;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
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
    private final List<String> searchedAliases = new ArrayList<>();

    public void testUnavailableBucketAndStatsShardsShouldSkipAffectedJobs() {
        var unavailableShard = new ShardSearchFailure(new NoShardAvailableActionException(new ShardId("results", "_na_", 0)));
        givenSearches(
            List.of(
                listener -> ActionListener.respondAndRelease(
                    listener,
                    bucketHistory(SearchResponseUtils.response().shards(2, 1, 0).shardFailures(unavailableShard))
                ),
                listener -> ActionListener.respondAndRelease(listener, bucketHistory(SearchResponseUtils.response().shards(1, 1, 0))),
                listener -> listener.onFailure(new SearchPhaseExecutionException("query", "all shards failed", List.of(unavailableShard))),
                listener -> ActionListener.respondAndRelease(listener, SearchResponseUtils.response().build())
            )
        );
        var listener = new PlainActionFuture<Boolean>();

        remover("unavailable-buckets", "unavailable-stats", "available").remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(
            List.of("unavailable-buckets", "unavailable-stats", "unavailable-stats", "available")
                .stream()
                .map(AnomalyDetectorsIndex::jobResultsAliasedName)
                .toList(),
            searchedAliases
        );
        verify(client, never()).execute(same(DeleteByQueryAction.INSTANCE), any(), any());
    }

    public void testMixedShardFailuresShouldBeReported() {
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
                )
            )
        );
        var listener = new PlainActionFuture<Boolean>();

        remover("mixed-failure", "unvisited").remove(1.0f, listener, () -> false);

        var failure = expectThrows(SearchPhaseExecutionException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertSame(queryFailure, failure.shardFailures().getLast().getCause());
        assertEquals(List.of(AnomalyDetectorsIndex.jobResultsAliasedName("mixed-failure")), searchedAliases);
        verify(client, never()).execute(same(DeleteByQueryAction.INSTANCE), any(), any());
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
        var jobs = Arrays.stream(jobIds).map(jobId -> JobTests.buildJobBuilder(jobId).build()).iterator();
        var threadPool = mock(ThreadPool.class);
        when(threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        return new ExpiredModelSizeStatsRemover(
            MockOriginSettingClient.mockOriginSettingClient(client, ClientHelper.ML_ORIGIN),
            jobs,
            TaskId.EMPTY_TASK_ID,
            threadPool
        );
    }

    private static SearchResponse bucketHistory(SearchResponseUtils.SearchResponseBuilder response) {
        var buckets = new SearchHit[BUCKETS_FOR_ESTABLISHED_MEMORY_SIZE];
        var timestampField = Result.TIMESTAMP.getPreferredName();
        for (int i = 0; i < buckets.length; i++) {
            var hit = SearchHit.unpooled(i);
            hit.setDocumentField(new DocumentField(timestampField, List.of(Long.toString(1_000_000L - i))));
            buckets[i] = hit;
        }
        var hits = new SearchHits(buckets, null, Float.NaN);
        try {
            return response.searchHits(hits).build();
        } finally {
            hits.decRef();
        }
    }
}
