/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.job.retention;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.RefCountAwareThreadedActionListener;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.reindex.DeleteByQueryAction;
import org.elasticsearch.index.reindex.DeleteByQueryRequest;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.SingleBucketAggregation;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.common.time.TimeUtils;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndex;
import org.elasticsearch.xpack.core.ml.job.persistence.ElasticsearchMappings;
import org.elasticsearch.xpack.core.ml.job.process.autodetect.state.ModelSizeStats;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.core.ml.job.results.Result;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.utils.MlIndicesUtils;

import java.util.Iterator;
import java.util.concurrent.Executor;

import static org.elasticsearch.xpack.ml.job.persistence.JobResultsProvider.BUCKETS_FOR_ESTABLISHED_MEMORY_SIZE;

/**
 * Removes historical model size stats without removing samples that are used to estimate established memory usage.
 */
public class ExpiredModelSizeStatsRemover extends AbstractExpiredJobDataRemover {

    private static final Logger logger = LogManager.getLogger(ExpiredModelSizeStatsRemover.class);

    private static final String TIMESTAMP = Result.TIMESTAMP.getPreferredName();
    private static final String LOG_TIME = ModelSizeStats.LOG_TIME_FIELD.getPreferredName();

    private static final String LATEST_BUCKET_FILTER = "latest_bucket";
    private static final String LATEST_STATS_FILTER = "latest_stats";
    private static final String MAX_TIME = "max_time";

    private final Executor executor;
    // Set by calcCutoffEpochMs and consumed by removeDataBefore of the same job, as CutoffDetails has no field for it.
    private volatile Long latestLogTime;

    public ExpiredModelSizeStatsRemover(OriginSettingClient client, Iterator<Job> jobIterator, TaskId parentTaskId, ThreadPool threadPool) {
        super(client, jobIterator, parentTaskId);
        executor = threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME);
    }

    @Override
    Long getRetentionDays(Job job) {
        // As in the sibling removers, an unset retention means the data is kept, so the job is skipped.
        return job.getModelSnapshotRetentionDays();
    }

    @Override
    void calcCutoffEpochMs(String jobId, long retentionDays, ActionListener<CutoffDetails> listener) {
        // One search returns the latest bucket time, the latest stats log time and the oldest bucket of the estimation window.
        var nonInterimBuckets = QueryBuilders.boolQuery()
            .filter(QueryBuilders.termQuery(Result.RESULT_TYPE.getPreferredName(), Bucket.RESULT_TYPE_VALUE))
            .filter(QueryBuilders.termQuery(Result.IS_INTERIM.getPreferredName(), false));
        var stats = QueryBuilders.termQuery(Result.RESULT_TYPE.getPreferredName(), ModelSizeStats.RESULT_TYPE_VALUE);
        var source = new SearchSourceBuilder().query(
            QueryBuilders.boolQuery().should(nonInterimBuckets).should(stats).minimumShouldMatch(1)
        )
            .aggregation(
                AggregationBuilders.filter(LATEST_BUCKET_FILTER, nonInterimBuckets)
                    .subAggregation(AggregationBuilders.max(MAX_TIME).field(TIMESTAMP))
            )
            .aggregation(
                AggregationBuilders.filter(LATEST_STATS_FILTER, stats).subAggregation(AggregationBuilders.max(MAX_TIME).field(LOG_TIME))
            )
            // The hit is the oldest bucket of the estimation window. No hit means the visible history is too short.
            .postFilter(nonInterimBuckets)
            .sort(TIMESTAMP, SortOrder.DESC)
            .from(BUCKETS_FOR_ESTABLISHED_MEMORY_SIZE - 1)
            .size(1)
            .trackTotalHits(false)
            .fetchSource(false)
            .docValueField(TIMESTAMP, "epoch_millis");
        search(jobId, source, listener.delegateFailureAndWrap((delegate, response) -> {
            // A short visible history may be the result of earlier cleanup. It cannot establish the full memory estimation window.
            if (response == null || response.getHits().getHits().length == 0 || response.getAggregations() == null) {
                delegate.onResponse(null);
                return;
            }

            String earliestTimestamp = stringFieldValueOrNull(response.getHits().getHits()[0], TIMESTAMP);
            Long latestBucket = maxTime(response, LATEST_BUCKET_FILTER);
            Long latestStatsTime = maxTime(response, LATEST_STATS_FILTER);
            if (earliestTimestamp == null || latestBucket == null || latestStatsTime == null) {
                delegate.onResponse(null);
                return;
            }

            long retentionCutoff = Math.subtractExact(latestBucket, TimeValue.timeValueDays(retentionDays).millis());
            // Use the time of the oldest bucket in the memory estimation window. Missing buckets can make that
            // window wider than the bucket span multiplied by the number of buckets.
            long cutoff = Math.min(retentionCutoff, TimeUtils.parseToEpochMs(earliestTimestamp));
            // Jobs are processed one at a time: removeDataBefore for this job runs before calcCutoffEpochMs for the next job.
            this.latestLogTime = latestStatsTime;
            delegate.onResponse(new CutoffDetails(latestBucket, cutoff));
        }));
    }

    private static Long maxTime(SearchResponse response, String filterName) {
        SingleBucketAggregation filter = response.getAggregations().get(filterName);
        Max max = filter == null ? null : filter.getAggregations().get(MAX_TIME);
        // The max aggregation returns infinity when there are no documents.
        return max == null || Double.isFinite(max.value()) == false ? null : (long) max.value();
    }

    @Override
    void removeDataBefore(Job job, float requestsPerSecond, long latestTimeMs, long cutoffEpochMs, ActionListener<Boolean> listener) {
        Long logTime = latestLogTime;
        latestLogTime = null;
        if (logTime == null) {
            listener.onResponse(true);
            return;
        }
        deleteExpiredStats(job, requestsPerSecond, cutoffEpochMs, logTime, listener);
    }

    private void search(String jobId, SearchSourceBuilder source, ActionListener<SearchResponse> listener) {
        var request = new SearchRequest(AnomalyDetectorsIndex.jobResultsAliasedName(jobId)).source(source)
            .indicesOptions(MlIndicesUtils.addIgnoreUnavailable(SearchRequest.DEFAULT_INDICES_OPTIONS))
            // The search can report which shards failed. Cleanup still requires complete results.
            .allowPartialSearchResults(true);
        request.setParentTask(getParentTaskId());

        var skipFailedJob = listener.delegateResponse((delegate, e) -> {
            if (e instanceof TaskCancelledException) {
                delegate.onFailure(e);
            } else if (isShardUnavailable(e)) {
                logger.debug("Skipping model size stats cleanup for job [{}] because some shards are unavailable", jobId);
                delegate.onResponse(null);
            } else {
                // This remover runs before all other removers. A failure for one job must not stop the cleanup of other data.
                logger.warn(() -> "Skipping model size stats cleanup for job [" + jobId + "] because the search failed", e);
                delegate.onResponse(null);
            }
        });
        client.search(request, new RefCountAwareThreadedActionListener<>(executor, skipFailedJob.delegateFailureAndWrap((l, r) -> {
            if (r.isTimedOut()) {
                throw new ElasticsearchTimeoutException("Search for expired model size stats timed out for job [{}]", jobId);
            }
            if (r.getPhaseFailures().isEmpty() == false) {
                throw new ElasticsearchException(
                    "Search for expired model size stats failed for job [{}]",
                    r.getPhaseFailures().getFirst().cause(),
                    jobId
                );
            }
            if (r.getShardFailures().isEmpty() == false) {
                throw new SearchPhaseExecutionException("query", "Search for expired model size stats failed", r.getShardFailures());
            }
            if (r.getSuccessfulShards() != r.getTotalShards()) {
                throw new ElasticsearchException("Search for expired model size stats returned incomplete results for job [{}]", jobId);
            }
            l.onResponse(r);
        })));
    }

    private static boolean isShardUnavailable(Exception e) {
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        if (cause instanceof SearchPhaseExecutionException searchFailure) {
            Throwable phaseCause = searchFailure.getCause();
            if (phaseCause != null && TransportActions.isShardNotAvailableException(phaseCause) == false) {
                return false;
            }
            return searchFailure.shardFailures().isEmpty()
                ? phaseCause != null
                : searchFailure.shardFailures()
                    .stream()
                    .allMatch(failure -> TransportActions.isShardNotAvailableException(failure.getCause()));
        }
        return TransportActions.isShardNotAvailableException(cause);
    }

    private static ActionListener<Boolean> skipFailedDelete(String jobId, ActionListener<Boolean> listener) {
        return listener.delegateResponse((delegate, e) -> {
            if (e instanceof TaskCancelledException) {
                delegate.onFailure(e);
            } else {
                logger.warn(() -> "Skipping removal of expired model size stats for job [" + jobId + "] because the delete failed", e);
                delegate.onResponse(true);
            }
        });
    }

    private void deleteExpiredStats(
        Job job,
        float requestsPerSecond,
        long cutoffEpochMs,
        long latestLogTime,
        ActionListener<Boolean> listener
    ) {
        var indices = WritableIndexExpander.getInstance().getWritableIndices(AnomalyDetectorsIndex.jobResultsAliasedName(job.getId()));
        if (indices.isEmpty()) {
            listener.onResponse(true);
            return;
        }

        var query = QueryBuilders.boolQuery()
            .filter(QueryBuilders.termQuery(Job.ID.getPreferredName(), job.getId()))
            .filter(QueryBuilders.termQuery(Result.RESULT_TYPE.getPreferredName(), ModelSizeStats.RESULT_TYPE_VALUE))
            .filter(QueryBuilders.rangeQuery(TIMESTAMP).lt(cutoffEpochMs).format("epoch_millis"))
            // The latest logged stats are required even when their model time falls outside the estimation window.
            .filter(QueryBuilders.rangeQuery(LOG_TIME).lt(latestLogTime).format("epoch_millis"));

        var request = new DeleteByQueryRequest(indices.toArray(String[]::new)).setQuery(query)
            .setIndicesOptions(IndicesOptions.lenientExpandOpen())
            .setAbortOnVersionConflict(false)
            .setTimeout(DEFAULT_MAX_DURATION)
            .setRequestsPerSecond(requestsPerSecond);
        request.setParentTask(getParentTaskId());
        request.getSearchRequest().source().sort(ElasticsearchMappings.ES_DOC);
        client.execute(
            DeleteByQueryAction.INSTANCE,
            request,
            new ThreadedActionListener<>(executor, skipFailedDelete(job.getId(), listener).delegateFailureAndWrap((delegate, response) -> {
                if (response.isTimedOut()) {
                    throw new ElasticsearchTimeoutException("Removing expired model size stats timed out for job [{}]", job.getId());
                }
                if (response.getBulkFailures().isEmpty() == false || response.getSearchFailures().isEmpty() == false) {
                    throw new ElasticsearchException("Failed to remove expired model size stats for job [{}]: {}", job.getId(), response);
                }
                delegate.onResponse(true);
            }))
        );
    }
}
