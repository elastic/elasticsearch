/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataCheckSchedule.ReadRange;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.PrefilteredBucketEventCounter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.VALUE;
import static org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig.MAX_NUMBER_SPANABLE_BUCKETS;

/**
 * Counts events per bucket for an ES|QL datafeed with one aggregate query appended to the datafeed query. It counts the way autodetect
 * does: the sum of the summary count column when the job sets one, else the number of rows.
 * <p>
 * It also counts the raw source documents per bucket, for {@link PrefilteredBucketEventCounter}. The sources are the index expressions
 * that the {@code DESCRIBE} probe reports per cluster, so the user query is not parsed. The probe runs at every raw count, so a new
 * remote cluster or a rollover is part of the count.
 */
public final class EsqlBucketEventCounter implements PrefilteredBucketEventCounter.Source {

    static final String ML_COUNT_COLUMN = "__ml_count";
    static final String ML_BUCKET_COLUMN = "__ml_bucket";

    // Without a LIMIT, ES|QL truncates at result_truncation_default_size (1000) rows and reports it only in a Warning header.
    // A custom check_window can span up to MAX_NUMBER_SPANABLE_BUCKETS buckets (one row each). A dropped bucket hides its delayed data.
    // The bucket key is the epoch millisecond divided by the span. Autodetect aligns its buckets to multiples of bucket_span from the
    // epoch, for any span in milliseconds, and the key comes back as a plain long. BUCKET and DATE_TRUNC take a time-span literal and
    // can align differently (a week starts on a Monday). The names must match ML_COUNT_COLUMN and ML_BUCKET_COLUMN.
    private static final String ROW_BUCKET_EVENT_COUNT_PIPES = Strings.format("""
        STATS __ml_count = COUNT(*)
           BY __ml_bucket = TO_LONG(TO_DATETIME(??timeField)) / ?bucketSpan
        | LIMIT %d""", MAX_NUMBER_SPANABLE_BUCKETS);

    private static final String SUMMED_BUCKET_EVENT_COUNT_PIPES = Strings.format("""
        STATS __ml_count = SUM(??countField)
           BY __ml_bucket = TO_LONG(TO_DATETIME(??timeField)) / ?bucketSpan
        | LIMIT %d""", MAX_NUMBER_SPANABLE_BUCKETS);

    private static final String DESCRIBE_SOURCES_PIPES = "DESCRIBE\n| LIMIT 1";

    // BUCKET with a fixed duration aligns to the epoch, as autodetect does, and ES|QL pushes this shape down to Lucene.
    // The key becomes the same bucket index as in the event count pipes.
    private static final String RAW_COUNT_PIPES = """

        | STATS __ml_count = COUNT(*)
           BY __ml_bucket = BUCKET(??timeField, %d milliseconds)
        | EVAL __ml_bucket = TO_LONG(__ml_bucket) / ?bucketSpan
        | LIMIT %d""";

    // STATS emits its aggregates first and its grouping keys after them.
    private static final int COUNT_COLUMN_INDEX = 0;
    private static final int BUCKET_COLUMN_INDEX = 1;

    private final String jobId;
    private final long bucketSpan;
    private final String timeField;
    @Nullable
    private final String summaryCountFieldName;
    private final String esqlQuery;
    private final EsqlSyncQueryRunner queryRunner;
    private final EsqlSyncQueryRunner probeRunner;

    public EsqlBucketEventCounter(
        String jobId,
        long bucketSpan,
        String timeField,
        @Nullable String summaryCountFieldName,
        String esqlQuery,
        Map<String, String> headers,
        @Nullable String projectRouting,
        Client client
    ) {
        this(
            jobId,
            bucketSpan,
            timeField,
            summaryCountFieldName,
            esqlQuery,
            (query, filter, params) -> EsqlQueryExecutor.executeSync(
                client,
                EsqlQueryExecutor.newRequest(client, query, filter, params, projectRouting, ExecutionMetadata.NEVER),
                headers
            ),
            // Only execution metadata for every query reports the index expression of the local cluster.
            (query, filter, params) -> EsqlQueryExecutor.executeSync(
                client,
                EsqlQueryExecutor.newRequest(client, query, filter, params, projectRouting, ExecutionMetadata.ALWAYS),
                headers
            )
        );
    }

    EsqlBucketEventCounter(
        String jobId,
        long bucketSpan,
        String timeField,
        @Nullable String summaryCountFieldName,
        String esqlQuery,
        EsqlSyncQueryRunner queryRunner
    ) {
        this(jobId, bucketSpan, timeField, summaryCountFieldName, esqlQuery, queryRunner, queryRunner);
    }

    EsqlBucketEventCounter(
        String jobId,
        long bucketSpan,
        String timeField,
        @Nullable String summaryCountFieldName,
        String esqlQuery,
        EsqlSyncQueryRunner queryRunner,
        EsqlSyncQueryRunner probeRunner
    ) {
        assert bucketSpan > 0 : "bucketSpan must be positive";
        this.jobId = Objects.requireNonNull(jobId);
        this.bucketSpan = bucketSpan;
        this.timeField = Objects.requireNonNull(timeField);
        // An empty name is unset, as for autodetect and DatafeedJobValidator: count rows instead of summing an empty identifier.
        // A whitespace-only name is a column name that autodetect uses as the row weight, so it is summed.
        this.summaryCountFieldName = summaryCountFieldName == null || summaryCountFieldName.isEmpty() ? null : summaryCountFieldName;
        this.esqlQuery = Objects.requireNonNull(esqlQuery);
        this.queryRunner = Objects.requireNonNull(queryRunner);
        this.probeRunner = Objects.requireNonNull(probeRunner);
    }

    static String bucketEventCountQuery(String userQuery, boolean sumSummaryCount) {
        return EsqlDataExtractorQueryUtils.appendPipe(
            userQuery,
            sumSummaryCount ? SUMMED_BUCKET_EVENT_COUNT_PIPES : ROW_BUCKET_EVENT_COUNT_PIPES
        );
    }

    @Override
    public BucketEventCounts countBucketEvents(long start, long end) {
        return countBucketEvents(List.of(new ReadRange(start, end)));
    }

    @Override
    public BucketEventCounts countBucketEvents(List<ReadRange> ranges) {
        String query = bucketEventCountQuery(esqlQuery, summaryCountFieldName != null);
        List<EsqlQueryParam> params = new ArrayList<>();
        if (summaryCountFieldName != null) {
            params.add(new EsqlQueryParam("countField", summaryCountFieldName, IDENTIFIER));
        }
        params.add(new EsqlQueryParam("timeField", timeField, IDENTIFIER));
        params.add(new EsqlQueryParam("bucketSpan", bucketSpan, VALUE));
        return count(queryRunner, query, timeRangesFilter(ranges), params);
    }

    @Override
    public BucketEventCounts countRawSourceEvents(long start, long end) {
        String sources = describeSources();
        if (sources == null) {
            return null;
        }
        String query = "FROM " + sources + Strings.format(RAW_COUNT_PIPES, bucketSpan, MAX_NUMBER_SPANABLE_BUCKETS);
        List<EsqlQueryParam> params = List.of(
            new EsqlQueryParam("timeField", timeField, IDENTIFIER),
            new EsqlQueryParam("bucketSpan", bucketSpan, VALUE)
        );
        return count(queryRunner, query, EsqlDataExtractorQueryUtils.timeRangeFilter(timeField, start, end), params);
    }

    /**
     * Returns the sources of the datafeed query as one {@code FROM} list, each index expression qualified with its remote cluster, or
     * {@code null} if a cluster reports no index expression.
     */
    @Nullable
    String describeSources() {
        String query = EsqlDataExtractorQueryUtils.appendPipe(esqlQuery, DESCRIBE_SOURCES_PIPES);
        List<String> sources = new ArrayList<>();
        try (EsqlQueryResponse response = EsqlQueryRunner.runWithSingleRetry(probeRunner, query, null, List.of(), () -> false, jobId)) {
            for (EsqlClusterInfo cluster : response.response().clusters()) {
                String expression = cluster.indexExpression();
                if (expression == null || expression.isBlank()) {
                    return null;
                }
                for (String index : Arrays.stream(expression.split(",")).map(String::trim).toList()) {
                    sources.add(
                        EsqlClusterInfo.LOCAL_CLUSTER_ALIAS.equals(cluster.clusterAlias())
                            ? index
                            : cluster.clusterAlias() + RemoteClusterAware.REMOTE_CLUSTER_INDEX_SEPARATOR + index
                    );
                }
            }
        }
        return sources.isEmpty() ? null : String.join(", ", sources);
    }

    private BucketEventCounts count(EsqlSyncQueryRunner runner, String query, QueryBuilder filter, List<EsqlQueryParam> params) {
        try (EsqlQueryResponse response = EsqlQueryRunner.runWithSingleRetry(runner, query, filter, params, () -> false, jobId)) {
            EsqlResponse esqlResponse = response.response();
            return new BucketEventCounts(parseBucketCounts(esqlResponse), isComplete(esqlResponse));
        }
    }

    private QueryBuilder timeRangesFilter(List<ReadRange> ranges) {
        if (ranges.size() == 1) {
            return EsqlDataExtractorQueryUtils.timeRangeFilter(timeField, ranges.get(0).startMs(), ranges.get(0).endMs());
        }
        BoolQueryBuilder filter = new BoolQueryBuilder().minimumShouldMatch(1);
        for (ReadRange range : ranges) {
            filter.should(EsqlDataExtractorQueryUtils.timeRangeFilter(timeField, range.startMs(), range.endMs()));
        }
        return filter;
    }

    /** A cluster that is partial, skipped or failed did not contribute all its events, so the counts can be too low. */
    private static boolean isComplete(EsqlResponse esqlResponse) {
        return esqlResponse.clusters().stream().allMatch(cluster -> cluster.status() == EsqlClusterInfo.Status.SUCCESSFUL);
    }

    private Map<Long, Long> parseBucketCounts(EsqlResponse esqlResponse) {
        assert ML_COUNT_COLUMN.equals(esqlResponse.columns().get(COUNT_COLUMN_INDEX).name())
            && ML_BUCKET_COLUMN.equals(esqlResponse.columns().get(BUCKET_COLUMN_INDEX).name())
            : "unexpected delayed data check columns " + esqlResponse.columns();
        Map<Long, Long> bucketCounts = new HashMap<>();
        for (Iterable<Object> row : esqlResponse.rows()) {
            accumulateRow(bucketCounts, row);
        }
        return bucketCounts;
    }

    private void accumulateRow(Map<Long, Long> bucketCounts, Iterable<Object> row) {
        List<Object> values = new ArrayList<>();
        for (Object value : row) {
            values.add(value);
        }
        Object bucketKey = values.get(BUCKET_COLUMN_INDEX);
        Object count = values.get(COUNT_COLUMN_INDEX);
        // SUM is null when every count in the bucket is null. Extraction drops null values too.
        if (bucketKey == null || count == null) {
            return;
        }
        bucketCounts.merge(toLong(bucketKey) * bucketSpan, toLong(count), Long::sum);
    }

    private static long toLong(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        throw new IllegalStateException("Expected a numeric ES|QL value but got [" + value + "]");
    }
}
