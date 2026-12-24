/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.NodeDisconnectedException;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.BucketEventCounter;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.VALUE;
import static org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlBucketEventCounter.ML_BUCKET_COLUMN;
import static org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlBucketEventCounter.ML_COUNT_COLUMN;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class EsqlBucketEventCounterTests extends ESTestCase {

    private static final long BUCKET_SPAN_MS = TimeValue.timeValueMinutes(1).millis();
    private static final long START_MS = TimeValue.timeValueMinutes(1).millis();
    private static final long END_MS = TimeValue.timeValueMinutes(11).millis();
    private static final long BUCKET_TWO_MIN_MS = TimeValue.timeValueMinutes(2).millis();
    private static final long BUCKET_THREE_MIN_MS = TimeValue.timeValueMinutes(3).millis();
    private static final String TIME_FIELD = "ts";
    private static final String COUNT_FIELD = "event_count";
    private static final String USER_QUERY = "FROM index1";

    public void testUserQueryEndingInLineCommentShouldKeepSuffixOnNewLine() {
        String userQuery = "FROM logs // trailing";
        assertThat(EsqlBucketEventCounter.bucketEventCountQuery(userQuery, true), equalTo(userQuery + expectedSuffix()));
    }

    public void testUserQueryShouldGetTheSuffixAsANewPipeLine() {
        assertThat(EsqlBucketEventCounter.bucketEventCountQuery("FROM logs", true), equalTo("FROM logs" + expectedSuffix()));
        assertThat(expectedSuffix().startsWith("\n| STATS"), is(true));
    }

    public void testRowsShouldMapBucketIndexToBucketStartAndSkipNullKeys() {
        AtomicReference<String> capturedQuery = new AtomicReference<>();
        EsqlBucketEventCounter counter = newCounter((query, filter, params) -> {
            capturedQuery.set(query);
            return responseWithRows(
                List.of(
                    countsRow(null, 13L),
                    countsRow(bucketIndex(BUCKET_TWO_MIN_MS), 6L),
                    countsRow(bucketIndex(BUCKET_THREE_MIN_MS), 2L)
                )
            );
        });

        Map<Long, Long> counts = counter.currentBucketEventCounts(START_MS, END_MS);

        assertThat(counts, equalTo(Map.of(BUCKET_TWO_MIN_MS, 6L, BUCKET_THREE_MIN_MS, 2L)));
        assertThat(capturedQuery.get(), equalTo(USER_QUERY + expectedSuffix()));
    }

    public void testRowWithNullCountShouldBeSkipped() {
        EsqlBucketEventCounter counter = newCounter(
            (query, filter, params) -> responseWithRows(
                List.of(countsRow(bucketIndex(BUCKET_TWO_MIN_MS), null), countsRow(bucketIndex(BUCKET_THREE_MIN_MS), 2L))
            )
        );

        assertThat(counter.currentBucketEventCounts(START_MS, END_MS), equalTo(Map.of(BUCKET_THREE_MIN_MS, 2L)));
    }

    public void testQueryShouldUseSourceTimeFilterAndTypedParams() {
        AtomicReference<QueryBuilder> filter = new AtomicReference<>();
        AtomicReference<List<EsqlQueryParam>> params = new AtomicReference<>();
        EsqlBucketEventCounter counter = newCounter((query, timeFilter, queryParams) -> {
            filter.set(timeFilter);
            params.set(queryParams);
            return responseWithRows(List.of());
        });

        counter.currentBucketEventCounts(START_MS, END_MS);

        assertThat(filter.get(), instanceOf(RangeQueryBuilder.class));
        RangeQueryBuilder range = (RangeQueryBuilder) filter.get();
        assertThat(range.fieldName(), equalTo(TIME_FIELD));
        assertThat(range.from(), equalTo(START_MS));
        assertThat(range.to(), equalTo(END_MS));
        assertThat(
            params.get(),
            equalTo(
                List.of(
                    new EsqlQueryParam("countField", COUNT_FIELD, IDENTIFIER),
                    new EsqlQueryParam("timeField", TIME_FIELD, IDENTIFIER),
                    new EsqlQueryParam("bucketSpan", BUCKET_SPAN_MS, VALUE)
                )
            )
        );
    }

    public void testRangesShouldBeReadExactlyInOneQuery() {
        List<QueryBuilder> filters = new ArrayList<>();
        EsqlBucketEventCounter counter = newCounter((query, timeFilter, queryParams) -> {
            filters.add(timeFilter);
            return responseWithRows(List.of());
        });

        counter.countBucketEvents(List.of(new SearchInterval(START_MS, START_MS + 1000), new SearchInterval(END_MS - 1000, END_MS)));

        assertThat(filters.size(), equalTo(1));
        BoolQueryBuilder bool = (BoolQueryBuilder) filters.get(0);
        assertThat(bool.minimumShouldMatch(), equalTo("1"));
        assertThat(
            bool.should(),
            equalTo(
                List.of(
                    new RangeQueryBuilder(TIME_FIELD).gte(START_MS).lt(START_MS + 1000).format("epoch_millis"),
                    new RangeQueryBuilder(TIME_FIELD).gte(END_MS - 1000).lt(END_MS).format("epoch_millis")
                )
            )
        );
    }

    public void testJobWithoutSummaryCountFieldShouldCountRowsPerBucket() {
        AtomicReference<String> capturedQuery = new AtomicReference<>();
        AtomicReference<List<EsqlQueryParam>> params = new AtomicReference<>();
        EsqlBucketEventCounter counter = newRowCounter((query, filter, queryParams) -> {
            capturedQuery.set(query);
            params.set(queryParams);
            return responseWithRows(
                List.of(countsRow(bucketIndex(BUCKET_TWO_MIN_MS), 6L), countsRow(bucketIndex(BUCKET_THREE_MIN_MS), 2L))
            );
        });

        assertThat(counter.currentBucketEventCounts(START_MS, END_MS), equalTo(Map.of(BUCKET_TWO_MIN_MS, 6L, BUCKET_THREE_MIN_MS, 2L)));
        assertThat(
            capturedQuery.get(),
            equalTo(
                USER_QUERY
                    + "\n| STATS "
                    + ML_COUNT_COLUMN
                    + " = COUNT(*)\n   BY "
                    + ML_BUCKET_COLUMN
                    + " = TO_LONG(TO_DATETIME(??timeField)) / ?bucketSpan\n| LIMIT 10000"
            )
        );
        // The count field param would be unbound in the query, so it must not be sent.
        assertThat(
            params.get(),
            equalTo(
                List.of(new EsqlQueryParam("timeField", TIME_FIELD, IDENTIFIER), new EsqlQueryParam("bucketSpan", BUCKET_SPAN_MS, VALUE))
            )
        );
    }

    public void testEmptySummaryCountFieldShouldCountRowsLikeAnUnsetOne() {
        AtomicReference<String> capturedQuery = new AtomicReference<>();
        AtomicReference<List<EsqlQueryParam>> params = new AtomicReference<>();
        EsqlBucketEventCounter counter = counterWithSummaryCountField("", capturedQuery, params);

        counter.currentBucketEventCounts(START_MS, END_MS);

        assertThat(capturedQuery.get().contains("COUNT(*)"), is(true));
        assertThat(capturedQuery.get().contains("SUM("), is(false));
        assertThat(params.get().stream().map(EsqlQueryParam::name).toList(), equalTo(List.of("timeField", "bucketSpan")));
    }

    public void testWhitespaceSummaryCountFieldShouldBeSummedAsAColumnName() {
        AtomicReference<String> capturedQuery = new AtomicReference<>();
        AtomicReference<List<EsqlQueryParam>> params = new AtomicReference<>();
        EsqlBucketEventCounter counter = counterWithSummaryCountField("  ", capturedQuery, params);

        counter.currentBucketEventCounts(START_MS, END_MS);

        assertThat(capturedQuery.get().contains("SUM(??countField)"), is(true));
        assertThat(params.get().get(0), equalTo(new EsqlQueryParam("countField", "  ", IDENTIFIER)));
    }

    private static EsqlBucketEventCounter counterWithSummaryCountField(
        String summaryCountField,
        AtomicReference<String> capturedQuery,
        AtomicReference<List<EsqlQueryParam>> params
    ) {
        return new EsqlBucketEventCounter(
            "test-job",
            BUCKET_SPAN_MS,
            TIME_FIELD,
            summaryCountField,
            USER_QUERY,
            (query, filter, queryParams) -> {
                capturedQuery.set(query);
                params.set(queryParams);
                return responseWithRows(List.of());
            }
        );
    }

    public void testNodeFailureShouldBeRetriedOnce() {
        AtomicInteger calls = new AtomicInteger();
        EsqlBucketEventCounter counter = newCounter((query, filter, params) -> {
            if (calls.getAndIncrement() == 0) {
                throw new NodeDisconnectedException(null, "test");
            }
            return responseWithRows(List.<List<Object>>of(countsRow(bucketIndex(BUCKET_TWO_MIN_MS), 4L)));
        });

        assertThat(counter.currentBucketEventCounts(START_MS, END_MS), equalTo(Map.of(BUCKET_TWO_MIN_MS, 4L)));
        assertThat(calls.get(), equalTo(2));
    }

    public void testSecondNodeFailureShouldPropagate() {
        EsqlBucketEventCounter counter = newCounter((query, filter, params) -> { throw new NodeDisconnectedException(null, "test"); });

        expectThrows(NodeDisconnectedException.class, () -> counter.currentBucketEventCounts(START_MS, END_MS));
    }

    public void testResponseShouldBeClosedAfterParsing() {
        AtomicReference<TestEsqlQueryResponse> response = new AtomicReference<>();
        EsqlBucketEventCounter counter = newCounter((query, filter, params) -> {
            response.set(responseWithRows(List.of()));
            return response.get();
        });

        counter.currentBucketEventCounts(START_MS, END_MS);

        expectThrows(IllegalStateException.class, () -> response.get().response());
    }

    private static String expectedSuffix() {
        return EsqlBucketEventCounter.bucketEventCountQuery("", true);
    }

    private static EsqlBucketEventCounter newCounter(EsqlSyncQueryRunner queryRunner) {
        return new EsqlBucketEventCounter("test-job", BUCKET_SPAN_MS, TIME_FIELD, COUNT_FIELD, USER_QUERY, queryRunner);
    }

    private static EsqlBucketEventCounter newRowCounter(EsqlSyncQueryRunner queryRunner) {
        return new EsqlBucketEventCounter("test-job", BUCKET_SPAN_MS, TIME_FIELD, null, USER_QUERY, queryRunner);
    }

    private static long bucketIndex(long bucketStartMs) {
        return bucketStartMs / BUCKET_SPAN_MS;
    }

    private static List<Object> countsRow(Long bucketIndex, Long count) {
        List<Object> row = new ArrayList<>(2);
        row.add(count);
        row.add(bucketIndex);
        return row;
    }

    public void testResponseWithOnlySuccessfulClustersShouldBeComplete() {
        EsqlBucketEventCounter counter = newCounter(
            (query, filter, params) -> responseWithRows(
                List.<List<Object>>of(countsRow(bucketIndex(BUCKET_TWO_MIN_MS), 4L)),
                List.of(new EsqlClusterInfo(EsqlClusterInfo.LOCAL_CLUSTER_ALIAS, "logs", EsqlClusterInfo.Status.SUCCESSFUL))
            )
        );

        assertThat(counter.countBucketEvents(START_MS, END_MS).complete(), is(true));
    }

    public void testPartialOrSkippedClusterShouldMakeTheReadIncomplete() {
        EsqlClusterInfo.Status status = randomFrom(
            EsqlClusterInfo.Status.PARTIAL,
            EsqlClusterInfo.Status.SKIPPED,
            EsqlClusterInfo.Status.FAILED
        );
        EsqlBucketEventCounter counter = newCounter(
            (query, filter, params) -> responseWithRows(
                List.<List<Object>>of(countsRow(bucketIndex(BUCKET_TWO_MIN_MS), 4L)),
                List.of(
                    new EsqlClusterInfo(EsqlClusterInfo.LOCAL_CLUSTER_ALIAS, "logs", EsqlClusterInfo.Status.SUCCESSFUL),
                    new EsqlClusterInfo("remote", "logs", status)
                )
            )
        );

        BucketEventCounter.BucketEventCounts counts = counter.countBucketEvents(START_MS, END_MS);

        assertThat(counts.complete(), is(false));
        assertThat(counts.counts(), equalTo(Map.of(BUCKET_TWO_MIN_MS, 4L)));
    }

    private static TestEsqlQueryResponse responseWithRows(List<List<Object>> rows) {
        return responseWithRows(rows, List.of());
    }

    @SuppressWarnings("unchecked")
    private static TestEsqlQueryResponse responseWithRows(List<List<Object>> rows, List<EsqlClusterInfo> clusters) {
        List<? extends ColumnInfo> columns = List.of(mockColumn(ML_COUNT_COLUMN), mockColumn(ML_BUCKET_COLUMN));
        EsqlResponse esqlResponse = mock(EsqlResponse.class);
        doReturn(columns).when(esqlResponse).columns();
        when(esqlResponse.rows()).thenReturn((Iterable<Iterable<Object>>) (Iterable<?>) rows);
        when(esqlResponse.clusters()).thenReturn(clusters);
        return new TestEsqlQueryResponse(esqlResponse);
    }

    private static ColumnInfo mockColumn(String name) {
        ColumnInfo column = mock(ColumnInfo.class);
        when(column.name()).thenReturn(name);
        return column;
    }

    private static final class TestEsqlQueryResponse extends EsqlQueryResponse {

        private final EsqlResponse esqlResponse;

        TestEsqlQueryResponse(EsqlResponse esqlResponse) {
            this.esqlResponse = esqlResponse;
        }

        @Override
        protected EsqlResponse responseInternal() {
            return esqlResponse;
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("not needed in tests");
        }
    }
}
