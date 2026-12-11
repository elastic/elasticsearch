/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.junit.Before;

import java.time.Instant;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * The time range that a query puts on {@code @timestamp} filters the indices that field caps resolves, see
 * <a href="https://github.com/elastic/elasticsearch/issues/154596">#154596</a>. Here that changes the mapping that the
 * query is analyzed with: {@code code} is a keyword in the index with the old data and a long in the index with the new
 * data, so it is a long only for a query that leaves the old index out, and a conflict for any other.
 */
public class QueryTimeRangeIndexResolutionIT extends AbstractEsqlIntegTestCase {

    private static final String OLD_INDEX = "events-old";
    private static final String NEW_INDEX = "events-new";
    private static final int DOCS = 10;
    private static final String NEW_DATA = "@timestamp >= \"2024-05-01T00:00:00Z\"";
    private static final String NO_DATA = "@timestamp >= \"2030-01-01T00:00:00Z\"";

    @Before
    public void setupIndices() {
        Settings.Builder settings = Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0);
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(OLD_INDEX)
                .setSettings(settings)
                .setMapping("@timestamp", "type=date", "code", "type=keyword", "old_only", "type=keyword")
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(NEW_INDEX)
                .setSettings(settings)
                .setMapping("@timestamp", "type=date", "code", "type=long")
        );
        long old = Instant.parse("2020-01-01T00:00:00Z").toEpochMilli();
        long recent = Instant.parse("2024-05-01T00:00:00Z").toEpochMilli();
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int d = 0; d < DOCS; d++) {
            bulk.add(client().prepareIndex(OLD_INDEX).setSource("@timestamp", old + d, "code", "c" + d, "old_only", "o" + d));
            bulk.add(client().prepareIndex(NEW_INDEX).setSource("@timestamp", recent + d, "code", d));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }

    /** The sum is over a long once the old index is out of the resolution. Without a time range the two types conflict. */
    public void testTimeRangeChangesResolvedMapping() {
        Exception conflict = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest("FROM events-* | STATS s = SUM(code)")).close());
        assertThat(conflict.getMessage(), containsString("code"));

        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM events-* | WHERE " + NEW_DATA + " | STATS s = SUM(code)"))) {
            assertThat(response.columns().get(0).outputType(), equalTo("long"));
            assertThat(getValuesList(response), contains(List.of((long) DOCS * (DOCS - 1) / 2)));
        }
    }

    /**
     * No index holds data in the time range. The indices are resolved again without it, which gives the query the columns of
     * every index of its pattern in place of a failure for a pattern that matches no index.
     */
    public void testTimeRangeWithoutData() {
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM events-* | WHERE " + NO_DATA + " | KEEP @timestamp, old_only"))) {
            assertThat(response.columns().stream().map(ColumnInfoImpl::name).toList(), contains("@timestamp", "old_only"));
            assertThat(getValuesList(response), empty());
        }
    }

    /** The column that only the old index maps fails the analysis without that index, which is then tried again with it. */
    public void testColumnOfPrunedIndex() {
        String query = "FROM events-* | WHERE " + NEW_DATA + " | STATS c = COUNT(*), o = COUNT(old_only)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), contains(List.of((long) DOCS, 0L)));
        }
    }

    /**
     * The request filter matches the new index and the time range of the query matches none. The indices are resolved again
     * with the request filter alone, which keeps the old index and with it the conflict out of the mapping.
     */
    public void testTimeRangeWithoutDataKeepsRequestFilter() {
        QueryBuilder requestFilter = QueryBuilders.rangeQuery("@timestamp").gte("2024-01-01T00:00:00Z");
        String query = "FROM events-* | WHERE " + NO_DATA + " | STATS s = SUM(code)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).filter(requestFilter))) {
            assertThat(response.columns().get(0).outputType(), equalTo("long"));
            assertThat(getValuesList(response).get(0).get(0), equalTo(null));
        }
    }

    /**
     * The column that the time range of the query prunes is mapped in an index that the request filter matches. The analysis
     * is tried again with the request filter alone, which keeps the old index and with it the conflict out of the mapping.
     */
    public void testColumnOfPrunedIndexKeepsRequestFilter() {
        String midIndex = "events-mid";
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(midIndex)
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
                .setMapping("@timestamp", "type=date", "code", "type=long", "mid_only", "type=keyword")
        );
        client().prepareIndex(midIndex)
            .setSource("@timestamp", Instant.parse("2022-01-01T00:00:00Z").toEpochMilli(), "code", 100, "mid_only", "m")
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();

        QueryBuilder requestFilter = QueryBuilders.rangeQuery("@timestamp").gte("2021-01-01T00:00:00Z");
        String query = "FROM events-* | WHERE " + NEW_DATA + " | STATS s = SUM(code), m = COUNT(mid_only)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).filter(requestFilter))) {
            assertThat(response.columns().get(0).outputType(), equalTo("long"));
            assertThat(getValuesList(response), contains(List.of((long) DOCS * (DOCS - 1) / 2, 0L)));
        }
    }

    /**
     * The first document of the new index is right on the upper end of the time range. A range that leaves its end out leaves
     * the new index out, and {@code code} is the keyword of the old index. A range that keeps its end keeps both indices.
     */
    public void testExclusiveUpperEndPrunesIndexThatStartsOnIt() {
        assertThat(typeOfCode("FROM events-* | WHERE @timestamp < \"2024-05-01T00:00:00Z\""), equalTo("keyword"));
        assertThat(typeOfCode("FROM events-* | WHERE @timestamp <= \"2024-05-01T00:00:00Z\""), equalTo("unsupported"));
        // Some nanoseconds into the millisecond that the new index starts on is after its first document
        assertThat(typeOfCode("FROM events-* | WHERE @timestamp < \"2024-05-01T00:00:00.000000001Z\""), equalTo("unsupported"));
        try (
            EsqlQueryResponse response = run(
                syncEsqlQueryRequest("FROM events-* | WHERE @timestamp < \"2024-05-01T00:00:00Z\" | STATS c = COUNT(*)")
            )
        ) {
            assertThat(getValuesList(response), contains(List.of((long) DOCS)));
        }
    }

    /**
     * The last document of the old index is right on the lower end of the time range. The old index is kept even for a range
     * that leaves its end out: it is resolved as if it kept it, see {@code QueryTimeRangeExtractor.TimeRange#toQuery}.
     */
    public void testExclusiveLowerEndKeepsIndexThatEndsOnIt() {
        assertThat(typeOfCode("FROM events-* | WHERE @timestamp > \"2020-01-01T00:00:00.009Z\""), equalTo("unsupported"));
        assertThat(typeOfCode("FROM events-* | WHERE @timestamp > \"2020-01-01T00:00:00.010Z\""), equalTo("long"));
    }

    /**
     * With {@code date_nanos}, a millisecond holds dates on either side of a constant within it. The rows of an index must not
     * be lost to its resolution: neither those right after an exclusive lower end, nor those right before an exclusive upper end.
     * Each index holds a single document, so that it is left out as soon as the filter of its resolution misses that document.
     */
    public void testExclusiveEndsWithDateNanos() {
        Settings.Builder settings = Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0);
        for (String index : new String[] { "nanos-after-midnight", "nanos-before-one", "nanos-at-one" }) {
            assertAcked(
                client().admin()
                    .indices()
                    .prepareCreate(index)
                    .setSettings(settings)
                    .setMapping("@timestamp", "type=date_nanos", "code", index.equals("nanos-at-one") ? "type=long" : "type=keyword")
            );
        }
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(client().prepareIndex("nanos-after-midnight").setSource("@timestamp", "2024-05-01T00:00:00.000000001Z", "code", "a"));
        bulk.add(client().prepareIndex("nanos-before-one").setSource("@timestamp", "2024-05-01T00:59:59.999999999Z", "code", "b"));
        bulk.add(client().prepareIndex("nanos-at-one").setSource("@timestamp", "2024-05-01T01:00:00.000000000Z", "code", 1));
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());

        // The first index is within the millisecond of the lower end, after it
        assertCount("FROM nanos-* | WHERE @timestamp > \"2024-05-01T00:00:00Z\"", 3);
        assertCount("FROM nanos-* | WHERE @timestamp > \"2024-05-01T00:00:00.000Z\"::datetime", 3);
        assertCount("FROM nanos-* | WHERE @timestamp > \"2024-05-01T00:00:00.000000001Z\"", 2);
        // The last index is right on the upper end, and is left out when the range leaves the end out
        assertCount("FROM nanos-* | WHERE @timestamp < \"2024-05-01T01:00:00Z\"", 2);
        assertThat(typeOfCode("FROM nanos-* | WHERE @timestamp < \"2024-05-01T01:00:00Z\""), equalTo("keyword"));
        assertCount("FROM nanos-* | WHERE @timestamp <= \"2024-05-01T01:00:00Z\"", 3);
        assertThat(typeOfCode("FROM nanos-* | WHERE @timestamp <= \"2024-05-01T01:00:00Z\""), equalTo("unsupported"));
        // The second index is within the millisecond before the upper end
        assertCount("FROM nanos-* | WHERE @timestamp < \"2024-05-01T00:59:59.999999999Z\"", 1);
        assertCount("FROM nanos-* | WHERE @timestamp > \"2024-05-01T00:00:00Z\" AND @timestamp < \"2024-05-01T01:00:00Z\"", 2);
    }

    private void assertCount(String query, long expected) {
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query + " | STATS c = COUNT(*)"))) {
            assertThat(query, getValuesList(response), contains(List.of(expected)));
        }
    }

    /** The type that {@code code} resolves to, which tells the indices that the query was resolved with. */
    private String typeOfCode(String query) {
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query + " | KEEP code | LIMIT 1"))) {
            return response.columns().get(0).outputType();
        }
    }

    /** The two filters are combined: the request filter keeps both indices, the time range of the query only the new one. */
    public void testTimeRangeNarrowsRequestFilterOnTime() {
        QueryBuilder requestFilter = QueryBuilders.rangeQuery("@timestamp").gte("2019-01-01T00:00:00Z");
        String query = "FROM events-* | WHERE " + NEW_DATA + " | STATS s = SUM(code)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).filter(requestFilter))) {
            assertThat(getValuesList(response), contains(List.of((long) DOCS * (DOCS - 1) / 2)));
        }
    }
}
