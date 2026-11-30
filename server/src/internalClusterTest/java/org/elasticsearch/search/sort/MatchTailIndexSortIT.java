/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.sort;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.index.query.QueryBuilders.rangeQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.hamcrest.Matchers.equalTo;

/**
 * A match-all query sorted by {@code @timestamp} ascending reads only the end of each segment of an index sorted by descending
 * {@code @timestamp}. That is only correct if the last documents are the ones with the smallest timestamps. These tests cover
 * cases where they are not.
 * <p>
 * The tail is only used if the data stream timestamp mapper is enabled, because it makes sure that every document has exactly
 * one {@code @timestamp} value. Most tests enable it on a plain index. Tests that need a document with no value or with many
 * values index it first and enable the mapper after, which does not check old documents, so each segment must still be checked.
 */
public class MatchTailIndexSortIT extends ESIntegTestCase {

    private static final String INDEX = "match_tail_index_sort";

    /** Documents without a timestamp sort last, so with more of them than hits the end of the segment holds no top hit. */
    public void testDocumentsWithoutTimestampFillTheEndOfTheSegment() throws Exception {
        createIndexWithoutDataStreamTimestamp(descendingTimestampSort(), "date");
        List<Map<String, Object>> docs = new ArrayList<>();
        for (long i = 0; i < 50; i++) {
            docs.add(Map.of("@timestamp", 1000 + i));
        }
        for (int i = 0; i < 20; i++) {
            docs.add(Map.of());
        }
        indexBatch(docs);
        enableDataStreamTimestamp();
        assertNoFailures(indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get());

        assertAscSortTimestamps(5, List.of(1000L, 1001L, 1002L, 1003L, 1004L));
    }

    /**
     * The segments of a shard share one queue, so a segment can start with a full queue. If it has fewer documents than the
     * queue holds, its tail is the whole segment.
     */
    public void testSegmentWithFewerDocumentsThanHits() {
        createIndex(descendingTimestampSort());
        List<Map<String, Object>> large = new ArrayList<>();
        for (long i = 0; i < 25; i++) {
            large.add(Map.of("@timestamp", 2000 + i));
        }
        List<Map<String, Object>> small = new ArrayList<>();
        for (long i = 0; i < 5; i++) {
            small.add(Map.of("@timestamp", 1000 + i));
        }
        // A refresh per batch gives a large segment and a small one
        indexBatch(large);
        indexBatch(small);

        assertAscSortTimestamps(10, List.of(1000L, 1001L, 1002L, 1003L, 1004L, 2000L, 2001L, 2002L, 2003L, 2004L));
    }

    /**
     * Only some documents have {@code host.name}, and always the same value. Documents without one are a separate group of the
     * index sort, so the segment is not sorted by timestamp. The timestamps alternate between the two groups, so the smallest
     * ones are in both, whichever group is last.
     * <p>
     * The index sort is set explicitly, because logsdb sorts on {@code host.name} only through a private setting that the logsdb
     * plugin sets.
     */
    public void testSomeDocumentsWithoutHostName() {
        createIndex(
            Settings.builder()
                .put("index.mode", "logsdb")
                .put("index.mapping.use_doc_values_skipper", true)
                .putList("index.sort.field", "host.name", "@timestamp")
                .putList("index.sort.order", "asc", "desc")
                .build()
        );
        List<Map<String, Object>> docs = new ArrayList<>();
        for (long i = 0; i < 14; i++) {
            Map<String, Object> doc = new HashMap<>();
            doc.put("@timestamp", 1000 + i);
            if (i % 2 == 0) {
                doc.put("host.name", "foo");
            }
            docs.add(doc);
        }
        indexBatch(docs);
        assertNoFailures(indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get());

        assertAscSortTimestamps(2, List.of(1000L, 1001L));
    }

    public void testMultiValuedTimestampIndexedBeforeEnablingTheMapper() throws Exception {
        createIndexWithoutDataStreamTimestamp(descendingTimestampSort(), "date");
        List<Map<String, Object>> docs = new ArrayList<>();
        docs.add(Map.of("@timestamp", List.of(1000L, 90_000L)));
        for (long i = 0; i < 50; i++) {
            docs.add(Map.of("@timestamp", 2000 + i));
        }
        for (long i = 0; i < 20; i++) {
            docs.add(Map.of("@timestamp", 100_000 + i));
        }
        indexBatch(docs);
        enableDataStreamTimestamp();
        assertNoFailures(indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get());

        assertAscSortTimestamps(5, List.of(1000L, 2000L, 2001L, 2002L, 2003L));
    }

    /** Enabling the mapper does not check the documents that are already in the index. */
    private void enableDataStreamTimestamp() throws IOException {
        assertAcked(
            indicesAdmin().preparePutMapping(INDEX)
                .setSource(
                    XContentFactory.jsonBuilder()
                        .startObject()
                        .startObject("_data_stream_timestamp")
                        .field("enabled", true)
                        .endObject()
                        .endObject()
                )
        );
    }

    public void testMinValueTimestamp() {
        createIndexWithoutDataStreamTimestamp(descendingTimestampSort(), "long");
        List<Map<String, Object>> docs = new ArrayList<>();
        for (long i = 0; i < 30; i++) {
            docs.add(Map.of("@timestamp", 1000 + i));
        }
        for (int i = 0; i < 30; i++) {
            docs.add(Map.of());
        }
        // Indexed last, so it is after the documents without a value
        docs.add(Map.of("@timestamp", Long.MIN_VALUE));
        indexBatch(docs);

        assertAscSortTimestamps(5, List.of(Long.MIN_VALUE, 1000L, 1001L, 1002L, 1003L));
    }

    /** The tail holds the smallest timestamps, but the post filter rejects them. */
    public void testPostFilter() {
        createSegment(3000);
        assertSameAsWithoutMatchTail(
            query -> prepareSearch(INDEX).setQuery(query)
                .setPostFilter(termQuery("keep", true))
                .addSort("@timestamp", SortOrder.ASC)
                .setTrackTotalHits(true)
                .setSize(5)
        );
    }

    /** With a minimum score the collector counts the hits, so it must see every document. */
    public void testMinScore() {
        createSegment(3000);
        assertSameAsWithoutMatchTail(
            query -> prepareSearch(INDEX).setQuery(query)
                .setMinScore(0.5f)
                .addSort("@timestamp", SortOrder.ASC)
                .setTrackTotalHits(true)
                .setSize(5)
        );
    }

    /** Terminate after collects the first documents of the segment, not its tail. */
    public void testTerminateAfter() {
        createSegment(1500);
        assertSameAsWithoutMatchTail(
            query -> prepareSearch(INDEX).setQuery(query)
                .setTerminateAfter(100)
                .addSort("@timestamp", SortOrder.ASC)
                .setTrackTotalHits(true)
                .setSize(5)
        );
    }

    /** A scroll page after the first one only accepts documents after the last one it returned, so not the tail. */
    public void testScroll() {
        createSegment(1500);
        assertThat(scrollTimestamps(matchAllQuery()), equalTo(scrollTimestamps(everyDocument())));
    }

    /** Documents with the same timestamp can come in any order, and a second sort key can prefer the ones before the tail. */
    public void testSecondSortKey() {
        createSegmentWithTiedTimestamps();
        assertNoFailuresAndResponse(
            prepareSearch(INDEX).setQuery(matchAllQuery())
                .addSort("@timestamp", SortOrder.ASC)
                .addSort("host.name", SortOrder.ASC)
                .setSize(3),
            response -> {
                List<Object> actual = new ArrayList<>();
                response.getHits().forEach(hit -> actual.add(hit.getSortValues()[1]));
                assertThat(actual, equalTo(List.<Object>of("h0", "h1", "h2")));
            }
        );
    }

    /** A point in time search sorts on {@code _shard_doc} after the sort keys, and the next page starts after the last hit. */
    public void testPointInTimePages() {
        createSegmentWithTiedTimestamps();
        BytesReference pit = openPointInTime();
        try {
            Set<String> ids = new HashSet<>();
            Object[] searchAfter = null;
            while (true) {
                SearchRequestBuilder search = prepareSearch().setQuery(matchAllQuery())
                    .setPointInTime(new PointInTimeBuilder(pit))
                    .addSort("@timestamp", SortOrder.ASC)
                    .setSize(7);
                if (searchAfter != null) {
                    search.searchAfter(searchAfter);
                }
                SearchResponse response = search.get();
                try {
                    SearchHit[] hits = response.getHits().getHits();
                    if (hits.length == 0) {
                        break;
                    }
                    for (SearchHit hit : hits) {
                        ids.add(hit.getId());
                    }
                    searchAfter = hits[hits.length - 1].getSortValues();
                } finally {
                    response.decRef();
                }
            }
            assertThat(ids.size(), equalTo(60));
        } finally {
            closePointInTime(pit);
        }
    }

    private BytesReference openPointInTime() {
        OpenPointInTimeRequest request = new OpenPointInTimeRequest(INDEX).keepAlive(TimeValue.timeValueMinutes(1));
        return client().execute(TransportOpenPointInTimeAction.TYPE, request).actionGet().getPointInTimeId();
    }

    private void closePointInTime(BytesReference pit) {
        client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pit)).actionGet();
    }

    /** One segment where the 10 smallest timestamps are the same, and the best documents for a second sort key come first. */
    private void createSegmentWithTiedTimestamps() {
        createIndex(descendingTimestampSort());
        List<Map<String, Object>> docs = new ArrayList<>();
        for (long i = 0; i < 50; i++) {
            docs.add(Map.of("@timestamp", 2000 + i, "host.name", "z"));
        }
        for (int i = 0; i < 10; i++) {
            docs.add(Map.of("@timestamp", 1000L, "host.name", "h" + i));
        }
        indexBatch(docs);
        assertNoFailures(indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get());
    }

    private List<List<Object>> scrollTimestamps(QueryBuilder query) {
        List<List<Object>> pages = new ArrayList<>();
        SearchResponse response = prepareSearch(INDEX).setQuery(query)
            .addSort("@timestamp", SortOrder.ASC)
            .setSize(5)
            .setScroll(TimeValue.timeValueMinutes(1))
            .get();
        try {
            for (int page = 0; page < 3; page++) {
                List<Object> timestamps = new ArrayList<>();
                response.getHits().forEach(hit -> timestamps.add(hit.getSortValues()[0]));
                pages.add(timestamps);
                // Get the next page before releasing this one, so the finally block releases a live response if the fetch fails
                SearchResponse next = client().prepareSearchScroll(response.getScrollId()).setScroll(TimeValue.timeValueMinutes(1)).get();
                response.decRef();
                response = next;
            }
        } finally {
            clearScroll(response.getScrollId());
            response.decRef();
        }
        return pages;
    }

    /**
     * One segment with {@code numDocs} documents. From 2048 documents on, a match-all query gets a dense scorer. Documents from
     * 1000 on have {@code keep}, so the smallest timestamps, at the end of the segment, do not.
     */
    private void createSegment(int numDocs) {
        createIndex(descendingTimestampSort());
        List<Map<String, Object>> docs = new ArrayList<>();
        for (long i = 0; i < numDocs; i++) {
            docs.add(Map.of("@timestamp", 1000 + i, "keep", i >= 1000));
        }
        indexBatch(docs);
        assertNoFailures(indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get());
    }

    /** A range query that matches every document does not use the match tail, but reads the documents in the same order. */
    private static QueryBuilder everyDocument() {
        return rangeQuery("@timestamp").gte(0);
    }

    private void assertSameAsWithoutMatchTail(Function<QueryBuilder, SearchRequestBuilder> search) {
        List<Object> expected = new ArrayList<>();
        long[] expectedTotal = new long[1];
        assertNoFailuresAndResponse(search.apply(everyDocument()), response -> {
            response.getHits().forEach(hit -> expected.add(hit.getSortValues()[0]));
            expectedTotal[0] = response.getHits().getTotalHits().value();
        });
        assertNoFailuresAndResponse(search.apply(matchAllQuery()), response -> {
            List<Object> actual = new ArrayList<>();
            response.getHits().forEach(hit -> actual.add(hit.getSortValues()[0]));
            assertThat(actual, equalTo(expected));
            assertThat(response.getHits().getTotalHits().value(), equalTo(expectedTotal[0]));
        });
    }

    private static Settings descendingTimestampSort() {
        return Settings.builder().put("index.sort.field", "@timestamp").put("index.sort.order", "desc").build();
    }

    /** Creates an index with the data stream timestamp mapper, as a backing index of a data stream has. */
    private void createIndex(Settings sortSettings) {
        createIndex(sortSettings, "date", true);
    }

    /** Creates an index without the data stream timestamp mapper, so a document can have no timestamp or many. */
    private void createIndexWithoutDataStreamTimestamp(Settings sortSettings, String timestampType) {
        createIndex(sortSettings, timestampType, false);
    }

    private void createIndex(Settings sortSettings, String timestampType, boolean dataStreamTimestamp) {
        XContentBuilder mapping;
        try {
            mapping = XContentFactory.jsonBuilder().startObject();
            if (dataStreamTimestamp) {
                mapping.startObject("_data_stream_timestamp").field("enabled", true).endObject();
            }
            mapping.startObject("properties");
            mapping.startObject("@timestamp").field("type", timestampType);
            if (timestampType.equals("date")) {
                mapping.field("format", "epoch_millis");
            }
            mapping.endObject();
            mapping.startObject("host.name").field("type", "keyword").endObject();
            mapping.startObject("keep").field("type", "boolean").endObject();
            mapping.endObject().endObject();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        assertAcked(
            indicesAdmin().prepareCreate(INDEX)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.refresh_interval", "-1")
                        .put(sortSettings)
                )
                .setMapping(mapping)
        );
    }

    /** Indexes the documents and refreshes, which makes a new segment. */
    private void indexBatch(List<Map<String, Object>> docs) {
        BulkRequestBuilder bulk = client().prepareBulk();
        for (Map<String, Object> doc : docs) {
            bulk.add(prepareIndex(INDEX).setSource(doc));
        }
        assertNoFailures(bulk.get());
        refresh(INDEX);
    }

    private void assertAscSortTimestamps(int size, List<Long> expected) {
        assertNoFailuresAndResponse(
            prepareSearch(INDEX).setQuery(matchAllQuery()).addSort("@timestamp", SortOrder.ASC).setSize(size),
            response -> {
                List<Object> actual = new ArrayList<>();
                response.getHits().forEach(hit -> actual.add(hit.getSortValues()[0]));
                assertThat(actual, equalTo(new ArrayList<Object>(expected)));
            }
        );
    }
}
