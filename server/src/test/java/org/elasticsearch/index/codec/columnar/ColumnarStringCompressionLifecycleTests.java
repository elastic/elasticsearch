/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.elasticsearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.BucketOrder;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.IntPredicate;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class ColumnarStringCompressionLifecycleTests extends ESSingleNodeTestCase {

    private static final String CONTROL = "control";
    private static final String TUNED = "tuned";
    private static final String CHUNK_SIZE = "index.columnar.string.compression.chunk_size";
    private static final String LEVEL = "index.columnar.string.compression.level";
    private static final int GENERATION = 3000;
    private static final int CATEGORIES = 20;

    private final String[] blocks = { randomAlphaOfLength(6 * 1024), randomAlphaOfLength(6 * 1024), randomAlphaOfLength(6 * 1024) };
    private final Set<Integer> deleted = new HashSet<>();
    private Settings settings;
    private int indexed;

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires the columnar string compression settings to be available", IndexSettings.columnarStringCompressionAvailable());
        settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR).getName())
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0)
            .put("index.compound_format", false)
            .put("index.merge.policy.segments_per_tier", 100)
            .put("index.refresh_interval", "-1")
            .build();
    }

    public void testTheTextSettingsNeverChangeWhatAReaderObservesAcrossTheLifecycle() throws IOException {
        createIndex(CONTROL, Settings.EMPTY);
        createIndex(TUNED, Settings.builder().put(CHUNK_SIZE, "64kb").put(LEVEL, 3).build());

        indexGeneration(0);
        flushAndRefresh();
        assertSameResults("first generation");
        final Map<String, Long> firstSegmentBefore = cndBytesBySegment(TUNED);
        assertEquals("one segment per generation so far", 1, firstSegmentBefore.size());

        assertAcked(indicesAdmin().prepareClose(TUNED));
        assertAcked(indicesAdmin().prepareUpdateSettings(TUNED).setSettings(Settings.builder().put(CHUNK_SIZE, "4mb").put(LEVEL, 9)));
        assertAcked(indicesAdmin().prepareOpen(TUNED));
        ensureGreen(TUNED);
        assertSettings(TUNED, "4mb", "9");
        assertSettings(CONTROL, null, null);

        indexGeneration(GENERATION);
        flushAndRefresh();
        final Map<String, Long> bothGenerations = cndBytesBySegment(TUNED);
        assertEquals("the two generations are separate segments written under different settings", 2, bothGenerations.size());
        assertEquals(
            "changing the settings did not rewrite the segment that was already written",
            firstSegmentBefore.entrySet().iterator().next().getValue(),
            bothGenerations.get(firstSegmentBefore.keySet().iterator().next())
        );
        assertSameResults("both generations");
        assertSegmentsDifferFromTheControl(bothGenerations, cndBytesBySegment(CONTROL));

        deleteSomeDocuments();
        flushAndRefresh();
        assertSameResults("after deletions");

        assertThat(
            "no merge has collapsed the generations before the one this test asks for (soft deletes add a segment of their own)",
            cndBytesBySegment(TUNED).size(),
            greaterThanOrEqualTo(2)
        );
        assertEquals(0, indicesAdmin().prepareForceMerge(CONTROL, TUNED).setMaxNumSegments(1).get().getFailedShards());
        flushAndRefresh();
        assertEquals(1, cndBytesBySegment(TUNED).size());
        assertSameResults("after the merge");

        assertAcked(indicesAdmin().prepareClose(CONTROL, TUNED));
        assertAcked(indicesAdmin().prepareOpen(CONTROL, TUNED));
        ensureGreen(CONTROL, TUNED);
        assertSettings(TUNED, "4mb", "9");
        assertSettings(CONTROL, null, null);
        assertSameResults("after closing and reopening");
    }

    private void createIndex(String index, Settings extra) {
        assertAcked(indicesAdmin().prepareCreate(index).setSettings(Settings.builder().put(settings).put(extra)).setMapping(MAPPING));
        ensureGreen(index);
    }

    private static final String MAPPING = """
        {
          "properties": {
            "@timestamp": { "type": "date" },
            "count": { "type": "long" },
            "host": { "type": "keyword" },
            "message": { "type": "text", "index": false },
            "note": { "type": "keyword" }
          }
        }
        """;

    private List<String> hostsOf(int id) {
        if (id % 37 == 0) {
            return List.of();
        }
        if (id % 5 < 2) {
            return List.of("unique-" + id + "-" + "x".repeat(40));
        }
        final String category = Strings.format("h%02d", id % CATEGORIES);
        if (id % 11 == 0) {
            final String other = Strings.format("h%02d", (id + 7) % CATEGORIES);
            return List.of(category, other);
        }
        if (id % 53 == 0) {
            return List.of("");
        }
        return List.of(category);
    }

    private String messageOf(int id) {
        if (id % 25 != 0) {
            return null;
        }
        return id % 125 == 0 ? "" : blocks[id % blocks.length];
    }

    private void indexGeneration(int firstId) {
        indexed = firstId + GENERATION;
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (String index : List.of(CONTROL, TUNED)) {
            for (int id = firstId; id < firstId + GENERATION; id++) {
                final StringBuilder source = new StringBuilder("{\"@timestamp\":").append(1_700_000_000_000L + id)
                    .append(",\"count\":")
                    .append(id)
                    .append(",\"note\":\"n")
                    .append(id % 5)
                    .append('"');
                final List<String> hosts = hostsOf(id);
                if (hosts.isEmpty() == false) {
                    source.append(",\"host\":[");
                    for (int i = 0; i < hosts.size(); i++) {
                        source.append(i == 0 ? "" : ",").append('"').append(hosts.get(i)).append('"');
                    }
                    source.append(']');
                }
                final String message = messageOf(id);
                if (message != null) {
                    source.append(",\"message\":\"").append(message).append('"');
                }
                source.append('}');
                bulk.add(prepareIndex(index).setId(Integer.toString(id)).setSource(source.toString(), XContentType.JSON));
            }
        }
        assertFalse(bulk.get().hasFailures());
    }

    private void deleteSomeDocuments() {
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (int id = 0; id < 2 * GENERATION; id++) {
            if (id % 7 == 3) {
                deleted.add(id);
                bulk.add(new DeleteRequest(CONTROL, Integer.toString(id)));
                bulk.add(new DeleteRequest(TUNED, Integer.toString(id)));
            }
        }
        assertFalse(bulk.get().hasFailures());
    }

    private void flushAndRefresh() {
        indicesAdmin().prepareFlush(CONTROL, TUNED).setForce(true).get();
        indicesAdmin().prepareRefresh(CONTROL, TUNED).get();
    }

    private List<Integer> liveIds() {
        final List<Integer> ids = new ArrayList<>();
        for (int id = 0; id < indexed; id++) {
            if (deleted.contains(id) == false) {
                ids.add(id);
            }
        }
        return ids;
    }

    private void assertSameResults(String phase) {
        final List<Integer> live = liveIds();
        final String where = " (" + phase + ")";

        for (String index : List.of(CONTROL, TUNED)) {
            assertEquals("document count of " + index + where, live.size(), documentCount(index));
        }

        final Map<String, Map<String, Object>> controlSources = sources(CONTROL);
        final Map<String, Map<String, Object>> tunedSources = sources(TUNED);
        assertEquals("_source of every document" + where, controlSources, tunedSources);
        for (int id : live) {
            final Map<String, Object> source = tunedSources.get(Integer.toString(id));
            assertEquals("count of " + id + where, id, ((Number) source.get("count")).intValue());
            final String message = messageOf(id);
            assertEquals("message of " + id + where, message, source.get("message"));
        }

        final String frequent = "h" + Strings.format("%02d", between(0, CATEGORIES - 1));
        assertIds("term on host" + where, QueryBuilders.termQuery("host", frequent), idsWhere(live, id -> hostsOf(id).contains(frequent)));
        assertIds(
            "range on host" + where,
            QueryBuilders.rangeQuery("host").gte("h05").lte("h12"),
            idsWhere(live, id -> hostsOf(id).stream().anyMatch(host -> host.compareTo("h05") >= 0 && host.compareTo("h12") <= 0))
        );
        assertIds("exists host" + where, QueryBuilders.existsQuery("host"), idsWhere(live, id -> hostsOf(id).isEmpty() == false));
        assertIds("exists message" + where, QueryBuilders.existsQuery("message"), idsWhere(live, id -> messageOf(id) != null));
        assertIds("exists note" + where, QueryBuilders.existsQuery("note"), idsWhere(live, id -> true));
        assertIds("empty host" + where, QueryBuilders.termQuery("host", ""), idsWhere(live, id -> hostsOf(id).contains("")));

        final Map<String, Long> expectedBuckets = new TreeMap<>();
        for (int id : live) {
            for (String host : new TreeSet<>(hostsOf(id))) {
                if (host.startsWith("h")) {
                    expectedBuckets.merge(host, 1L, Long::sum);
                }
            }
        }
        final Map<String, Long> controlBuckets = hostBuckets(CONTROL);
        assertEquals("terms aggregation on host" + where, controlBuckets, hostBuckets(TUNED));
        assertEquals("terms aggregation against the documents" + where, expectedBuckets, controlBuckets);

        assertEquals("sorted by host" + where, sortedIds(CONTROL, "host"), sortedIds(TUNED, "host"));
        assertEquals("sorted by count" + where, idsInOrder(live), sortedIds(TUNED, "count"));
        assertEquals("host and count as doc values" + where, docValueFields(CONTROL), docValueFields(TUNED));
        assertMultiGet(live, where);
    }

    private Set<String> idsWhere(List<Integer> live, IntPredicate predicate) {
        final Set<String> ids = new TreeSet<>();
        for (int id : live) {
            if (predicate.test(id)) {
                ids.add(Integer.toString(id));
            }
        }
        return ids;
    }

    private List<String> idsInOrder(List<Integer> live) {
        final List<String> ids = new ArrayList<>();
        for (int id : live) {
            ids.add(Integer.toString(id));
        }
        return ids;
    }

    private long documentCount(String index) {
        final long[] count = new long[1];
        assertNoFailuresAndResponse(
            client().prepareSearch(index).setSize(0).setTrackTotalHits(true),
            response -> count[0] = response.getHits().getTotalHits().value()
        );
        return count[0];
    }

    private Map<String, Map<String, Object>> sources(String index) {
        final Map<String, Map<String, Object>> sources = new LinkedHashMap<>();
        assertNoFailuresAndResponse(
            client().prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(10_000).addSort("count", SortOrder.ASC),
            response -> response.getHits().forEach(hit -> sources.put(hit.getId(), hit.getSourceAsMap()))
        );
        return sources;
    }

    private void assertIds(String what, QueryBuilder query, Set<String> expected) {
        for (String index : List.of(CONTROL, TUNED)) {
            final Set<String> actual = new TreeSet<>();
            assertNoFailuresAndResponse(
                client().prepareSearch(index).setQuery(query).setSize(10_000).setTrackTotalHits(true),
                response -> response.getHits().forEach(hit -> actual.add(hit.getId()))
            );
            assertEquals(what + " in " + index, expected, actual);
        }
    }

    private Map<String, Long> hostBuckets(String index) {
        final Map<String, Long> buckets = new TreeMap<>();
        assertNoFailuresAndResponse(
            client().prepareSearch(index)
                .setSize(0)
                .addAggregation(AggregationBuilders.terms("hosts").field("host").size(CATEGORIES + 5).order(BucketOrder.count(false))),
            response -> {
                final Terms terms = response.getAggregations().get("hosts");
                terms.getBuckets().forEach(bucket -> {
                    final String key = bucket.getKeyAsString();
                    if (key.startsWith("h")) {
                        buckets.put(key, bucket.getDocCount());
                    }
                });
            }
        );
        return buckets;
    }

    private List<String> sortedIds(String index, String field) {
        final List<String> ids = new ArrayList<>();
        assertNoFailuresAndResponse(
            client().prepareSearch(index).setSize(10_000).addSort(field, SortOrder.ASC).addSort("count", SortOrder.ASC),
            response -> response.getHits().forEach(hit -> ids.add(hit.getId()))
        );
        return ids;
    }

    private Map<String, Object> docValueFields(String index) {
        final Map<String, Object> fields = new TreeMap<>();
        assertNoFailuresAndResponse(
            client().prepareSearch(index)
                .setSize(10_000)
                .addDocValueField("host")
                .addDocValueField("count")
                .addSort("count", SortOrder.ASC),
            response -> response.getHits().forEach(hit -> {
                fields.put(hit.getId() + "/host", hit.field("host") == null ? null : hit.field("host").getValues());
                fields.put(hit.getId() + "/count", hit.field("count").getValues());
            })
        );
        return fields;
    }

    private void assertMultiGet(List<Integer> live, String where) {
        final List<Integer> sample = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            sample.add(live.get(between(0, live.size() - 1)));
        }
        for (String index : List.of(CONTROL, TUNED)) {
            final var request = client().prepareMultiGet();
            sample.forEach(id -> request.add(index, Integer.toString(id)));
            final MultiGetItemResponse[] responses = request.get().getResponses();
            for (int i = 0; i < responses.length; i++) {
                final int id = sample.get(i);
                assertTrue("document " + id + " in " + index + where, responses[i].getResponse().isExists());
                final Map<String, Object> source = responses[i].getResponse().getSourceAsMap();
                assertEquals("message of " + id + " in " + index + where, messageOf(id), source.get("message"));
                assertEquals("note of " + id + " in " + index + where, "n" + id % 5, source.get("note"));
            }
        }
    }

    private void assertSettings(String index, String chunkSize, String level) {
        final GetSettingsResponse response = indicesAdmin().prepareGetSettings(TEST_REQUEST_TIMEOUT, index).get();
        assertEquals("chunk size of " + index, chunkSize, response.getSetting(index, CHUNK_SIZE));
        assertEquals("level of " + index, level, response.getSetting(index, LEVEL));
    }

    private Map<String, Long> cndBytesBySegment(String index) throws IOException {
        return ColumnDataFiles.bySegment(getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0));
    }

    private void assertSegmentsDifferFromTheControl(Map<String, Long> tuned, Map<String, Long> control) {
        assertEquals(tuned.size(), control.size());
        final List<Long> tunedSizes = new ArrayList<>(tuned.values());
        final List<Long> controlSizes = new ArrayList<>(control.values());
        for (int generation = 0; generation < tunedSizes.size(); generation++) {
            assertNotEquals(
                "generation " + generation + " is laid out differently from the same documents under the default settings",
                controlSizes.get(generation),
                tunedSizes.get(generation)
            );
            assertThat(tunedSizes.get(generation), greaterThanOrEqualTo(1L));
        }
    }
}
