/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.upgrades;

import com.carrotsearch.randomizedtesting.annotations.Name;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.rest.ObjectPath;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Rolls a strict columnar data stream with range fields over after the upgrade. A backing index created while an older node is in the
 * cluster gets the older index version, so it keeps returning each document's ranges sorted and deduplicated, unless the old cluster
 * already kept their order, also after a force merge. The one created by the upgraded cluster returns them in source order with
 * duplicates. Aggregations and queries over the data stream count the ranges the same way in both.
 */
public class ColumnarRangeArrayOrderRollingUpgradeIT extends AbstractRollingUpgradeTestCase {

    private static final String DATA_STREAM = "rolling-columnar-range-array-order";

    // b sorts before a, and the document lists a first and repeats it.
    private static final String DOCUMENT = """
        {
          "@timestamp": "2024-01-01T00:00:00Z",
          "long_range": [
            { "gte": 20, "lte": 29 },
            { "gte": 4, "lte": 13 },
            { "gte": 20, "lte": 29 },
            { "gte": -3, "lte": 4 }
          ],
          "date_range": [
            { "gte": "2019-09-01T00:00:00.000Z", "lte": "2019-09-15T00:00:00.000Z" },
            { "gte": "2019-07-15T00:00:00.000Z", "lte": "2019-08-15T00:00:00.000Z" },
            { "gte": "2019-09-01T00:00:00.000Z", "lte": "2019-09-15T00:00:00.000Z" }
          ]
        }""";

    private static final List<Map<String, Object>> LONG_RANGES_IN_ORDER = List.of(
        Map.of("gte", 20, "lte", 29),
        Map.of("gte", 4, "lte", 13),
        Map.of("gte", 20, "lte", 29),
        Map.of("gte", -3, "lte", 4)
    );
    private static final List<Map<String, Object>> LONG_RANGES_SORTED = List.of(
        Map.of("gte", -3, "lte", 4),
        Map.of("gte", 4, "lte", 13),
        Map.of("gte", 20, "lte", 29)
    );
    private static final Map<String, Object> SEPTEMBER = Map.of("gte", "2019-09-01T00:00:00.000Z", "lte", "2019-09-15T00:00:00.000Z");
    private static final Map<String, Object> JULY_TO_AUGUST = Map.of("gte", "2019-07-15T00:00:00.000Z", "lte", "2019-08-15T00:00:00.000Z");

    /** Whether the old cluster already kept range array order, which an index created before the upgrade then does too. */
    private static boolean oldClusterKeepsOrder;

    public ColumnarRangeArrayOrderRollingUpgradeIT(@Name("upgradedNodes") int upgradedNodes) {
        super(upgradedNodes);
    }

    public void testRangeArrayOrder() throws Exception {
        if (isOldCluster()) {
            assumeTrue(
                "the old cluster does not support columnar index modes",
                clusterHasCapability("PUT", "/{index}", List.of(), List.of("columnar_index_modes")).orElse(false)
            );
            oldClusterKeepsOrder = clusterHasCapability("PUT", "/{index}", List.of(), List.of("columnar_range_array_order")).orElse(false);
            putTemplate();
            assertOK(client().performRequest(new Request("PUT", "/_data_stream/" + DATA_STREAM)));
            indexDocument();
            return;
        }
        assumeTrue("the old cluster did not support columnar index modes", dataStreamExists());

        // Nodes of either version write to the old backing index the way its index version says.
        indexDocument();
        ensureGreen(DATA_STREAM);
        String oldBackingIndex = getDataStreamBackingIndexNames(DATA_STREAM).getFirst();
        assertSources(oldBackingIndex, oldClusterKeepsOrder);
        assertAggregationsAndQueries();
        if (isUpgradedCluster() == false) {
            return;
        }

        forceMerge(oldBackingIndex);
        assertSources(oldBackingIndex, oldClusterKeepsOrder);

        assertOK(client().performRequest(new Request("POST", "/" + DATA_STREAM + "/_rollover")));
        List<String> backingIndices = getDataStreamBackingIndexNames(DATA_STREAM);
        assertThat(backingIndices, hasSize(2));
        String newBackingIndex = backingIndices.getLast();
        indexDocument();
        indexDocument();
        ensureGreen(DATA_STREAM);
        assertSources(newBackingIndex, true);
        forceMerge(newBackingIndex);
        assertSources(newBackingIndex, true);
        assertSources(oldBackingIndex, oldClusterKeepsOrder);
        assertAggregationsAndQueries();
    }

    private static void putTemplate() throws IOException {
        Request request = new Request("PUT", "/_index_template/" + DATA_STREAM);
        request.setJsonEntity(Strings.format("""
            {
              "index_patterns": [ "%s" ],
              "data_stream": {},
              "priority": 500,
              "template": {
                "settings": { "index.mode": "columnar", "index.number_of_shards": 1, "index.number_of_replicas": 0 },
                "mappings": {
                  "properties": {
                    "@timestamp": { "type": "date" },
                    "long_range": { "type": "long_range" },
                    "date_range": { "type": "date_range" }
                  }
                }
              }
            }""", DATA_STREAM));
        assertOK(client().performRequest(request));
    }

    private static void indexDocument() throws IOException {
        Request request = new Request("POST", "/" + DATA_STREAM + "/_doc");
        request.addParameter("refresh", "true");
        request.setJsonEntity(DOCUMENT);
        assertOK(client().performRequest(request));
    }

    /** Every document of {@code index} holds the ranges of {@link #DOCUMENT}, in source order or sorted and deduplicated. */
    private static void assertSources(String index, boolean keepsOrder) throws IOException {
        Request request = new Request("GET", "/" + index + "/_search");
        request.addParameter("size", "100");
        List<Map<String, Object>> hits = ObjectPath.evaluate(entityAsMap(client().performRequest(request)), "hits.hits");
        assertThat("documents in [" + index + "]", hits.isEmpty(), equalTo(false));
        for (Map<String, Object> hit : hits) {
            Map<?, ?> source = (Map<?, ?>) hit.get("_source");
            String label = index + "/" + hit.get("_id");
            if (keepsOrder) {
                assertThat(label, source.get("long_range"), equalTo(LONG_RANGES_IN_ORDER));
                assertThat(label, source.get("date_range"), equalTo(List.of(SEPTEMBER, JULY_TO_AUGUST, SEPTEMBER)));
            } else {
                assertThat(label, source.get("long_range"), equalTo(LONG_RANGES_SORTED));
                assertThat(label, source.get("date_range"), equalTo(List.of(JULY_TO_AUGUST, SEPTEMBER)));
            }
        }
    }

    /**
     * Every document holds the same ranges, so each bucket a range reaches counts every document once, and a range query matches every
     * document or none, whichever backing index it is in.
     */
    private static void assertAggregationsAndQueries() throws IOException {
        Request count = new Request("GET", "/" + DATA_STREAM + "/_count");
        int docs = ObjectPath.evaluate(entityAsMap(client().performRequest(count)), "count");

        Request request = new Request("GET", "/" + DATA_STREAM + "/_search");
        request.setJsonEntity("""
            {
              "size": 0,
              "aggs": {
                "histo": { "histogram": { "field": "long_range", "interval": 5 } },
                "date_histo": { "date_histogram": { "field": "date_range", "calendar_interval": "month" } },
                "card": { "cardinality": { "field": "long_range" } }
              }
            }""");
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        List<Map<String, Object>> buckets = ObjectPath.evaluate(response, "aggregations.histo.buckets");
        assertThat(buckets.stream().map(b -> b.get("doc_count")).toList(), equalTo(List.of(docs, docs, docs, docs, 0, docs, docs)));
        List<Map<String, Object>> dateBuckets = ObjectPath.evaluate(response, "aggregations.date_histo.buckets");
        assertThat(dateBuckets.stream().map(b -> b.get("doc_count")).toList(), equalTo(List.of(docs, docs, docs)));
        assertThat(ObjectPath.evaluate(response, "aggregations.card.value"), equalTo(1));

        assertThat(rangeQueryCount(0, 2), equalTo(docs));
        assertThat(rangeQueryCount(14, 19), equalTo(0));
    }

    private static int rangeQueryCount(int from, int to) throws IOException {
        Request request = new Request("GET", "/" + DATA_STREAM + "/_count");
        request.setJsonEntity(Strings.format("""
            { "query": { "range": { "long_range": { "gte": %d, "lte": %d } } } }""", from, to));
        return ObjectPath.evaluate(entityAsMap(client().performRequest(request)), "count");
    }

    private static void forceMerge(String index) throws IOException {
        Request request = new Request("POST", "/" + index + "/_forcemerge");
        request.addParameter("max_num_segments", "1");
        assertOK(client().performRequest(request));
    }

    private static boolean dataStreamExists() throws IOException {
        try {
            return client().performRequest(new Request("GET", "/_data_stream/" + DATA_STREAM)).getStatusLine().getStatusCode() == 200;
        } catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() == 404) {
                return false;
            }
            throw e;
        }
    }
}
