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
import org.elasticsearch.client.Response;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.rest.ObjectPath;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * An index created before the version that made strictly columnar indices drop null array elements keeps recording them after the
 * upgrade, and an index created by the upgraded cluster drops them.
 *
 * <p>The new behaviour is only asserted on a fully upgraded cluster: an index created while an older node is still in the cluster gets
 * the older index version, and with it the older semantics. An old cluster that already drops nulls creates its index with the new
 * behaviour, which the upgrade does not change either.
 *
 * <p>The old index has a replica, and every phase after the old cluster writes to it. A write the mixed cluster applies can have its
 * primary on a node of one version and its replica on a node of the other, so each document is read from every copy of its shard.
 */
public class ColumnarNullElementsRollingUpgradeIT extends AbstractRollingUpgradeTestCase {

    private static final String OLD_INDEX = "rolling-columnar-null-elements-old";
    private static final String NEW_INDEX = "rolling-columnar-null-elements-new";
    private static final String SETTINGS_AND_MAPPINGS = """
        {
          "settings": {
            "index.mode": "columnar",
            "index.number_of_shards": 3,
            "index.number_of_replicas": 1
          },
          "mappings": {
            "properties": {
              "@timestamp": { "type": "date" },
              "kwd": { "type": "keyword", "index": true },
              "lng": { "type": "long" },
              "ip": { "type": "ip" },
              "flat": { "type": "flattened" }
            }
          }
        }""";

    /**
     * Whether the old cluster already dropped nulls when it created {@link #OLD_INDEX}. It does when it is a build with this change, such
     * as an upgrade from the current version or from a branch the change was backported to.
     */
    private static boolean oldClusterDropsNulls;

    private final int upgradedNodes;

    public ColumnarNullElementsRollingUpgradeIT(@Name("upgradedNodes") int upgradedNodes) {
        super(upgradedNodes);
        this.upgradedNodes = upgradedNodes;
    }

    public void testNullElements() throws Exception {
        if (isOldCluster()) {
            assumeTrue(
                "the old cluster does not support columnar index modes",
                clusterHasCapability("PUT", "/{index}", List.of(), List.of("columnar_index_modes")).orElse(false)
            );
            oldClusterDropsNulls = clusterHasCapability("PUT", "/{index}", List.of(), List.of("columnar_drops_null_elements")).orElse(
                false
            );
            createIndexWithNullElements(OLD_INDEX);
            return;
        }
        assumeTrue("the old cluster did not support columnar index modes", indexExists(OLD_INDEX));

        ensureGreen(OLD_INDEX);
        assertDocuments(OLD_INDEX, oldClusterDropsNulls, "1", "2");

        // The index was created by the old cluster, so the nodes of either version apply its behaviour to the documents written to it
        // now, the primary and the replica alike.
        String valuedId = "phase-" + upgradedNodes + "-valued";
        String nullOnlyId = "phase-" + upgradedNodes + "-null-only";
        indexDocs(OLD_INDEX, valuedId, nullOnlyId);
        ensureGreen(OLD_INDEX);
        assertOnEveryCopy(OLD_INDEX, oldClusterDropsNulls, valuedId, ColumnarNullElementsRollingUpgradeIT::assertValued);
        assertOnEveryCopy(OLD_INDEX, oldClusterDropsNulls, nullOnlyId, ColumnarNullElementsRollingUpgradeIT::assertNullOnly);
        if (isUpgradedCluster() == false) {
            return;
        }

        // The upgrade does not change what the old index does with a null, for the documents written after it as much as for the ones
        // before, and a merge does not either.
        assertDocuments(OLD_INDEX, oldClusterDropsNulls, "1", "2");
        forceMerge(OLD_INDEX);
        assertDocuments(OLD_INDEX, oldClusterDropsNulls, "1", "2");
        for (int phase = 1; phase <= upgradedNodes; phase++) {
            assertOnEveryCopy(
                OLD_INDEX,
                oldClusterDropsNulls,
                "phase-" + phase + "-valued",
                ColumnarNullElementsRollingUpgradeIT::assertValued
            );
            assertOnEveryCopy(
                OLD_INDEX,
                oldClusterDropsNulls,
                "phase-" + phase + "-null-only",
                ColumnarNullElementsRollingUpgradeIT::assertNullOnly
            );
        }

        createIndexWithNullElements(NEW_INDEX);
        ensureGreen(NEW_INDEX);
        assertDocuments(NEW_INDEX, true, "1", "2");
        forceMerge(NEW_INDEX);
        assertDocuments(NEW_INDEX, true, "1", "2");
        // One of the two documents holds a value, the other holds only nulls.
        for (String field : List.of("kwd", "lng", "ip", "flat")) {
            assertThat("documents with a value in [" + field + "] on the new index", existsCount(NEW_INDEX, field), equalTo(1));
        }
    }

    private static void createIndexWithNullElements(String index) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(SETTINGS_AND_MAPPINGS);
        assertOK(client().performRequest(request));
        indexDocs(index, "1", "2");
    }

    /** Indexes a document with a null between values in every field, and one with only nulls in every field. */
    private static void indexDocs(String index, String valuedId, String nullOnlyId) throws IOException {
        index(index, valuedId, """
            {
              "@timestamp": "2024-01-01T00:00:00Z",
              "kwd": [ "a", null, "b" ],
              "lng": [ 1, null, 2 ],
              "ip": [ "10.0.0.1", null ],
              "flat": { "k": [ "x", null, "y" ] }
            }""");
        index(index, nullOnlyId, """
            {
              "@timestamp": "2024-01-01T00:00:01Z",
              "kwd": [ null ],
              "lng": [ null ],
              "ip": [ null ],
              "flat": { "k": [ null ] }
            }""");
    }

    private static void index(String index, String id, String json) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.addParameter("refresh", "true");
        request.setJsonEntity(json);
        assertOK(client().performRequest(request));
    }

    private static void assertDocuments(String index, boolean dropsNulls, String valuedId, String nullOnlyId) throws IOException {
        assertValued(index + "/" + valuedId, dropsNulls, source(index, valuedId));
        assertNullOnly(index + "/" + nullOnlyId, dropsNulls, source(index, nullOnlyId));
    }

    private void assertOnEveryCopy(String index, boolean dropsNulls, String id, TriConsumer<String, Boolean, Map<String, Object>> assertion)
        throws Exception {
        readEveryCopy(index, id).forEach((node, source) -> assertion.apply(index + "/" + id + " on " + node, dropsNulls, source));
    }

    /**
     * Reads {@code id} from every copy of its shard. A shard can relocate at any time, so a copy listed by {@link #nodesWithCopy} may be
     * gone when it is read. The listing and the reads are retried together then.
     */
    private Map<String, Map<String, Object>> readEveryCopy(String index, String id) throws Exception {
        Map<String, Map<String, Object>> sources = new LinkedHashMap<>();
        assertBusy(() -> {
            sources.clear();
            for (String node : nodesWithCopy(index, id)) {
                Request request = new Request("GET", "/" + index + "/_doc/" + id);
                request.addParameter("preference", "_only_nodes:" + node);
                Response response = performRequestRaisingAssertionOnTransientStatus(request, RestStatus.BAD_REQUEST);
                sources.put(node, ObjectPath.evaluate(entityAsMap(response), "_source"));
            }
        });
        return sources;
    }

    private static void assertValued(String label, boolean dropsNulls, Map<String, Object> source) {
        if (dropsNulls) {
            assertThat(label, source.get("kwd"), equalTo(List.of("a", "b")));
            assertThat(label, source.get("lng"), equalTo(List.of(1, 2)));
            // The one value left is a scalar.
            assertThat(label, source.get("ip"), equalTo("10.0.0.1"));
            assertThat(label, source.get("flat"), equalTo(Map.of("k", List.of("x", "y"))));
        } else {
            assertThat(label, source.get("kwd"), equalTo(Arrays.asList("a", null, "b")));
            assertThat(label, source.get("lng"), equalTo(Arrays.asList(1, null, 2)));
            assertThat(label, source.get("ip"), equalTo(Arrays.asList("10.0.0.1", null)));
            assertThat(label, source.get("flat"), equalTo(Map.of("k", Arrays.asList("x", null, "y"))));
        }
    }

    private static void assertNullOnly(String label, boolean dropsNulls, Map<String, Object> source) {
        if (dropsNulls) {
            for (String field : List.of("kwd", "lng", "ip", "flat")) {
                assertThat(label, source, not(hasKey(field)));
            }
        } else {
            for (String field : List.of("kwd", "lng", "ip")) {
                assertThat(label, source.get(field), equalTo(Collections.singletonList(null)));
            }
            // A single null in an array of a flattened key reads back as a null, there being no mapping to tell the two apart.
            assertThat(label, source.get("flat"), instanceOf(Map.class));
            Map<?, ?> flat = (Map<?, ?>) source.get("flat");
            assertThat(label, flat, hasKey("k"));
            assertThat(label, flat.get("k"), anyOf(nullValue(), equalTo(Collections.singletonList(null))));
        }
    }

    /** The ids of the nodes that hold an active copy of the shard the document {@code id} is routed to. */
    private static List<String> nodesWithCopy(String index, String id) throws IOException {
        Request request = new Request("GET", "/" + index + "/_search_shards");
        request.addParameter("routing", id);
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        List<Map<String, Object>> copies = ObjectPath.evaluate(response, "shards.0");
        List<String> nodes = new ArrayList<>();
        for (Map<String, Object> copy : copies) {
            // Skip the target of a relocation, which may not have received the document yet.
            if ("INITIALIZING".equals(copy.get("state")) == false) {
                nodes.add((String) copy.get("node"));
            }
        }
        assertThat("copies of the shard of " + index + "/" + id, nodes.size(), equalTo(2));
        return nodes;
    }

    /** The source of {@code id}, read from any copy. */
    private static Map<String, Object> source(String index, String id) throws IOException {
        Request request = new Request("GET", "/" + index + "/_doc/" + id);
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        return ObjectPath.evaluate(response, "_source");
    }

    private static int existsCount(String index, String field) throws IOException {
        Request request = new Request("GET", "/" + index + "/_count");
        request.setJsonEntity(Strings.format("""
            { "query": { "exists": { "field": "%s" } } }""", field));
        return ObjectPath.evaluate(entityAsMap(client().performRequest(request)), "count");
    }

    private static void forceMerge(String index) throws IOException {
        Request request = new Request("POST", "/" + index + "/_forcemerge");
        request.addParameter("max_num_segments", "1");
        assertOK(client().performRequest(request));
    }
}
