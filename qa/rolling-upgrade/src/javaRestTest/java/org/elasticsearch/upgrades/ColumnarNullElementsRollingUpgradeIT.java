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
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.rest.ObjectPath;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

/**
 * An index created before the version that made strictly columnar indices drop null array elements keeps recording them after the
 * upgrade, and an index created by the upgraded cluster drops them.
 *
 * <p>The new behaviour is only asserted on a fully upgraded cluster: an index created while an older node is still in the cluster gets
 * the older index version, and with it the older semantics. An old cluster that already drops nulls creates its index with the new
 * behaviour, which the upgrade does not change either.
 */
public class ColumnarNullElementsRollingUpgradeIT extends AbstractRollingUpgradeTestCase {

    private static final String OLD_INDEX = "rolling-columnar-null-elements-old";
    private static final String NEW_INDEX = "rolling-columnar-null-elements-new";
    private static final String SETTINGS_AND_MAPPINGS = """
        {
          "settings": {
            "index.mode": "columnar",
            "index.number_of_shards": 1,
            "index.number_of_replicas": 0
          },
          "mappings": {
            "properties": {
              "@timestamp": { "type": "date" },
              "kwd": { "type": "keyword", "index": true },
              "lng": { "type": "long" }
            }
          }
        }""";

    /**
     * Whether the old cluster already dropped nulls when it created {@link #OLD_INDEX}. It does when it is a build with this change and
     * the feature flag on, such as an upgrade from the current version or from a snapshot of a branch the change was backported to.
     */
    private static boolean oldClusterDropsNulls;

    public ColumnarNullElementsRollingUpgradeIT(@Name("upgradedNodes") int upgradedNodes) {
        super(upgradedNodes);
    }

    public void testNullElements() throws Exception {
        if (isOldCluster()) {
            assumeTrue(
                "the old cluster does not support columnar index modes",
                clusterHasCapability("PUT", "/{index}", List.of(), List.of("columnar_index_modes")).orElse(false)
            );
            oldClusterDropsNulls = clusterDropsNulls();
            createIndexWithNullElements(OLD_INDEX);
            return;
        }
        assumeTrue("the old cluster did not support columnar index modes", indexExists(OLD_INDEX));

        ensureGreen(OLD_INDEX);
        assertOldIndex("1", "2");
        if (isUpgradedCluster() == false) {
            return;
        }

        // The index was created by the old cluster, so the upgrade does not change what it does with a null, for the documents
        // written after it as much as for the ones before, and a merge does not either.
        indexDocs(OLD_INDEX, "3", "4");
        assertOldIndex("1", "2", "3", "4");
        forceMerge(OLD_INDEX);
        assertOldIndex("1", "2", "3", "4");

        // Dropping nulls is behind a feature flag, which a release build leaves off.
        if (clusterDropsNulls() == false) {
            return;
        }
        createIndexWithNullElements(NEW_INDEX);
        ensureGreen(NEW_INDEX);
        assertDropsNullElements(NEW_INDEX, "1", "2");
        forceMerge(NEW_INDEX);
        assertDropsNullElements(NEW_INDEX, "1", "2");
        // One of the two documents holds a value, the other holds only nulls.
        assertThat("documents with a value on the new index", existsCount(NEW_INDEX, "kwd"), equalTo(1));
        assertThat("documents with a value on the new index", existsCount(NEW_INDEX, "lng"), equalTo(1));
    }

    private static boolean clusterDropsNulls() throws IOException {
        return clusterHasCapability("PUT", "/{index}", List.of(), List.of("columnar_drops_null_elements")).orElse(false);
    }

    /** Asserts the documents of {@link #OLD_INDEX} with whichever behaviour the cluster that created it had. */
    private static void assertOldIndex(String... ids) throws IOException {
        if (oldClusterDropsNulls) {
            for (int i = 0; i < ids.length; i += 2) {
                assertDropsNullElements(OLD_INDEX, ids[i], ids[i + 1]);
            }
        } else {
            assertKeepsNullElements(OLD_INDEX, ids);
        }
    }

    private static void createIndexWithNullElements(String index) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(SETTINGS_AND_MAPPINGS);
        assertOK(client().performRequest(request));
        indexDocs(index, "1", "2");
    }

    /**
     * Indexes, under each of the ids, the same two shapes alternately: an array with a null between two values, and an array of only
     * nulls.
     */
    private static void indexDocs(String index, String valuedId, String nullOnlyId) throws IOException {
        index(index, valuedId, """
            { "@timestamp": "2024-01-01T00:00:00Z", "kwd": [ "a", null, "b" ], "lng": [ 1, null, 2 ] }""");
        index(index, nullOnlyId, """
            { "@timestamp": "2024-01-01T00:00:01Z", "kwd": [ null ], "lng": [ null ] }""");
    }

    private static void index(String index, String id, String json) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.addParameter("refresh", "true");
        request.setJsonEntity(json);
        assertOK(client().performRequest(request));
    }

    /** The documents written by {@link #indexDocs}, as pairs of an id holding the valued shape and an id holding the null-only one. */
    private static void assertKeepsNullElements(String index, String... ids) throws IOException {
        for (int i = 0; i < ids.length; i += 2) {
            Map<String, Object> valued = source(index, ids[i]);
            assertThat(index + "/" + ids[i], valued.get("kwd"), equalTo(Arrays.asList("a", null, "b")));
            assertThat(index + "/" + ids[i], valued.get("lng"), equalTo(Arrays.asList(1, null, 2)));
            Map<String, Object> nullOnly = source(index, ids[i + 1]);
            assertThat(index + "/" + ids[i + 1], nullOnly.get("kwd"), equalTo(Collections.singletonList(null)));
            assertThat(index + "/" + ids[i + 1], nullOnly.get("lng"), equalTo(Collections.singletonList(null)));
        }
    }

    private static void assertDropsNullElements(String index, String valuedId, String nullOnlyId) throws IOException {
        Map<String, Object> valued = source(index, valuedId);
        assertThat(index + "/" + valuedId, valued.get("kwd"), equalTo(Arrays.asList("a", "b")));
        assertThat(index + "/" + valuedId, valued.get("lng"), equalTo(Arrays.asList(1, 2)));
        Map<String, Object> nullOnly = source(index, nullOnlyId);
        assertThat(index + "/" + nullOnlyId, nullOnly, not(hasKey("kwd")));
        assertThat(index + "/" + nullOnlyId, nullOnly, not(hasKey("lng")));
    }

    private static Map<String, Object> source(String index, String id) throws IOException {
        Map<String, Object> response = entityAsMap(client().performRequest(new Request("GET", "/" + index + "/_doc/" + id)));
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
