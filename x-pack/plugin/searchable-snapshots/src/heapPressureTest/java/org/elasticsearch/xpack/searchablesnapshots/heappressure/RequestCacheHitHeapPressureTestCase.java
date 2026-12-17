/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.searchablesnapshots.heappressure;

import org.elasticsearch.client.Request;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.LocalClusterSpecBuilder;
import org.elasticsearch.test.rest.SearchHeapPressureTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * The batched query phase keeps the result of every shard of a node-level request on the data node until the last shard of the request
 * is done. A result that the shard request cache served must not keep the search context of its shard alive until then, and with it the
 * reader that the shard opened for the search.
 *
 * <p>Searches go through a coordinating-only node, because a node only batches the shards that other nodes hold. Each search targets
 * {@link #INDICES} indices of {@link #SHARDS} shards that the request cache serves, and the single shard of {@link #HOLD_INDEX}, whose
 * query on the blocked pause field keeps the node-level request open. The searches start one at a time, each once the previous one has
 * been served by every cached shard, so that no two of them share the reader of a shard.
 */
public abstract class RequestCacheHitHeapPressureTestCase extends SearchHeapPressureTestCase {

    protected static final String SOURCE_INDEX = "source";
    protected static final int SHARDS = 20;
    protected static final int INDICES = 5;
    /** Every document has all of them, so that the reader of each shard holds about 1.6 MB of metadata for them. */
    private static final int FIELDS = 3000;
    private static final int DOCS = 200;
    /**
     * A search that keeps a reader alive for each of its cached shards keeps about 160 MB alive, so all of them together are about twice
     * the heap of the data node, while the readers that regular indices keep open take less than half of it.
     */
    private static final int HELD_SEARCHES = 8;
    private static final String HOLD_INDEX = "hold";
    /**
     * {@code pause} is only mapped in {@link #HOLD_INDEX}, as a runtime field, which keeps the request cache from serving that shard and
     * parks it until the field is unblocked. The other shards rewrite the clause to match no documents and are served from the cache.
     */
    private static final String SEARCH = """
        {
          "size": 0,
          "aggs": {
            "matches": {
              "filters": {
                "filters": {
                  "some": {"term": {"f0": "v0"}},
                  "held": {"range": {"pause": {"gte": 0}}}
                }
              }
            }
          }
        }""";

    /**
     * A coordinating-only node in front of a data node that holds every shard. The data node has one more search thread than there are
     * held searches, so that their shards keep running while each of them parks a thread on the pause field.
     */
    protected static LocalClusterSpecBuilder<ElasticsearchCluster> requestCacheCluster() {
        return heapConstrainedCluster().nodes(2)
            .module("searchable-snapshots")
            .module("test-pausable-field")
            .setting("xpack.license.self_generated.type", "trial")
            .node(0, n -> n.setting("node.roles", "[]").jvmArg("-Xms512m").jvmArg("-Xmx512m"))
            .node(
                1,
                n -> n.setting("thread_pool.search.size", Integer.toString(HELD_SEARCHES + 1))
                    .setting("xpack.searchable.snapshot.shared_cache.size", "256mb")
                    .jvmArg("-Xms768m")
                    .jvmArg("-Xmx768m")
            );
    }

    /**
     * Turns {@link #SOURCE_INDEX}, of {@link #SHARDS} shards, into the {@link #INDICES} indices that the searches target, and returns an
     * index pattern that matches them.
     */
    protected abstract String copySourceIndex() throws IOException;

    @Override
    protected String getTestRestCluster() {
        return cluster().getHttpAddress(0);
    }

    /**
     * The class runs a single test on its own cluster, so there is nothing to wipe. Wiping would also wait for the master, which is the
     * data node, until the requests time out if the data node has run out of memory.
     */
    @Override
    protected boolean preserveClusterUponCompletion() {
        return true;
    }

    public void testHeldRequestCacheHitsDoNotKillTheDataNode() throws Exception {
        String properties = IntStream.range(0, FIELDS)
            .mapToObj(f -> Strings.format("\"f%d\": {\"type\": \"keyword\"}", f))
            .collect(Collectors.joining(",", "{", "}"));
        String totalFieldsLimit = Strings.format("\"index.mapping.total_fields.limit\": %d", FIELDS + 100);
        indexDocuments(SOURCE_INDEX, SHARDS, totalFieldsLimit, properties, DOCS, RequestCacheHitHeapPressureTestCase::document);
        String target = copySourceIndex() + "," + HOLD_INDEX;
        createHoldIndex();

        // The first search fills the request cache of every shard but the hold one, and the second one counts the shards it serves.
        assertSearchSucceeds(target);
        long hitsBefore = requestCacheHits();
        assertSearchSucceeds(target);
        long cacheHits = requestCacheHits() - hitsBefore;
        assertThat("the request cache serves the shards", cacheHits, greaterThan((long) INDICES * SHARDS / 2));

        List<Future<Map<String, Object>>> held = new ArrayList<>();
        blockPauseField();
        try {
            for (int i = 1; i <= HELD_SEARCHES; i++) {
                long searchHitsBefore = requestCacheHits();
                held.addAll(submit(1, () -> errorBodyOrNull(cachedSearch(target))));
                int parked = i;
                assertBusy(() -> {
                    if (nodesAreAlive() == false) {
                        // Not an AssertionError, which assertBusy would retry until it times out.
                        throw new IllegalStateException("a node exited, most likely on an OutOfMemoryError");
                    }
                    assertThat(parkedCount(), equalTo(parked));
                    assertThat(requestCacheHits() - searchHitsBefore, equalTo(cacheHits));
                }, 30, TimeUnit.SECONDS);
                logger.info(
                    "[{}] searches hold the results of [{}] cache hits each, data node heap used [{}]",
                    i,
                    cacheHits,
                    ByteSizeValue.ofBytes(dataNodeStat("jvm", "jvm.mem.heap_used_in_bytes"))
                );
            }
        } finally {
            if (nodesAreAlive()) {
                unblockPauseField();
            }
        }
        for (Future<Map<String, Object>> search : held) {
            assertNull(search.get(5, TimeUnit.MINUTES));
        }
        assertNodeAlive();
    }

    private static String document(int doc) {
        return IntStream.range(0, FIELDS)
            .mapToObj(f -> Strings.format("\"f%d\": \"v%d\"", f, (doc + f) % 10))
            .collect(Collectors.joining(",", "{", "}"));
    }

    private void createHoldIndex() throws IOException {
        Request create = new Request("PUT", "/" + HOLD_INDEX);
        create.setJsonEntity("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0},
              "mappings": {"runtime": {"pause": {"type": "long", "script": {"source": "", "lang": "pause"}}}}
            }""");
        client().performRequest(create);
        Request doc = new Request("POST", "/" + HOLD_INDEX + "/_doc");
        doc.addParameter("refresh", "true");
        doc.setJsonEntity("{\"n\": 1}");
        client().performRequest(doc);
        ensureGreen(HOLD_INDEX);
    }

    private static Request cachedSearch(String target) {
        Request search = new Request("POST", "/" + target + "/_search");
        search.addParameter("request_cache", "true");
        search.setJsonEntity(SEARCH);
        return search;
    }

    private void assertSearchSucceeds(String target) throws IOException {
        Map<String, Object> body = entityAsMap(client().performRequest(cachedSearch(target)));
        assertThat(body.toString(), XContentMapValues.extractValue("_shards.failed", body), equalTo(0));
        assertNodeAlive();
    }

    private static long requestCacheHits() throws IOException {
        return dataNodeStat("indices/request_cache", "indices.request_cache.hit_count");
    }

    /** The value at {@code path} of the {@code metric} stats of the data node, the only node with data roles. */
    private static long dataNodeStat(String metric, String path) throws IOException {
        Request request = new Request("GET", "/_nodes/data:true/stats/" + metric);
        Map<?, ?> nodes = (Map<?, ?>) entityAsMap(adminClient().performRequest(request)).get("nodes");
        assertThat(nodes.size(), equalTo(1));
        return ((Number) XContentMapValues.extractValue(path, (Map<?, ?>) nodes.values().iterator().next())).longValue();
    }
}
