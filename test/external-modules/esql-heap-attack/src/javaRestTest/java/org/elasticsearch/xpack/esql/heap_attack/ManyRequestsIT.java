/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xpack.esql.heap_attack;

import org.apache.http.HttpStatus;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.equalTo;

public class ManyRequestsIT extends ESRestTestCase {
    // A paused field stops its node after 5 minutes. Failing the request first keeps the nodes up and names the request that waited.
    private static final RequestOptions FAIL_AFTER_ONE_MINUTE = RequestOptions.DEFAULT.toBuilder()
        .setRequestConfig(RequestConfig.custom().setSocketTimeout(Math.toIntExact(TimeValue.timeValueMinutes(1).millis())).build())
        .build();

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.buildCluster();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        return Settings.builder().put(ESRestTestCase.CLIENT_SOCKET_TIMEOUT, "6m").build();
    }

    @Before
    public void skipOnAborted() {
        assumeFalse("skip on aborted", HeapAttackIT.SUITE_ABORTED);
    }

    /**
     * Submit as many requests as possible, then the cluster should reject instead of OOM
     */
    public void testManyRequests() throws Exception {
        createPausableIndex();
        blockPauseField();
        int queueSize = getSearchQueueSize();
        long queryLength = ByteSizeValue.ofMb(Clusters.HEAP_SIZE_IN_MB).getBytes() / queueSize;
        List<String> asyncIds = new ArrayList<>();
        logger.info("queue size {}", queueSize);
        try {
            int totalRequests = queueSize * 5;
            for (int i = 0; i < totalRequests; i++) {
                String comment = "q" + i + " ";
                String pad = comment.repeat(Math.toIntExact(queryLength / comment.length()));
                String query = query(pad);
                try {
                    String id = submitAsyncQuery(query);
                    logger.info("--> submitted query={} length={} id={}", i, query.length(), id);
                    asyncIds.add(id);
                } catch (ResponseException ex) {
                    int statusCode = ex.getResponse().getStatusLine().getStatusCode();
                    String resp = EntityUtils.toString(ex.getResponse().getEntity());
                    logger.info("--> failed to submit query {} response {} status {}", i, resp, statusCode);
                    assertThat(resp, statusCode, equalTo(HttpStatus.SC_TOO_MANY_REQUESTS));
                    break;
                }
            }
        } finally {
            unblockPauseField();
            for (int i = 0; i < asyncIds.size(); i++) {
                String id = asyncIds.get(i);
                logger.info("--> stopping query={} id={}", i, id);
                deleteAsyncQuery(id);
            }
            for (String id : asyncIds) {
                ensureAsyncQueryCompleted(id);
            }
        }
    }

    /**
     * Cancelling tail requests should not have to wait for requests ahead in the queue.
     */
    public void testCancelTailRequest() throws Exception {
        createPausableIndex();
        blockPauseField();
        int batchSize = between(100, 200);
        List<String> asyncIds = new ArrayList<>();
        List<String> occupyingIds = new ArrayList<>();
        try {
            occupyAllWorkers(occupyingIds);
            for (int i = 0; i < batchSize; i++) {
                String query = query("q-" + i);
                String id = submitAsyncQuery(query);
                asyncIds.add(id);
            }
            // cancelling requests in the queue should not wait for the running requests or those ahead in the queue
            int tailRequests = between(10, 20);
            for (int i = batchSize - tailRequests; i < batchSize; i++) {
                String id = asyncIds.get(i);
                logger.info("--> cancelling query={} id={}", i, id);
                deleteAsyncQuery(id, FAIL_AFTER_ONE_MINUTE);
            }
            for (int i = batchSize - tailRequests; i < batchSize; i++) {
                String id = asyncIds.get(i);
                ensureAsyncQueryCompleted(id);
            }
        } finally {
            unblockPauseField();
            asyncIds.addAll(occupyingIds);
            for (int i = 0; i < asyncIds.size(); i++) {
                String id = asyncIds.get(i);
                logger.info("--> stopping query={} id={}", i, id);
                deleteAsyncQuery(id);
            }
            for (String id : asyncIds) {
                ensureAsyncQueryCompleted(id);
            }
        }
    }

    /**
     * Parks a query on every worker of every node. A request submitted afterwards waits in the queue of the node it is routed to,
     * whichever copy that is. One that found a free worker would run, and cancelling it would wait until the field is unblocked.
     */
    private void occupyAllWorkers(List<String> asyncIds) throws Exception {
        List<Integer> workersPerNode = workersPerNode();
        // A shard on every node and no other copy to pick: each query needs a worker on every node. Each shard needs a document to park on.
        createPausableIndex("pause_every_node", Strings.format("""
            "number_of_shards": %d,
            "number_of_replicas": 0,
            "index.routing.allocation.total_shards_per_node": 1""", workersPerNode.size()), 100);
        for (int i = 0; i < Collections.max(workersPerNode); i++) {
            asyncIds.add(submitAsyncQuery(queryOn("pause_every_node", "occupy-" + i)));
        }
        int workers = workersPerNode.stream().mapToInt(Integer::intValue).sum();
        assertBusy(() -> assertThat(parkedWorkers(), equalTo(workers)), 1, TimeUnit.MINUTES);
    }

    private void createPausableIndex() throws IOException {
        createPausableIndex("pause_test", "\"number_of_shards\": 1", 10);
    }

    private void createPausableIndex(String index, String settings, int docs) throws IOException {
        Request createIndex = new Request("PUT", "/" + index);
        createIndex.setJsonEntity(Strings.format("""
            {
                "settings": {
                    %s
                },
                "mappings": {
                    "runtime": {
                        "pause_long_field": {
                            "type": "long",
                            "script": {
                                "source": "",
                                "lang": "pause"
                            }
                        }
                    },
                    "properties": {
                        "tag": {
                            "type": "keyword"
                        }
                    }
                }
            }""", settings));
        client().performRequest(createIndex);
        Request bulk = new Request("POST", "/" + index + "/_bulk?refresh=true");
        StringBuilder body = new StringBuilder();
        for (int i = 0; i < docs; i++) {
            body.append("{\"index\":{}}\n").append("{\"tag\":\"tag-").append(i).append("\"}\n");
        }
        bulk.setJsonEntity(body.toString());
        client().performRequest(bulk);
    }

    private String query(String comment) {
        return queryOn("pause_test", comment);
    }

    private String queryOn(String index, String comment) {
        return "FROM " + index + " | STATS SUM(pause_long_field) | LIMIT 1 /* " + comment + " */";
    }

    private String submitAsyncQuery(String query) throws IOException {
        Request request = new Request("POST", "/_query/async");
        request.setJsonEntity("{\"query\": \"" + query + "\", \"wait_for_completion_timeout\": \"10ms\", \"keep_on_completion\": false}");
        Response response = client().performRequest(request);
        Map<String, Object> responseMap = entityAsMap(response);
        return (String) responseMap.get("id");
    }

    private void deleteAsyncQuery(String id) throws Exception {
        deleteAsyncQuery(id, RequestOptions.DEFAULT);
    }

    private void deleteAsyncQuery(String id, RequestOptions options) throws Exception {
        assertBusy(() -> {
            try {
                Request request = new Request("DELETE", "/_query/async/" + id);
                request.setOptions(options);
                client().performRequest(request);
            } catch (ResponseException ex) {
                int statusCode = ex.getResponse().getStatusLine().getStatusCode();
                if (statusCode != HttpStatus.SC_NOT_FOUND) {
                    throw ex;
                }
            }
        });
    }

    private void ensureAsyncQueryCompleted(String id) throws Exception {
        assertBusy(() -> {
            try {
                client().performRequest(new Request("GET", "/_query/async/" + id));
                fail("expected async query [" + id + "] to be gone");
            } catch (ResponseException ex) {
                int statusCode = ex.getResponse().getStatusLine().getStatusCode();
                // the request might have been rejected (429) or already deleted
                if (statusCode != HttpStatus.SC_TOO_MANY_REQUESTS && statusCode != HttpStatus.SC_NOT_FOUND) {
                    throw ex;
                }
            }
        });
    }

    private void blockPauseField() throws IOException {
        client().performRequest(new Request("POST", "/_pause_field/block"));
    }

    private void unblockPauseField() throws IOException {
        client().performRequest(new Request("POST", "/_pause_field/unblock"));
    }

    private List<Integer> workersPerNode() throws IOException {
        return dataNodeThreadPoolValues("esql_worker.size");
    }

    /** One value per data node: only those hold the shards the tests park queries on. */
    @SuppressWarnings("unchecked")
    private List<Integer> dataNodeThreadPoolValues(String path) throws IOException {
        Response response = client().performRequest(new Request("GET", "/_nodes/data:true/thread_pool"));
        Map<String, Object> nodes = (Map<String, Object>) entityAsMap(response).get("nodes");
        List<Integer> values = new ArrayList<>();
        for (Object node : nodes.values()) {
            values.add((int) XContentMapValues.extractValue("thread_pool." + path, (Map<String, Object>) node));
        }
        return values;
    }

    private int parkedWorkers() throws IOException {
        return (int) entityAsMap(client().performRequest(new Request("GET", "/_pause_field/status"))).get("parked");
    }

    private int getSearchQueueSize() throws IOException {
        return dataNodeThreadPoolValues("search.queue_size").get(0);
    }

    @Before
    @After
    public void assertRequestBreakerEmpty() throws Exception {
        if (HeapAttackIT.SUITE_ABORTED) {
            return;
        }
        assertBusy(() -> {
            Response response = adminClient().performRequest(new Request("GET", "/_nodes/stats"));
            Map<?, ?> stats = responseAsMap(response);
            Map<?, ?> nodes = (Map<?, ?>) stats.get("nodes");
            for (Object n : nodes.values()) {
                Map<?, ?> node = (Map<?, ?>) n;
                Map<?, ?> breakers = (Map<?, ?>) node.get("breakers");
                Map<?, ?> request = (Map<?, ?>) breakers.get("request");
                assertMap(request, matchesMap().extraOk().entry("estimated_size_in_bytes", 0).entry("estimated_size", "0b"));
            }
        });
    }
}
