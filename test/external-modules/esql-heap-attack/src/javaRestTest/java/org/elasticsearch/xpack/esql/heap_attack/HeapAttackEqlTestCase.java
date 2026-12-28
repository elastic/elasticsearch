/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.heap_attack;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Fixtures for heap-attack tests of the {@code EQL} source command, which holds the EQL response and its rows on the coordinating node.
 */
public abstract class HeapAttackEqlTestCase extends HeapAttackTestCase {
    protected static final String EVENTS_INDEX = "eql_events";
    protected static final String WIDE_PREFIX = "eql_wide";
    protected static final String LOWERED_REQUEST_BREAKER = "40mb";
    protected static final String TEN_STAGES = "sequence by key" + " [any where true]".repeat(10);
    protected static final String STATS_MAX_PAYLOAD_LENGTH = " | STATS m = MAX(LENGTH(payload))";
    protected static final int VALUES_PER_WIDE_DOC = 10;
    private static final long FIRST_TIMESTAMP = 1_700_000_000_000L;

    @Before
    public void checkCapability() {
        assumeTrue("the EQL command is snapshot-only", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
    }

    @After
    public void assertEqlSequenceBreakerEmpty() throws Exception {
        if (previousFailureSkipsRemaining() || EsqlCapabilities.Cap.EQL_COMMAND.isEnabled() == false) {
            return;
        }
        assertBusy(() -> {
            Map<?, ?> stats = responseAsMap(adminClient().performRequest(new Request("GET", "/_nodes/stats/breaker")));
            for (Object node : ((Map<?, ?>) stats.get("nodes")).values()) {
                Map<?, ?> eqlSequence = (Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) node).get("breakers")).get("eql_sequence");
                assertNotNull("no eql_sequence breaker in " + node, eqlSequence);
                assertMap(eqlSequence, matchesMap().extraOk().entry("estimated_size_in_bytes", 0));
            }
        });
    }

    protected void initEvents(int docs, int payloadBytes, int keys) throws IOException {
        logger.info("loading {} events with a {} byte payload over {} keys", docs, payloadBytes, keys);
        assertTrue(createIndex(EVENTS_INDEX, Settings.builder().put("index.number_of_shards", 1).build(), """
            {
                "properties": {
                    "@timestamp": { "type": "date" },
                    "key": { "type": "keyword" },
                    "payload": { "type": "keyword", "index": false, "doc_values": false }
                }
            }""").isAcknowledged());
        String payload = "x".repeat(payloadBytes);
        int docsPerBulk = Math.max(1, Math.min(1000, 4_000_000 / (payloadBytes + 100)));
        StringBuilder bulk = new StringBuilder();
        for (int d = 0; d < docs; d++) {
            bulk.append("{\"create\":{}}\n{\"@timestamp\":")
                .append(FIRST_TIMESTAMP + d * 1000L)
                .append(",\"key\":\"k-")
                .append(d % keys)
                .append("\",\"payload\":\"")
                .append(payload)
                .append("\"}\n");
            if (d % docsPerBulk == docsPerBulk - 1 && d != docs - 1) {
                bulk(EVENTS_INDEX, bulk.toString());
                bulk.setLength(0);
            }
        }
        initIndex(EVENTS_INDEX, bulk.toString());
    }

    protected void initWide(int indices, int fieldsPerIndex, int docsPerIndex) throws IOException {
        for (int i = 0; i < indices; i++) {
            String index = WIDE_PREFIX + "-" + i;
            int firstField = i * fieldsPerIndex;
            StringBuilder mapping = new StringBuilder("{\"properties\":{\"@timestamp\":{\"type\":\"date\"}");
            for (int f = 0; f < fieldsPerIndex; f++) {
                mapping.append(",\"").append(fieldName(firstField + f)).append("\":{\"type\":\"long\"}");
            }
            mapping.append("}}");
            Settings settings = Settings.builder()
                .put("index.number_of_shards", 1)
                .put("index.mapping.total_fields.limit", fieldsPerIndex + 10)
                .build();
            assertTrue(createIndex(index, settings, mapping.toString()).isAcknowledged());
            StringBuilder bulk = new StringBuilder();
            for (int d = 0; d < docsPerIndex; d++) {
                long event = (long) i * docsPerIndex + d;
                bulk.append("{\"create\":{}}\n{\"@timestamp\":").append(FIRST_TIMESTAMP + event * 1000);
                for (int v = 0; v < VALUES_PER_WIDE_DOC; v++) {
                    int field = firstField + (d * VALUES_PER_WIDE_DOC + v) % fieldsPerIndex;
                    bulk.append(",\"").append(fieldName(field)).append("\":").append(event);
                }
                bulk.append("}\n");
            }
            initIndex(index, bulk.toString());
        }
    }

    protected Map<String, Object> esql(String esql, String filterPath) throws IOException {
        return responseAsMap(query(body(esql), filterPath));
    }

    protected Map<String, Object> esql(RestClient restClient, String esql, String filterPath) throws IOException {
        return responseAsMap(query(restClient, body(esql), filterPath));
    }

    protected static void assertCircuitBroke(ResponseException e, String reason) throws IOException {
        Map<String, Object> response = responseAsMap(e.getResponse());
        assertThat(response.get("status"), equalTo(429));
        assertTrue("no circuit_breaking_exception for [" + reason + "] in " + response, circuitBroke(response.get("error"), reason));
    }

    protected static void assertCircuitBrokeVia(ResponseException e, String className) throws IOException {
        assertMap(
            responseAsMap(e.getResponse()),
            matchesMap().entry("status", 429)
                .entry(
                    "error",
                    matchesMap().extraOk().entry("type", "circuit_breaking_exception").entry("stack_trace", containsString(className))
                )
        );
    }

    // A breaker that trips while EQL searches lands in root_cause or caused_by of a search_phase_execution_exception.
    private static boolean circuitBroke(Object error, String reason) {
        if (!(error instanceof Map<?, ?> map)) {
            return false;
        }
        if ("circuit_breaking_exception".equals(map.get("type")) && map.get("reason") instanceof String r && r.contains(reason)) {
            return true;
        }
        if (map.get("root_cause") instanceof List<?> rootCauses && rootCauses.stream().anyMatch(cause -> circuitBroke(cause, reason))) {
            return true;
        }
        return circuitBroke(map.get("caused_by"), reason);
    }

    private static String body(String esql) {
        return startQuery().append(esql.replace("\\", "\\\\").replace("\"", "\\\"")).append("\"}").toString();
    }

    private static String fieldName(int field) {
        return "f" + String.format(Locale.ROOT, "%05d", field);
    }
}
