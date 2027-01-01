/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;

public class EqlResponseChargeIT extends AbstractEqlIntegTestCase {

    private static final String EVENTS = "my_event where true";
    private static final String SEQUENCES = "sequence [my_event where true] [my_event where true]";
    private static final String SAMPLES = "sample by event_type [my_event where true] [my_event where true]";

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(), "memory")
            .build();
    }

    public void testEventsHoldTheChargeOfTheirHitsUntilTheResponseIsReleased() throws Exception {
        assertTheResponseHoldsTheChargeOfItsHits(EVENTS);
    }

    public void testSequencesHoldTheChargeOfTheirHitsUntilTheResponseIsReleased() throws Exception {
        assertTheResponseHoldsTheChargeOfItsHits(SEQUENCES);
    }

    public void testSamplesHoldTheChargeOfTheirHitsUntilTheResponseIsReleased() throws Exception {
        assertTheResponseHoldsTheChargeOfItsHits(SAMPLES);
    }

    public void testTheResponseDoesNotHoldTheChargeUnlessAskedToKeepIt() throws Exception {
        String node = indexEvents();
        CircuitBreaker breaker = requestBreaker(node);
        for (String query : List.of(EVENTS, SEQUENCES, SAMPLES)) {
            EqlSearchResponse response = search(node, query, false);
            try {
                List<?> rows = response.hits().events() != null ? response.hits().events() : response.hits().sequences();
                assertThat(rows, not(empty()));
                assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
            } finally {
                response.decRef();
            }
        }
    }

    private void assertTheResponseHoldsTheChargeOfItsHits(String query) throws Exception {
        String node = indexEvents();
        CircuitBreaker breaker = requestBreaker(node);
        EqlSearchResponse response = search(node, query, true);
        try {
            assertThat(breaker.getUsed(), greaterThan(0L));
            assertFalse(waitUntil(() -> breaker.getUsed() == 0, 1, TimeUnit.SECONDS));
        } finally {
            response.decRef();
        }
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
    }

    private String indexEvents() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("event_type", "type=keyword", "@timestamp", "type=date"));
        List<IndexRequestBuilder> docs = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            docs.add(prepareIndex("test").setSource("event_type", "my_event", "@timestamp", 1_700_000_000_000L + i * 1000L));
        }
        indexRandom(true, docs);
        String node = internalCluster().getRandomNodeName();
        CircuitBreaker breaker = requestBreaker(node);
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
        return node;
    }

    private static CircuitBreaker requestBreaker(String node) {
        return internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST);
    }

    private static EqlSearchResponse search(String node, String query, boolean keepFetchCharge) {
        EqlSearchRequest request = new EqlSearchRequest().indices("test")
            .query(query)
            .eventCategoryField("event_type")
            .size(10)
            .keepFetchCharge(keepFetchCharge);
        return internalCluster().client(node).execute(EqlSearchAction.INSTANCE, request).actionGet();
    }
}
