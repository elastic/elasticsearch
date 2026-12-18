/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.heap_attack;

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

@TimeoutSuite(millis = 40 * TimeUnits.MINUTE)
public class HeapAttackEqlIT extends HeapAttackEqlTestCase {
    private static final String FETCH_CHARGE = "data for [fetch[";
    private static final String CONVERTER = "EqlPageConverter";
    private static final String TWENTY_STAGES = "sequence by key" + " [any where true]".repeat(20);

    public void testEventFetchCircuitBreaks() throws IOException {
        initEvents(10_000, 8192, 10);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String esql = "EQL " + EVENTS_INDEX + " \"any where true\" WITH {\"size\": 10000}" + STATS_MAX_PAYLOAD_LENGTH;
        assertCircuitBroke(expectThrows(ResponseException.class, () -> esql(esql, null)), FETCH_CHARGE);
    }

    public void testSampleFetchCircuitBreaks() throws IOException {
        initEvents(4_000, 20_480, 2_000);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String sample = "sample by key [any where true] [any where true]";
        String esql = "EQL " + EVENTS_INDEX + " \"" + sample + "\" WITH {\"size\": 2000}" + STATS_MAX_PAYLOAD_LENGTH;
        assertCircuitBroke(expectThrows(ResponseException.class, () -> esql(esql, null)), FETCH_CHARGE);
    }

    public void testSequenceStateCircuitBreaks() throws IOException {
        initEvents(4_000, 1024, 10);
        updateClusterSettings(adminClient(), Settings.builder().put("breaker.eql_sequence.limit", "1kb").build());
        String esql = "EQL " + EVENTS_INDEX + " \"" + TEN_STAGES + "\" WITH {\"size\": 2000}" + STATS_MAX_PAYLOAD_LENGTH;
        assertCircuitBroke(expectThrows(ResponseException.class, () -> esql(esql, null)), "[eql_sequence] Data too large");
    }

    public void testSequenceRowsCircuitBreakWhileConverted() throws IOException {
        initEvents(4_000, 3072, 10);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String esql = "EQL " + EVENTS_INDEX + " \"" + TWENTY_STAGES + "\" WITH {\"size\": 2000} | KEEP payload | LIMIT 10000";
        assertCircuitBrokeVia(expectThrows(ResponseException.class, () -> esql(esql, "columns")), CONVERTER);
    }

    public void testSequenceSourceCircuitBreaksWhileConverted() throws IOException {
        assumeTrue("METADATA on the EQL command is snapshot-only", EsqlCapabilities.Cap.EQL_COMMAND_METADATA.isEnabled());
        initEvents(4_000, 4096, 10);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String esql = "EQL " + EVENTS_INDEX + " \"" + TEN_STAGES + "\" METADATA _source WITH {\"size\": 2000} | KEEP _source | LIMIT 10000";
        assertCircuitBrokeVia(expectThrows(ResponseException.class, () -> esql(esql, "columns")), CONVERTER);
    }

    public void testSequenceRowsAreConvertedInBoundedPages() throws IOException {
        initEvents(4_000, 2048, 10);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String esql = "EQL " + EVENTS_INDEX + " \"" + TWENTY_STAGES + "\" WITH {\"size\": 2000}" + STATS_MAX_PAYLOAD_LENGTH;
        assertThat(esql(esql, "values").get("values"), equalTo(List.of(List.of(2048))));
    }

    public void testLimitStopsTheConversionOfSequenceSource() throws IOException {
        assumeTrue("METADATA on the EQL command is snapshot-only", EsqlCapabilities.Cap.EQL_COMMAND_METADATA.isEnabled());
        initEvents(4_000, 2048, 10);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String esql = "EQL " + EVENTS_INDEX + " \"" + TEN_STAGES + "\" METADATA _source WITH {\"size\": 2000} | KEEP _source | LIMIT 1000";
        assertThat((List<?>) esql(esql, "values").get("values"), hasSize(1000));
    }

    public void testSparseWideIndexIsConvertedInBoundedPages() throws IOException {
        int docs = 6_000;
        initWide(1, 1_500, docs);
        setRequestBreakerLimit(LOWERED_REQUEST_BREAKER);
        String esql = "EQL " + WIDE_PREFIX + "-0 \"any where true\" WITH {\"size\": " + docs + "} | SORT @timestamp DESC | LIMIT 1";
        List<?> values = (List<?>) esql(esql, "values").get("values");
        assertThat(values, hasSize(1));
        long populated = ((List<?>) values.getFirst()).stream().filter(Objects::nonNull).count();
        assertThat(populated, equalTo((long) VALUES_PER_WIDE_DOC + 1));
    }

    public void testWideIndexReturnsEveryField() throws IOException {
        assertWideReturnsEveryField(1, 1_500, 500, LOWERED_REQUEST_BREAKER);
    }

    public void testWidePatternAboveTheDefaultFieldLimitReturnsEveryField() throws IOException {
        assertWideReturnsEveryField(4, 400, 100, null);
    }

    private void assertWideReturnsEveryField(int indices, int fieldsPerIndex, int docsPerIndex, String requestBreakerLimit)
        throws IOException {
        initWide(indices, fieldsPerIndex, docsPerIndex);
        if (requestBreakerLimit != null) {
            setRequestBreakerLimit(requestBreakerLimit);
        }
        int rows = indices * docsPerIndex;
        String target = indices == 1 ? WIDE_PREFIX + "-0" : WIDE_PREFIX + "-*";
        Map<String, Object> response = esql("EQL " + target + " \"any where true\" WITH {\"size\": " + rows + "}", "columns,values");
        assertThat((List<?>) response.get("columns"), hasSize(indices * fieldsPerIndex + 1));
        List<?> values = (List<?>) response.get("values");
        assertThat(values, hasSize(rows));
        long populated = values.stream().flatMap(row -> ((List<?>) row).stream()).filter(Objects::nonNull).count();
        assertThat(populated, equalTo((long) rows * (VALUES_PER_WIDE_DOC + 1)));
    }
}
