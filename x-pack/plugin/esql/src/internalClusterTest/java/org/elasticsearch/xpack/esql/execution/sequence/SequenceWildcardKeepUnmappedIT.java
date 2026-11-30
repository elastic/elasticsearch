/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution.sequence;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.AbstractSequenceIntegTestCase;
import org.elasticsearch.xpack.esql.action.SequenceProvenance;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.jsonEntityToMap;

/** Exercises unresolved stage projections with both nullified inputs and deferred member conditions. */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, supportsDedicatedMasters = false, numClientNodes = 0)
public class SequenceWildcardKeepUnmappedIT extends AbstractSequenceIntegTestCase {
    private static final String NULLIFY = "SET unmapped_fields=\"nullify\"; ";
    private static final String FIRST_ID = "0pUrLKIBbDRasuQc45q3";
    private static final String SECOND_ID = "05UrLKIBbDRasuQc45q3";
    private static final List<Map<String, String>> EVENT_COLUMNS = List.of(
        Map.of("name", "host", "type", "keyword"),
        Map.of("name", "ev", "type", "keyword")
    );
    private static final List<Map<String, String>> SEQUENCE_COLUMNS = List.of(
        EVENT_COLUMNS.get(0),
        EVENT_COLUMNS.get(1),
        Map.of("name", "sequence_provenance", "type", "keyword")
    );
    private static final List<String> WARNINGS = List.of("No limit defined, adding default limit of [1000]");

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Before
    public void createEvents() {
        assertAcked(
            indicesAdmin().prepareCreate("seq-n")
                .setSettings(indexSettings(1, 0))
                .setMapping("@timestamp", "type=date", "host", "type=keyword", "ev", "type=keyword")
        );
        prepareIndex("seq-n").setId(FIRST_ID).setSource("@timestamp", "2026-01-01T00:00:00Z", "host", "h1", "ev", "a").get();
        prepareIndex("seq-n").setId(SECOND_ID).setSource("@timestamp", "2026-01-01T00:00:05Z", "host", "h1", "ev", "b").get();
        refresh("seq-n");
    }

    public void testUnmappedPredicateWithWildcardKeep() throws IOException {
        String query = NULLIFY + """
            SEQUENCE BY host WITHIN 30s PRIMARY 1
            (FROM seq-n | WHERE ev == "a" AND missing IS %sNULL | KEEP %s, ev),
            (FROM seq-n | WHERE ev == "b" | KEEP %s, ev)
            """;
        assertSequence(query.formatted("", "host", "host"));
        assertSequence(query.formatted("", "ho*", "ho*"));
        assertEquals(List.of(), query(query.formatted("NOT ", "ho*", "ho*"), SEQUENCE_COLUMNS).get("values"));
    }

    public void testMemberConditionWithWildcardKeep() throws IOException {
        String query = """
            SEQUENCE BY host WITHIN 30s PRIMARY 1
            (FROM seq-n | WHERE ev == "a" | KEEP host, ev),
            (FROM seq-n | WHERE ev == "b" AND ev %s MEMBER(1, ev) | KEEP %s, ev)
            """;
        assertSequence(NULLIFY + query.formatted("!=", "host"));
        assertSequence(query.formatted("!=", "ho*"));
        assertSequence(NULLIFY + query.formatted("!=", "ho*"));
        assertEquals(List.of(), query(NULLIFY + query.formatted("==", "ho*"), SEQUENCE_COLUMNS).get("values"));
    }

    public void testOrdinaryUnmappedPredicateWithWildcardKeep() throws IOException {
        assertEquals(List.of(List.of("h1", "a")), query(NULLIFY + """
            FROM seq-n | WHERE ev == "a" AND missing IS NULL | KEEP ho*, ev
            """, EVENT_COLUMNS).get("values"));
    }

    private void assertSequence(String query) throws IOException {
        Object values = query(query, SEQUENCE_COLUMNS).get("values");
        assertTrue(query + " values " + values, values instanceof List<?>);
        List<?> rows = (List<?>) values;
        assertEquals(query + " values " + values, 1, rows.size());
        assertTrue(rows.getFirst() instanceof List<?>);
        List<?> row = (List<?>) rows.getFirst();
        assertEquals(3, row.size());
        assertEquals(List.of("h1", "a"), row.subList(0, 2));
        assertEquals(
            List.of(new SequenceProvenance.Member(1, "seq-n", FIRST_ID), new SequenceProvenance.Member(2, "seq-n", SECOND_ID)),
            SequenceProvenance.decode(row.get(2))
        );
    }

    private Map<String, Object> query(String query, List<Map<String, String>> columns) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        try (var body = JsonXContent.contentBuilder().startObject().field("query", query).endObject()) {
            request.setJsonEntity(Strings.toString(body));
        }

        Response response;
        try {
            response = getRestClient().performRequest(request);
        } catch (ResponseException e) {
            logger.info("ES|QL [{}] returned {}", query.strip(), e.getMessage());
            throw e;
        }
        Map<String, Object> body = jsonEntityToMap(response.getEntity());
        logger.info(
            "ES|QL [{}] status={} columns={} values={} is_partial={} warnings={}",
            query.strip(),
            response.getStatusLine().getStatusCode(),
            body.get("columns"),
            body.get("values"),
            body.get("is_partial"),
            response.getWarnings()
        );
        assertEquals(200, response.getStatusLine().getStatusCode());
        assertEquals(columns, body.get("columns"));
        assertEquals(false, body.get("is_partial"));
        assertEquals(WARNINGS, response.getWarnings());
        return body;
    }
}
