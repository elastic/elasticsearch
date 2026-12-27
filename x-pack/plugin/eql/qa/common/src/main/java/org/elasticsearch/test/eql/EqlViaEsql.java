/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.test.eql;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Compares the ES|QL {@code EQL} command with {@code _eql/search} on the ordered event ids, sequence grouping and join keys (as strings).
 * Not compared: other {@code _source} fields, typed join key values, {@code took} and shard failure or partial result metadata.
 */
final class EqlViaEsql {

    static final List<String> CAPABILITIES = List.of("eql_command", "eql_command_metadata", "eql_command_underscore_join_keys");

    private static final int ROW_LIMIT = 10_000;

    private EqlViaEsql() {}

    static ObjectPath runAndCompare(
        RestClient client,
        String index,
        String eqlQuery,
        Map<String, Object> options,
        String idField,
        ObjectPath eql
    ) throws IOException {
        ObjectPath esql = run(client, index, eqlQuery, options, idField);
        assertEquals(
            "ES|QL EQL command diverges from _eql/search for query [" + eqlQuery + "]",
            summary(eql, idField),
            summary(esql, idField)
        );
        return esql;
    }

    private static ObjectPath run(RestClient client, String index, String eqlQuery, Map<String, Object> options, String idField)
        throws IOException {
        String esql = "EQL "
            + Arrays.stream(index.split(",")).map(i -> "\"" + i.trim() + "\"").collect(Collectors.joining(","))
            + " ?q METADATA _source WITH "
            + Strings.toString(JsonXContent.contentBuilder().map(options))
            + " | LIMIT "
            + ROW_LIMIT;
        XContentBuilder body = JsonXContent.contentBuilder()
            .startObject()
            .field("query", esql)
            .startArray("params")
            .startObject()
            .field("q", eqlQuery)
            .endObject()
            .endArray()
            .endObject();
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.toString(body));
        ObjectPath response = ObjectPath.createFromResponse(client.performRequest(request));
        List<List<Object>> rows = response.evaluate("values");
        assertTrue(
            "ES|QL result reached the LIMIT [" + ROW_LIMIT + "] and may be truncated for query [" + eqlQuery + "]",
            rows.size() < ROW_LIMIT
        );
        return toEqlResponse(response.evaluate("columns"), rows, idField);
    }

    private static ObjectPath toEqlResponse(List<Map<String, Object>> columns, List<List<Object>> rows, String idField) {
        List<String> names = columns.stream().map(c -> (String) c.get("name")).toList();
        int sourceColumn = names.indexOf("_source");
        int idColumn = names.indexOf(idField);
        int sequenceColumn = names.indexOf("_sequence");
        int stageColumn = names.indexOf("_sequence_stage");
        int joinKeysColumn = names.indexOf("_join_keys");

        Map<String, Object> hits = new LinkedHashMap<>();
        if (sequenceColumn < 0) {
            List<Map<String, Object>> events = new ArrayList<>(rows.size());
            for (List<Object> row : rows) {
                events.add(event(row, sourceColumn, idColumn, idField));
            }
            hits.put("events", events);
        } else {
            assertTrue("no [_sequence_stage] column", stageColumn >= 0);
            Map<Object, List<Map<String, Object>>> sequences = new LinkedHashMap<>();
            Map<Object, Object> joinKeys = new LinkedHashMap<>();
            Object previous = null;
            for (List<Object> row : rows) {
                Object sequence = row.get(sequenceColumn);
                if (sequence.equals(previous) == false) {
                    assertFalse("rows of sequence [" + sequence + "] are not contiguous", sequences.containsKey(sequence));
                    sequences.put(sequence, new ArrayList<>());
                    joinKeys.put(sequence, row.get(joinKeysColumn));
                    previous = sequence;
                }
                List<Map<String, Object>> sequenceEvents = sequences.get(sequence);
                assertEquals(
                    "stage of the event at position [" + sequenceEvents.size() + "] of sequence [" + sequence + "]",
                    sequenceEvents.size(),
                    ((Number) row.get(stageColumn)).intValue()
                );
                sequenceEvents.add(event(row, sourceColumn, idColumn, idField));
            }
            List<Map<String, Object>> rebuilt = new ArrayList<>(sequences.size());
            sequences.forEach((sequence, events) -> {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("join_keys", asList(joinKeys.get(sequence)));
                entry.put("events", events);
                rebuilt.add(entry);
            });
            hits.put("sequences", rebuilt);
        }
        return new ObjectPath(Map.of("hits", hits));
    }

    private static List<?> asList(Object joinKeys) {
        if (joinKeys == null) {
            return List.of();
        }
        return joinKeys instanceof List<?> list ? list : List.of(joinKeys);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> event(List<Object> row, int sourceColumn, int idColumn, String idField) {
        Object source = row.get(sourceColumn);
        if (source == null) {
            return Map.of("missing", true);
        }
        assertTrue("no typed column [" + idField + "]", idColumn >= 0);
        assertEquals(
            "typed column [" + idField + "] differs from _source",
            idValue(((Map<String, Object>) source).get(idField)),
            idValue(row.get(idColumn))
        );
        return Map.of("_source", source);
    }

    private static List<String> summary(ObjectPath response, String idField) throws IOException {
        List<Map<String, Object>> events = response.evaluate("hits.events");
        if (events != null) {
            return events.stream().map(e -> eventId(e, idField)).toList();
        }
        List<Map<String, Object>> sequences = response.evaluate("hits.sequences");
        List<String> summary = new ArrayList<>(sequences.size());
        for (Map<String, Object> sequence : sequences) {
            List<?> keys = (List<?>) sequence.getOrDefault("join_keys", List.of());
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> sequenceEvents = (List<Map<String, Object>>) sequence.getOrDefault("events", List.of());
            // TODO compare typed join key values instead of String.valueOf, https://github.com/elastic/elasticsearch/issues/165568
            summary.add(keys.stream().map(String::valueOf).toList() + " " + sequenceEvents.stream().map(e -> eventId(e, idField)).toList());
        }
        return summary;
    }

    @SuppressWarnings("unchecked")
    private static String eventId(Map<String, Object> event, String idField) {
        if (Boolean.TRUE.equals(event.get("missing"))) {
            return "missing";
        }
        return idValue(((Map<String, Object>) event.get("_source")).get(idField));
    }

    private static String idValue(Object id) {
        return id instanceof Number n ? Long.toString(n.longValue()) : String.valueOf(id);
    }
}
