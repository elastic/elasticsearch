/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class TransportReadRevisedMemoriesActionTests extends ESTestCase {

    private static final String T1 = "2026-11-16T10:00:00.000Z";
    private static final String T2 = "2026-11-16T11:00:00.000Z";
    private static final String T3 = "2026-11-16T12:00:00.000Z";

    public void testMapsTheLatestRevisionOfEachCandidateInOrder() {
        Map<String, Object> latestA = revision("a", T3, List.of("ops-memory"));
        latestA.put("attributes", Map.of("incident", "INC-4211"));
        MemoryListResponse response = TransportReadRevisedMemoriesAction.toResponse(
            "ops-memory",
            10,
            List.of(candidate("a", T1), candidate("b", T2)),
            Map.of("a", latestA, "b", revision("b", T2, List.of("ops-memory", "docs-memory")))
        );
        assertThat(response.next(), nullValue());
        assertThat(response.results().stream().map(memory -> memory.get("id")).toList(), contains("a", "b"));
        Map<String, Object> first = response.results().get(0);
        assertThat(first.get("session_id"), equalTo("s-1"));
        assertThat(first.get("user_id"), equalTo("u_1"));
        assertThat(first.get("ai_index_ids"), equalTo(List.of("ops-memory")));
        assertThat(first.get("content"), equalTo("content of a"));
        assertThat(first.get("attributes"), equalTo(Map.of("incident", "INC-4211")));
        assertThat(first.get("revised_at"), equalTo(T3));
        assertThat(response.results().get(1).get("attributes"), equalTo(Map.of()));
    }

    public void testLeavesOutForgottenAndMovedMemories() {
        Map<String, Object> tombstone = revision("forgotten", T2, List.of("ops-memory"));
        tombstone.put("deleted_at", T2);
        MemoryListResponse response = TransportReadRevisedMemoriesAction.toResponse(
            "ops-memory",
            10,
            List.of(candidate("forgotten", T1), candidate("moved", T1), candidate("missing", T1)),
            Map.of("forgotten", tombstone, "moved", revision("moved", T2, List.of("docs-memory")))
        );
        assertThat(response.results(), empty());
        assertThat(response.next(), nullValue());
    }

    public void testSaysWhereItStoppedAndLeavesLaterRevisionsForTheNextRead() {
        MemoryListResponse response = TransportReadRevisedMemoriesAction.toResponse(
            "ops-memory",
            2,
            List.of(candidate("a", T1), candidate("b", T2)),
            Map.of("a", revision("a", T3, List.of("ops-memory")), "b", revision("b", T2, List.of("ops-memory")))
        );
        assertThat(response.next(), equalTo(Map.of("revised_at", T2, "id", "b")));
        assertThat(response.results().stream().map(memory -> memory.get("id")).toList(), contains("b"));
    }

    public void testMgetReturnsMemoriesInTheOrderGiven() {
        Map<String, Object> tombstone = revision("forgotten", T2, List.of("ops-memory"));
        tombstone.put("deleted_at", T2);
        MemoryListResponse response = TransportGetMemoriesAction.toResponse(
            "ops-memory",
            List.of("b", "forgotten", "moved", "missing", "a"),
            Map.of(
                "a",
                revision("a", T1, List.of("ops-memory")),
                "b",
                revision("b", T2, List.of("ops-memory")),
                "forgotten",
                tombstone,
                "moved",
                revision("moved", T2, List.of("docs-memory"))
            )
        );
        assertThat(response.results().stream().map(memory -> memory.get("id")).toList(), contains("b", "a"));
        assertThat(response.results().get(0).get("revised_at"), equalTo(T2));
        assertThat(response.next(), nullValue());
    }

    private static Map<String, Object> candidate(String id, String timestamp) {
        return Map.of("id", id, "@timestamp", timestamp);
    }

    private static Map<String, Object> revision(String id, String timestamp, List<String> aiIndexIds) {
        Map<String, Object> revision = new HashMap<>();
        revision.put("@timestamp", timestamp);
        revision.put("id", id);
        revision.put("session_id", "s-1");
        revision.put("user_id", "u_1");
        revision.put("ai_index_id", aiIndexIds);
        revision.put("content", "content of " + id);
        return revision;
    }
}
