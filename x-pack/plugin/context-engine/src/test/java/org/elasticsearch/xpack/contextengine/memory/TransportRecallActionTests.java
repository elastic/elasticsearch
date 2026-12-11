/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.contextengine.memory.TransportRecallAction.AiIndex;
import org.elasticsearch.xpack.contextengine.memory.TransportRecallAction.Hit;
import org.elasticsearch.xpack.contextengine.memory.TransportRecallAction.LatestRevision;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class TransportRecallActionTests extends ESTestCase {

    private static final String MEMORY_INDEX = ".ds-.context-engine-session-memory-2026.11.16-000001";
    private static final String EVENTS_INDEX = ".ds-.context-engine-session-events-2026.11.16-000001";
    private static final String MEMORY_STORE = ".context-engine-session-memory";
    private static final List<AiIndex> AI_INDICES = List.of(
        new AiIndex("ops", false, "ai-index-idx-ops"),
        new AiIndex("notes", true, "ai-index-ds-notes")
    );

    public void testKeepsTheRerankedOrderAcrossStores() {
        Map<String, Object> ki = new HashMap<>(Map.of("id", "ki-1", "content", "Runbook", "updated_at", "2026-11-15T00:00:00.000Z"));
        ki.put("attributes", Map.of("team", "ops"));
        List<Hit> hits = List.of(
            new Hit("ai-index-idx-ops", "doc-ki", 0f, ki),
            new Hit(EVENTS_INDEX, "doc-e", 0f, event("e1", "s-1", "user", "When does it run?")),
            new Hit(MEMORY_INDEX, "doc-m", 0f, memory("m1", "s-1", Map.of("incident", "INC-4211")))
        );
        List<RecallAction.Result> results = TransportRecallAction.toResults(
            hits,
            AI_INDICES,
            Map.of(MEMORY_STORE, Map.of("m1", new LatestRevision("doc-m", Map.of()))),
            Set.of()
        );
        assertThat(
            results,
            contains(
                new RecallAction.Result("ki-1", null, "ai_index:ops", "2026-11-15T00:00:00.000Z", null, "Runbook", Map.of("team", "ops")),
                new RecallAction.Result("e1", "s-1", "session_events", "2026-11-16T09:58:00.000Z", "user", "When does it run?", null),
                new RecallAction.Result(
                    "m1",
                    "s-1",
                    "session_memory",
                    "2026-11-16T10:00:00.000Z",
                    null,
                    "content of m1",
                    Map.of("incident", "INC-4211")
                )
            )
        );
    }

    public void testMergesTheTwoSearchesByScore() {
        Hit memory = new Hit(MEMORY_INDEX, "doc-m", 2f, memory("m1", "s-1", Map.of()));
        Hit event = new Hit(EVENTS_INDEX, "doc-e", 0.5f, event("e1", "s-1", "user", "When does it run?"));
        Hit ki = new Hit("ai-index-idx-ops", "doc-ki", 1f, Map.of("id", "ki-1", "content", "Runbook"));
        Hit tied = new Hit("ai-index-idx-ops", "doc-tied", 2f, Map.of("id", "ki-2", "content", "Runbook"));
        assertThat(TransportRecallAction.merge(List.of(memory, event), List.of(tied, ki)), contains(memory, tied, ki, event));
    }

    public void testDropsAMemoryWhenTheHitIsNotItsLatestRevision() {
        List<Hit> hits = List.of(new Hit(MEMORY_INDEX, "doc-old", 0f, memory("m1", "s-1", Map.of())));
        Map<String, Map<String, LatestRevision>> latest = Map.of(MEMORY_STORE, Map.of("m1", new LatestRevision("doc-new", Map.of())));
        assertThat(TransportRecallAction.toResults(hits, AI_INDICES, latest, Set.of()), empty());
        assertThat(TransportRecallAction.toResults(hits, AI_INDICES, Map.of(), Set.of()), empty());
    }

    public void testDropsAMemoryThatMovedOutOfTheRequestedSessions() {
        List<Hit> hits = List.of(
            new Hit(MEMORY_INDEX, "doc-a", 0f, memory("a", "s-2", Map.of())),
            new Hit(MEMORY_INDEX, "doc-b", 0f, memory("b", "s-1", Map.of()))
        );
        Map<String, Map<String, LatestRevision>> latest = Map.of(
            MEMORY_STORE,
            Map.of("a", new LatestRevision("doc-a", Map.of()), "b", new LatestRevision("doc-b", Map.of()))
        );
        List<RecallAction.Result> results = TransportRecallAction.toResults(hits, AI_INDICES, latest, Set.of("s-1"));
        assertThat(results.stream().map(RecallAction.Result::id).toList(), contains("b"));
        assertThat(results.get(0).attributes(), nullValue());
    }

    public void testDropsResentAndUnsearchableEvents() {
        List<Hit> hits = List.of(
            new Hit(EVENTS_INDEX, "doc-1", 0f, event("e1", "s-1", "user", "When does it run?")),
            new Hit(EVENTS_INDEX, "doc-2", 0f, event("e1", "s-1", "user", "When does it run?")),
            new Hit(EVENTS_INDEX, "doc-3", 0f, event("e1", "s-2", "assistant", "At midnight.")),
            new Hit(EVENTS_INDEX, "doc-4", 0f, event("e2", "s-1", "tool", "ignored")),
            new Hit(EVENTS_INDEX, "doc-5", 0f, event("e3", "s-1", "user", " "))
        );
        List<RecallAction.Result> results = TransportRecallAction.toResults(hits, AI_INDICES, Map.of(), Set.of());
        assertThat(
            results.stream().map(result -> result.sessionId() + "/" + result.id() + "/" + result.role()).toList(),
            contains("s-1/e1/user", "s-2/e1/assistant")
        );
    }

    public void testKeepsOnlyTheLatestRevisionOfADataStreamAiIndexDocument() {
        String backingIndex = ".ds-ai-index-ds-notes-2026.11.16-000001";
        Map<String, Object> revision = new HashMap<>(Map.of("id", "ki-1", "content", "Note", "@timestamp", "2026-11-16T10:00:00.000Z"));
        List<Hit> hits = List.of(new Hit(backingIndex, "doc-old", 0f, revision), new Hit(backingIndex, "doc-new", 0f, revision));
        List<RecallAction.Result> results = TransportRecallAction.toResults(
            hits,
            AI_INDICES,
            Map.of("ai-index-ds-notes", Map.of("ki-1", new LatestRevision("doc-new", Map.of()))),
            Set.of()
        );
        assertThat(
            results,
            contains(new RecallAction.Result("ki-1", null, "ai_index:notes", "2026-11-16T10:00:00.000Z", null, "Note", null))
        );
    }

    public void testAiIndexDocumentFallsBackToTheDocumentIdAndSkipsUnknownIndices() {
        List<Hit> hits = List.of(
            new Hit("ai-index-idx-ops", "doc-1", 0f, new HashMap<>(Map.of("content", "No id field"))),
            new Hit("some-other-index", "doc-2", 0f, new HashMap<>(Map.of("id", "x", "content", "Not an AI index")))
        );
        List<RecallAction.Result> results = TransportRecallAction.toResults(hits, AI_INDICES, Map.of(), Set.of());
        assertThat(results, contains(new RecallAction.Result("doc-1", null, "ai_index:ops", null, null, "No id field", null)));
    }

    public void testResolvesAnAiIndexFromItsIndexOrBackingIndex() {
        assertThat(TransportRecallAction.aiIndexOf("ai-index-idx-ops", AI_INDICES).id(), equalTo("ops"));
        assertThat(TransportRecallAction.aiIndexOf(".ds-ai-index-ds-notes-2026.11.16-000002", AI_INDICES).id(), equalTo("notes"));
        assertThat(TransportRecallAction.aiIndexOf(".ds-ai-index-idx-ops-2026.11.16-000002", AI_INDICES), nullValue());
        assertThat(TransportRecallAction.revisionedStore(MEMORY_INDEX, AI_INDICES), equalTo(MEMORY_STORE));
        assertThat(TransportRecallAction.revisionedStore("ai-index-idx-ops", AI_INDICES), nullValue());
        assertThat(
            TransportRecallAction.revisionedStore(".ds-ai-index-ds-notes-2026.11.16-000002", AI_INDICES),
            equalTo("ai-index-ds-notes")
        );
        assertThat(TransportRecallAction.revisionedStore(EVENTS_INDEX, AI_INDICES), nullValue());
    }

    private static Map<String, Object> memory(String id, String sessionId, Map<String, String> attributes) {
        Map<String, Object> revision = new HashMap<>();
        revision.put("@timestamp", "2026-11-16T10:00:00.000Z");
        revision.put("id", id);
        revision.put("session_id", sessionId);
        revision.put("content", "content of " + id);
        revision.put("attributes", attributes);
        return revision;
    }

    private static Map<String, Object> event(String id, String sessionId, String type, String content) {
        Map<String, Object> event = new HashMap<>();
        event.put("id", id);
        event.put("session_id", sessionId);
        event.put("type", type);
        event.put("content", content);
        event.put("event_at", "2026-11-16T09:58:00.000Z");
        return event;
    }
}
