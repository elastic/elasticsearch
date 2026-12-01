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

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

public class TransportSaveEventActionTests extends ESTestCase {

    private static final String TIMESTAMP = "2026-11-16T10:00:00.000Z";

    public void testUserEvent() {
        Map<String, Object> event = event("user");
        event.put("content", "Why is checkout latency up?");
        event.put("seq", 1);
        Map<String, Object> document = toDocument(event);
        assertThat(document.get("@timestamp"), equalTo(TIMESTAMP));
        assertThat(document.get("event_at"), equalTo("2026-11-16T09:58:00.000Z"));
        assertThat(document.get("id"), equalTo("evt-1"));
        assertThat(document.get("seq"), equalTo(1));
        assertThat(document.get("space"), equalTo("default"));
        assertThat(document.get("ai_index_id"), equalTo(List.of("ops-memory")));
        assertThat(document.get("session_id"), equalTo("s-1"));
        assertThat(document.get("turn_id"), equalTo("turn-1"));
        assertThat(document.get("user_id"), equalTo("u_1"));
        assertThat(document.get("type"), equalTo("user"));
        assertThat(document.get("content"), equalTo("Why is checkout latency up?"));
        assertThat(document.get("raw"), equalTo(event));
    }

    public void testAssistantEventIndexesUniqueToolNames() {
        Map<String, Object> event = event("assistant");
        event.put(
            "tool_calls",
            List.of(
                Map.of("id", "call-1", "name", "search_logs"),
                Map.of("id", "call-2", "name", "get_alert"),
                Map.of("id", "call-3", "name", "search_logs")
            )
        );
        Map<String, Object> document = toDocument(event);
        assertThat(document.get("tool_name"), equalTo(List.of("search_logs", "get_alert")));
        assertThat(document, not(hasKey("content")));
        assertThat(document, not(hasKey("seq")));
    }

    public void testToolEventDefaultsStatusToUnknown() {
        Map<String, Object> event = event("tool");
        event.put("tool_call_id", "call-1");
        event.put("tool_name", "search_logs");
        event.put("result", "Search timed out after 30 seconds");
        Map<String, Object> document = toDocument(event);
        assertThat(document.get("tool_name"), equalTo("search_logs"));
        assertThat(document.get("status"), equalTo("unknown"));
        assertThat(document, not(hasKey("result")));

        event.put("status", "failed");
        assertThat(toDocument(event).get("status"), equalTo("failed"));
    }

    public void testReasoningContentIsOnlyKeptInRaw() {
        Map<String, Object> event = event("reasoning");
        event.put("content", "Retry with a shorter window.");
        Map<String, Object> document = toDocument(event);
        assertThat(document, not(hasKey("content")));
        assertThat(document.get("raw"), equalTo(event));
    }

    private static Map<String, Object> toDocument(Map<String, Object> event) {
        SaveEventAction.Request request = new SaveEventAction.Request("default", "u_1", "s-1", List.of("ops-memory"), List.of(event));
        return TransportSaveEventAction.toDocument(request, event, TIMESTAMP);
    }

    private static Map<String, Object> event(String type) {
        Map<String, Object> event = new HashMap<>();
        event.put("id", "evt-1");
        event.put("type", type);
        event.put("turn_id", "turn-1");
        event.put("event_at", "2026-11-16T09:58:00.000Z");
        return event;
    }
}
