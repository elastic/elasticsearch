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

public class TransportGetTurnActionTests extends ESTestCase {

    public void testDropsResentCopiesKeepingTheOneSavedFirst() {
        List<Map<String, Object>> events = TransportGetTurnAction.withoutResent(
            List.of(
                event("e1", "2026-11-16T10:00:05.000Z", "2026-11-16T09:00:00.000Z", 1),
                event("e2", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:01.000Z", 2),
                event("e1", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:00.000Z", 1)
            )
        );
        assertThat(
            events.stream().map(e -> e.get("id") + "@" + e.get("@timestamp")).toList(),
            contains("e2@2026-11-16T10:00:00.000Z", "e1@2026-11-16T10:00:00.000Z")
        );
    }

    public void testOrdersBySeqWhenEveryEventHasOne() {
        List<Map<String, Object>> events = TransportGetTurnAction.inCreationOrder(
            List.of(
                event("e3", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:00.000Z", 3),
                event("e1", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:02.000Z", 1),
                event("e2b", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:01.000Z", 2),
                event("e2a", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:00.500Z", 2)
            )
        );
        assertThat(events.stream().map(e -> e.get("id")).toList(), contains("e1", "e2a", "e2b", "e3"));
    }

    public void testOrdersByWhenTheAgentCreatedTheEventsWhenOneHasNoSeq() {
        List<Map<String, Object>> events = TransportGetTurnAction.inCreationOrder(
            List.of(
                event("late", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:02.000Z", 1),
                event("early", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:00.000Z", null),
                event("tie-saved-later", "2026-11-16T10:00:01.000Z", "2026-11-16T09:00:01.000Z", 2),
                event("tie-saved-first", "2026-11-16T10:00:00.000Z", "2026-11-16T09:00:01.000Z", 3)
            )
        );
        assertThat(events.stream().map(e -> e.get("id")).toList(), contains("early", "tie-saved-first", "tie-saved-later", "late"));
    }

    private static Map<String, Object> event(String id, String savedAt, String eventAt, Integer seq) {
        Map<String, Object> event = new HashMap<>();
        event.put("id", id);
        event.put("@timestamp", savedAt);
        event.put("event_at", eventAt);
        if (seq != null) {
            event.put("seq", seq);
        }
        return event;
    }
}
