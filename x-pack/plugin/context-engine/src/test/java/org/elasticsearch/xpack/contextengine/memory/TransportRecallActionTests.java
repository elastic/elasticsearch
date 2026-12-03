/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.contextengine.memory.TransportRecallAction.LatestRevision;
import org.elasticsearch.xpack.contextengine.memory.TransportRecallAction.RankedHit;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class TransportRecallActionTests extends ESTestCase {

    public void testKeepsRankOrderAndMapsTheLatestRevision() {
        List<RankedHit> ranked = List.of(new RankedHit("doc-b", "b"), new RankedHit("doc-a", "a"));
        Map<String, LatestRevision> latest = Map.of(
            "a",
            new LatestRevision("doc-a", revision("a", "s-1", Map.of("incident", "INC-4211"))),
            "b",
            new LatestRevision("doc-b", revision("b", "s-2", Map.of()))
        );
        List<RecallAction.Result> results = TransportRecallAction.toResults(ranked, latest, Set.of());
        assertThat(
            results,
            contains(
                new RecallAction.Result("b", "s-2", "session_memory", "2026-11-16T10:00:00.000Z", "content of b", null),
                new RecallAction.Result(
                    "a",
                    "s-1",
                    "session_memory",
                    "2026-11-16T10:00:00.000Z",
                    "content of a",
                    Map.of("incident", "INC-4211")
                )
            )
        );
        assertThat(results.get(0).attributes(), nullValue());
    }

    public void testDropsAMemoryWhenOnlyAnOlderRevisionMatched() {
        List<RankedHit> ranked = List.of(new RankedHit("doc-old", "a"));
        Map<String, LatestRevision> latest = Map.of("a", new LatestRevision("doc-new", revision("a", "s-1", Map.of())));
        assertThat(TransportRecallAction.toResults(ranked, latest, Set.of()), empty());
    }

    public void testRanksAMemoryByItsLatestRevisionWhenBothMatched() {
        List<RankedHit> ranked = List.of(new RankedHit("doc-old", "a"), new RankedHit("doc-b", "b"), new RankedHit("doc-new", "a"));
        Map<String, LatestRevision> latest = Map.of(
            "a",
            new LatestRevision("doc-new", revision("a", "s-1", Map.of())),
            "b",
            new LatestRevision("doc-b", revision("b", "s-1", Map.of()))
        );
        assertThat(
            TransportRecallAction.toResults(ranked, latest, Set.of()).stream().map(RecallAction.Result::id).toList(),
            contains("b", "a")
        );
    }

    public void testDropsTombstonesMovedSessionsAndMissingRevisions() {
        Map<String, Object> tombstone = revision("forgotten", "s-1", Map.of());
        tombstone.remove("content");
        tombstone.put("deleted_at", "2026-11-16T11:00:00.000Z");
        List<RankedHit> ranked = List.of(
            new RankedHit("doc-forgotten", "forgotten"),
            new RankedHit("doc-moved", "moved"),
            new RankedHit("doc-missing", "missing"),
            new RankedHit("doc-kept", "kept")
        );
        Map<String, LatestRevision> latest = Map.of(
            "forgotten",
            new LatestRevision("doc-forgotten", tombstone),
            "moved",
            new LatestRevision("doc-moved", revision("moved", "s-2", Map.of())),
            "kept",
            new LatestRevision("doc-kept", revision("kept", "s-1", Map.of()))
        );
        assertThat(
            TransportRecallAction.toResults(ranked, latest, Set.of("s-1")).stream().map(RecallAction.Result::id).toList(),
            contains("kept")
        );
    }

    public void testTrimsToSize() {
        List<RankedHit> ranked = new ArrayList<>();
        Map<String, LatestRevision> latest = new HashMap<>();
        for (int i = 0; i < TransportRecallAction.SIZE + 10; i++) {
            ranked.add(new RankedHit("doc-" + i, "m-" + i));
            latest.put("m-" + i, new LatestRevision("doc-" + i, revision("m-" + i, "s-1", Map.of())));
        }
        List<RecallAction.Result> results = TransportRecallAction.toResults(ranked, latest, Set.of());
        assertThat(results, hasSize(TransportRecallAction.SIZE));
        assertThat(results.get(TransportRecallAction.SIZE - 1).id(), equalTo("m-" + (TransportRecallAction.SIZE - 1)));
    }

    public void testEventResultsKeepRankOrderAndDropResentAndUnsearchableEvents() {
        List<RecallAction.Result> results = TransportRecallAction.toEventResults(
            List.of(
                event("e2", "s-1", "assistant", "It runs at midnight."),
                event("e1", "s-1", "user", "When does it run?"),
                event("e1", "s-1", "user", "When does it run?"),
                event("e1", "s-2", "user", "Did it fail?"),
                event("e3", "s-1", "tool", "ignored"),
                event("e4", "s-1", "user", " ")
            )
        );
        assertThat(
            results,
            contains(
                new RecallAction.Result(
                    "e2",
                    "s-1",
                    "session_events",
                    "2026-11-16T09:58:00.000Z",
                    "assistant",
                    "It runs at midnight.",
                    null
                ),
                new RecallAction.Result("e1", "s-1", "session_events", "2026-11-16T09:58:00.000Z", "user", "When does it run?", null),
                new RecallAction.Result("e1", "s-2", "session_events", "2026-11-16T09:58:00.000Z", "user", "Did it fail?", null)
            )
        );
    }

    public void testEventResultsAreTrimmedToSize() {
        List<Map<String, Object>> hits = new ArrayList<>();
        for (int i = 0; i < TransportRecallAction.SIZE + 10; i++) {
            hits.add(event("e" + i, "s-1", "user", "content"));
        }
        assertThat(TransportRecallAction.toEventResults(hits), hasSize(TransportRecallAction.SIZE));
    }

    private static Map<String, Object> event(String id, String sessionId, String type, String content) {
        Map<String, Object> event = new HashMap<>();
        event.put("id", id);
        event.put("session_id", sessionId);
        event.put("turn_id", "turn-1");
        event.put("user_id", "u_1");
        event.put("type", type);
        event.put("content", content);
        event.put("event_at", "2026-11-16T09:58:00.000Z");
        return event;
    }

    private static Map<String, Object> revision(String id, String sessionId, Map<String, String> attributes) {
        Map<String, Object> revision = new HashMap<>();
        revision.put("@timestamp", "2026-11-16T10:00:00.000Z");
        revision.put("id", id);
        revision.put("session_id", sessionId);
        revision.put("content", "content of " + id);
        revision.put("attributes", attributes);
        return revision;
    }
}
