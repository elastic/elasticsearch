/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class SaveEventActionRequestTests extends AbstractBWCWireSerializationTestCase<SaveEventAction.Request> {

    @Override
    protected Writeable.Reader<SaveEventAction.Request> instanceReader() {
        return SaveEventAction.Request::new;
    }

    @Override
    protected SaveEventAction.Request createTestInstance() {
        return new SaveEventAction.Request(
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 10),
            randomList(0, 3, () -> randomAlphaOfLengthBetween(1, 10)),
            randomList(1, 5, SaveEventActionRequestTests::randomEvent)
        ).refreshPolicy(randomFrom(RefreshPolicy.values()));
    }

    @Override
    protected SaveEventAction.Request mutateInstanceForVersion(SaveEventAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected SaveEventAction.Request mutateInstance(SaveEventAction.Request instance) throws IOException {
        String space = instance.space();
        String userId = instance.userId();
        String sessionId = instance.sessionId();
        List<Map<String, Object>> events = instance.events();
        switch (between(0, 3)) {
            case 0 -> space = randomValueOtherThan(space, () -> randomAlphaOfLengthBetween(1, 10));
            case 1 -> userId = randomValueOtherThan(userId, () -> randomAlphaOfLengthBetween(1, 10));
            case 2 -> sessionId = randomValueOtherThan(sessionId, () -> randomAlphaOfLengthBetween(1, 10));
            case 3 -> {
                events = new ArrayList<>(events);
                events.add(randomEvent());
            }
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new SaveEventAction.Request(space, userId, sessionId, instance.aiIndexIds(), events).refreshPolicy(instance.refreshPolicy());
    }

    static Map<String, Object> randomEvent() {
        Map<String, Object> event = event(randomAlphaOfLengthBetween(1, 10), randomFrom("user", "assistant", "reasoning"));
        event.put("content", randomAlphaOfLengthBetween(1, 50));
        if (randomBoolean()) {
            event.put("seq", randomIntBetween(0, 1000));
        }
        return event;
    }

    private static Map<String, Object> event(String id, String type) {
        Map<String, Object> event = new HashMap<>();
        event.put("id", id);
        event.put("type", type);
        event.put("turn_id", "turn-1");
        event.put("event_at", "2026-11-16T09:58:00.000Z");
        return event;
    }

    public void testParseKeepsEventsAsSent() throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            {
              "space": "default",
              "user_id": "u_1",
              "session_id": "s-1",
              "ai_index_ids": ["ops-memory"],
              "events": [
                {
                  "id": "evt-003",
                  "type": "tool",
                  "turn_id": "turn-1",
                  "event_at": "2026-11-16T09:58:32.000Z",
                  "seq": 3,
                  "tool_call_id": "call-1",
                  "tool_name": "search_logs",
                  "status": "failed",
                  "result": "Search timed out after 30 seconds",
                  "duration_ms": 30000
                }
              ]
            }""")) {
            SaveEventAction.Request request = SaveEventAction.Request.parse(parser);
            assertThat(request.aiIndexIds(), equalTo(List.of("ops-memory")));
            assertThat(request.events(), hasSize(1));
            assertThat(request.events().get(0).get("result"), equalTo("Search timed out after 30 seconds"));
            assertThat(request.events().get(0).get("duration_ms"), equalTo(30000));
            assertThat(request.validate(), nullValue());
        }
    }

    public void testValidateAcceptsEveryEventType() {
        Map<String, Object> user = event("evt-1", "user");
        user.put("content", "Why is checkout latency up?");
        Map<String, Object> assistant = event("evt-2", "assistant");
        assistant.put("tool_calls", List.of(Map.of("id", "call-1", "name", "search_logs", "args", Map.of("since", "now-6h"))));
        Map<String, Object> reasoning = event("evt-3", "reasoning");
        Map<String, Object> tool = event("evt-4", "tool");
        tool.put("tool_call_id", "call-1");
        tool.put("tool_name", "search_logs");
        tool.put("status", null);
        tool.put("result", List.of(1, 2));
        Map<String, Object> meta = event("evt-5", "meta");
        meta.put("harness", Map.of("name", "test"));
        assertThat(request(List.of(user, assistant, reasoning, tool, meta)).validate(), nullValue());
    }

    public void testValidateRequestFields() {
        assertThat(
            new SaveEventAction.Request(" ", "", " ", null, List.of()).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [user_id] must not be blank;"
                    + "3: [session_id] must not be blank;4: [events] must have at least one event;"
            )
        );
        assertThat(
            request(Collections.nCopies(SaveEventAction.MAX_EVENTS + 1, event("evt-1", "meta"))).validate().getMessage(),
            containsString("[events] must not have more than 1000 events")
        );
    }

    public void testValidateEventFields() {
        Map<String, Object> event = new HashMap<>();
        event.put("id", " ");
        event.put("event_at", "yesterday");
        event.put("seq", -1);
        event.put("type", "system");
        assertThat(
            request(List.of(event)).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [events][0][id] must not be blank;2: [events][0][turn_id] must not be blank;"
                    + "3: [events][0][event_at] must be an ISO 8601 date;4: [events][0][seq] must be a non-negative integer;"
                    + "5: [events][0][type] must be one of [user, assistant, reasoning, tool, meta] but was [system];"
            )
        );
    }

    public void testValidateTypeFields() {
        Map<String, Object> user = event("evt-1", "user");
        Map<String, Object> assistant = event("evt-2", "assistant");
        assistant.put("content", 1);
        assistant.put("tool_calls", List.of(Map.of("id", "call-1"), "search_logs"));
        Map<String, Object> tool = event("evt-3", "tool");
        tool.put("status", "maybe");
        String message = request(List.of(user, assistant, tool)).validate().getMessage();
        assertThat(message, containsString("[events][0][content] must be a string"));
        assertThat(message, containsString("[events][1][content] must be a string"));
        assertThat(message, containsString("[events][1][tool_calls][0][name] must not be blank"));
        assertThat(message, containsString("[events][1][tool_calls][1] must be an object"));
        assertThat(message, containsString("[events][2][tool_call_id] must not be blank"));
        assertThat(message, containsString("[events][2][tool_name] must not be blank"));
        assertThat(message, containsString("[events][2][status] must be one of [successful, failed] or null"));
    }

    private static SaveEventAction.Request request(List<Map<String, Object>> events) {
        return new SaveEventAction.Request("default", "u_1", "s-1", null, events);
    }
}
