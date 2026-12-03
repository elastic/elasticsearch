/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class RecallActionRequestTests extends AbstractBWCWireSerializationTestCase<RecallAction.Request> {

    @Override
    protected Writeable.Reader<RecallAction.Request> instanceReader() {
        return RecallAction.Request::new;
    }

    @Override
    protected RecallAction.Request createTestInstance() {
        return new RecallAction.Request(
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 50),
            randomNonEmptySubsetOf(List.of(RecallAction.SESSION_MEMORY, RecallAction.SESSION_EVENTS, "ai_index:*", "ai_index:ops-memory")),
            randomList(0, 3, () -> randomAlphaOfLengthBetween(1, 10)),
            randomBoolean() ? randomIntBetween(RecallAction.MIN_TOKEN_BUDGET, RecallAction.MAX_TOKEN_BUDGET) : null
        );
    }

    @Override
    protected RecallAction.Request mutateInstanceForVersion(RecallAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected RecallAction.Request mutateInstance(RecallAction.Request instance) throws IOException {
        String space = instance.space();
        String userId = instance.userId();
        String query = instance.query();
        List<String> include = instance.include();
        List<String> sessionIds = instance.sessionIds();
        Integer tokenBudget = instance.tokenBudget();
        switch (between(0, 5)) {
            case 0 -> space = randomValueOtherThan(space, () -> randomAlphaOfLengthBetween(1, 10));
            case 1 -> userId = randomValueOtherThan(userId, () -> randomAlphaOfLengthBetween(1, 10));
            case 2 -> query = randomValueOtherThan(query, () -> randomAlphaOfLengthBetween(1, 50));
            case 3 -> {
                include = new ArrayList<>(include);
                include.add("ai_index:" + randomAlphaOfLengthBetween(1, 10));
            }
            case 4 -> {
                sessionIds = new ArrayList<>(sessionIds);
                sessionIds.add(randomAlphaOfLengthBetween(1, 10));
            }
            case 5 -> tokenBudget = randomValueOtherThan(
                tokenBudget,
                () -> randomIntBetween(RecallAction.MIN_TOKEN_BUDGET, RecallAction.MAX_TOKEN_BUDGET)
            );
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new RecallAction.Request(space, userId, query, include, sessionIds, tokenBudget);
    }

    public void testParse() throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            {
              "space": "default",
              "user_id": "u_1",
              "query": "Why was checkout latency up?",
              "include": ["session_memory", "session_events", "ai_index:ops-memory"],
              "session_ids": ["8f3c2a1e"]
            }""")) {
            RecallAction.Request request = RecallAction.Request.parse(parser);
            assertThat(
                request,
                equalTo(
                    new RecallAction.Request(
                        "default",
                        "u_1",
                        "Why was checkout latency up?",
                        List.of("session_memory", "session_events", "ai_index:ops-memory"),
                        List.of("8f3c2a1e"),
                        null
                    )
                )
            );
            assertThat(request.validate(), nullValue());
        }
    }

    public void testValidate() {
        assertThat(
            new RecallAction.Request("", " ", "", List.of(), List.of(" "), 999).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [user_id] must not be blank;3: [query] must not be blank;"
                    + "4: [include] must name at least one recall store;5: [session_ids] must not contain a blank id;"
                    + "6: [token_budget] must be between 1000 and 25000;"
            )
        );
    }

    public void testValidateLimitsUniqueSessionIds() {
        List<String> sessionIds = new ArrayList<>(IntStream.rangeClosed(1, RecallAction.MAX_SESSION_IDS).mapToObj(i -> "s-" + i).toList());
        sessionIds.add("s-1");
        assertThat(new RecallAction.Request("default", "u_1", "q", List.of("session_memory"), sessionIds, null).validate(), nullValue());
        sessionIds.add("one-too-many");
        assertThat(
            new RecallAction.Request("default", "u_1", "q", List.of("session_memory"), sessionIds, null).validate().getMessage(),
            containsString("[session_ids] must not name more than 100 sessions")
        );
    }

    public void testValidateIncludeEntries() {
        String message = new RecallAction.Request("default", "u_1", "q", List.of("session_memory", "sessions", "ai_index:"), null, null)
            .validate()
            .getMessage();
        assertThat(message, containsString("[include] entry [sessions] is not a recall store"));
        assertThat(message, containsString("[include] entry [ai_index:] is not a recall store"));
    }
}
