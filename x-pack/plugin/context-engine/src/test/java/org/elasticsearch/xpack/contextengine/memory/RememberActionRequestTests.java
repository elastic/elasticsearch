/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

public class RememberActionRequestTests extends AbstractBWCWireSerializationTestCase<RememberAction.Request> {

    @Override
    protected Writeable.Reader<RememberAction.Request> instanceReader() {
        return RememberAction.Request::new;
    }

    @Override
    protected RememberAction.Request createTestInstance() {
        return new RememberAction.Request(
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 10),
            randomBoolean() ? randomAlphaOfLengthBetween(1, 10) : null,
            randomList(0, 3, () -> randomAlphaOfLengthBetween(1, 10)),
            randomAlphaOfLengthBetween(1, 50),
            randomMap(0, 3, () -> Tuple.tuple(randomAlphaOfLengthBetween(1, 10), randomAlphaOfLengthBetween(1, 10)))
        ).refreshPolicy(randomFrom(RefreshPolicy.values()));
    }

    @Override
    protected RememberAction.Request mutateInstanceForVersion(RememberAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected RememberAction.Request mutateInstance(RememberAction.Request instance) throws IOException {
        String space = instance.space();
        String userId = instance.userId();
        String sessionId = instance.sessionId();
        String id = instance.id();
        String content = instance.content();
        RefreshPolicy refreshPolicy = instance.refreshPolicy();
        switch (between(0, 5)) {
            case 0 -> space = randomValueOtherThan(space, () -> randomAlphaOfLengthBetween(1, 10));
            case 1 -> userId = randomValueOtherThan(userId, () -> randomAlphaOfLengthBetween(1, 10));
            case 2 -> sessionId = randomValueOtherThan(sessionId, () -> randomAlphaOfLengthBetween(1, 10));
            case 3 -> id = randomValueOtherThan(id, () -> randomAlphaOfLengthBetween(1, 10));
            case 4 -> content = randomValueOtherThan(content, () -> randomAlphaOfLengthBetween(1, 50));
            case 5 -> refreshPolicy = randomValueOtherThan(refreshPolicy, () -> randomFrom(RefreshPolicy.values()));
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new RememberAction.Request(space, userId, sessionId, id, instance.aiIndexIds(), content, instance.attributes())
            .refreshPolicy(refreshPolicy);
    }

    public void testParse() throws IOException {
        RememberAction.Request request = parse("""
            {
              "space": "default",
              "user_id": "u_1",
              "session_id": "8f3c2a1e",
              "ai_index_ids": ["ops-memory"],
              "content": "checkout-service latency alert fired.",
              "attributes": { "incident": "INC-4211" }
            }""");
        assertThat(
            request,
            equalTo(
                new RememberAction.Request(
                    "default",
                    "u_1",
                    "8f3c2a1e",
                    null,
                    List.of("ops-memory"),
                    "checkout-service latency alert fired.",
                    Map.of("incident", "INC-4211")
                )
            )
        );
        assertThat(request.validate(), nullValue());
    }

    public void testParseDefaultsOptionalFields() throws IOException {
        RememberAction.Request request = parse("""
            { "id": "m-1", "space": "default", "user_id": "u_1", "session_id": "s-1", "content": "c" }""");
        assertThat(request.id(), equalTo("m-1"));
        assertThat(request.aiIndexIds(), equalTo(List.of()));
        assertThat(request.attributes(), equalTo(Map.of()));
        assertThat(request.refreshPolicy(), equalTo(RefreshPolicy.NONE));
    }

    public void testParseRejectsMissingAndUnknownFields() {
        expectThrows(IllegalArgumentException.class, () -> parse("""
            { "user_id": "u_1", "session_id": "s-1", "content": "c" }"""));
        expectThrows(XContentParseException.class, () -> parse("""
            { "space": "default", "user_id": "u_1", "session_id": "s-1", "content": "c", "media": [] }"""));
    }

    public void testValidate() {
        ActionRequestValidationException e = new RememberAction.Request(" ", "", "\t", " ", null, "", null).validate();
        assertThat(e.validationErrors(), hasSize(5));
        assertThat(e.getMessage(), containsString("[space] must not be blank"));
        assertThat(e.getMessage(), containsString("[user_id] must not be blank"));
        assertThat(e.getMessage(), containsString("[session_id] must not be blank"));
        assertThat(e.getMessage(), containsString("[id] must not be blank"));
        assertThat(e.getMessage(), containsString("[content] must not be blank"));
    }

    private RememberAction.Request parse(String json) throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, json)) {
            return RememberAction.Request.parse(parser);
        }
    }
}
