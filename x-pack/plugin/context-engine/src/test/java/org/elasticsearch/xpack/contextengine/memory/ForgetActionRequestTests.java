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
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class ForgetActionRequestTests extends AbstractBWCWireSerializationTestCase<ForgetAction.Request> {

    @Override
    protected Writeable.Reader<ForgetAction.Request> instanceReader() {
        return ForgetAction.Request::new;
    }

    @Override
    protected ForgetAction.Request createTestInstance() {
        return new ForgetAction.Request(
            randomAlphaOfLengthBetween(1, 10),
            randomAlphaOfLengthBetween(1, 10),
            randomList(1, 5, () -> randomAlphaOfLengthBetween(1, 10))
        ).refreshPolicy(randomFrom(RefreshPolicy.values()));
    }

    @Override
    protected ForgetAction.Request mutateInstanceForVersion(ForgetAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected ForgetAction.Request mutateInstance(ForgetAction.Request instance) throws IOException {
        String space = instance.space();
        String userId = instance.userId();
        List<String> ids = instance.ids();
        RefreshPolicy refreshPolicy = instance.refreshPolicy();
        switch (between(0, 3)) {
            case 0 -> space = randomValueOtherThan(space, () -> randomAlphaOfLengthBetween(1, 10));
            case 1 -> userId = randomValueOtherThan(userId, () -> randomAlphaOfLengthBetween(1, 10));
            case 2 -> {
                ids = new ArrayList<>(ids);
                ids.add(randomAlphaOfLengthBetween(1, 10));
            }
            case 3 -> refreshPolicy = randomValueOtherThan(refreshPolicy, () -> randomFrom(RefreshPolicy.values()));
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new ForgetAction.Request(space, userId, ids).refreshPolicy(refreshPolicy);
    }

    public void testParse() throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, """
            { "space": "default", "user_id": "u_1", "ids": ["a", "b", "a"] }""")) {
            ForgetAction.Request request = ForgetAction.Request.parse(parser);
            assertThat(request, equalTo(new ForgetAction.Request("default", "u_1", List.of("a", "b", "a"))));
            assertThat(request.uniqueIds(), equalTo(List.of("a", "b")));
            assertThat(request.validate(), nullValue());
        }
    }

    public void testValidate() {
        assertThat(
            new ForgetAction.Request("", " ", List.of()).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [user_id] must not be blank;3: [ids] must name at least one memory;"
            )
        );
        assertThat(
            new ForgetAction.Request("default", "u_1", List.of("a", " ")).validate().getMessage(),
            containsString("[ids] must not contain a blank id")
        );
    }

    public void testValidateLimitsUniqueIds() {
        List<String> ids = new ArrayList<>(IntStream.rangeClosed(1, ForgetAction.MAX_IDS).mapToObj(i -> "m-" + i).toList());
        ids.add("m-1");
        assertThat(new ForgetAction.Request("default", "u_1", ids).validate(), nullValue());
        ids.add("one-too-many");
        assertThat(
            new ForgetAction.Request("default", "u_1", ids).validate().getMessage(),
            containsString("[ids] must not name more than 100 memories")
        );
    }
}
