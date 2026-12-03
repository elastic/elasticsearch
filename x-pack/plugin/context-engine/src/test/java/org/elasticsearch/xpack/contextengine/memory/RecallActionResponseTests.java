/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class RecallActionResponseTests extends AbstractBWCWireSerializationTestCase<RecallAction.Response> {

    @Override
    protected Writeable.Reader<RecallAction.Response> instanceReader() {
        return RecallAction.Response::new;
    }

    @Override
    protected RecallAction.Response createTestInstance() {
        return new RecallAction.Response(randomNonNegativeLong(), randomList(0, 5, RecallActionResponseTests::randomResult));
    }

    @Override
    protected RecallAction.Response mutateInstanceForVersion(RecallAction.Response instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected RecallAction.Response mutateInstance(RecallAction.Response instance) throws IOException {
        return randomBoolean()
            ? new RecallAction.Response(randomValueOtherThan(instance.took(), () -> randomNonNegativeLong()), instance.results())
            : new RecallAction.Response(
                instance.took(),
                randomValueOtherThan(instance.results(), () -> randomList(0, 5, () -> randomResult()))
            );
    }

    private static RecallAction.Result randomResult() {
        return new RecallAction.Result(
            randomAlphaOfLengthBetween(1, 10),
            randomBoolean() ? randomAlphaOfLengthBetween(1, 10) : null,
            randomFrom(RecallAction.SESSION_MEMORY, RecallAction.SESSION_EVENTS, "ai_index:ops-memory"),
            randomBoolean() ? "2026-11-16T10:02:11.000Z" : null,
            randomBoolean() ? "user" : null,
            randomAlphaOfLengthBetween(1, 50),
            randomBoolean() ? Map.of(randomAlphaOfLengthBetween(1, 10), randomAlphaOfLengthBetween(1, 10)) : null
        );
    }

    public void testToXContent() {
        RecallAction.Response response = new RecallAction.Response(
            42,
            List.of(
                new RecallAction.Result(
                    "ki-1",
                    null,
                    "ai_index:ops-memory",
                    "2026-11-16T10:02:11.000Z",
                    null,
                    "runbook",
                    Map.of("team", "ops")
                ),
                new RecallAction.Result("m-1", "s-1", "session_memory", "2026-11-16T10:02:11.000Z", null, "content", null),
                new RecallAction.Result("e-1", "s-2", "session_events", "2026-11-16T10:03:00.000Z", "user", "other", null)
            )
        );
        assertThat(Strings.toString(response), equalTo("""
            {"took":42,"results":[{"id":"ki-1","source":"ai_index:ops-memory","date":"2026-11-16T10:02:11.000Z","content":"runbook",\
            "attributes":{"team":"ops"}},{"id":"m-1","session_id":"s-1","source":"session_memory","date":"2026-11-16T10:02:11.000Z",\
            "content":"content"},{"id":"e-1","session_id":"s-2","source":"session_events","date":"2026-11-16T10:03:00.000Z",\
            "role":"user","content":"other"}]}"""));
    }
}
