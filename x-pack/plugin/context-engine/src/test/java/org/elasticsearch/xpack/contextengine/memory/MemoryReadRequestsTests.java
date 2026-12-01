/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class MemoryReadRequestsTests extends ESTestCase {

    private static final String SINCE = "2026-11-16T09:00:00.000Z";
    private static final String UNTIL = "2026-11-16T10:00:00.000Z";

    public void testExistsRequest() throws IOException {
        MemoryExistsAction.Request request = new MemoryExistsAction.Request(randomAlphaOfLength(5), randomAlphaOfLength(5), "ops-memory");
        assertRoundTrip(request, MemoryExistsAction.Request::new);
        assertThat(request.validate(), nullValue());
        assertThat(
            new MemoryExistsAction.Request(null, " ", "").validate().getMessage(),
            equalTo("Validation Failed: 1: [space] must not be blank;2: [user_id] must not be blank;3: [ai_index_id] must not be blank;")
        );
        assertRoundTrip(new MemoryExistsAction.Response(randomBoolean()), MemoryExistsAction.Response::new);
    }

    public void testReadRevisedRequest() throws IOException {
        ReadRevisedMemoriesAction.Request request = new ReadRevisedMemoriesAction.Request(
            randomAlphaOfLength(5),
            "ops-memory",
            SINCE,
            randomBoolean() ? randomAlphaOfLength(5) : null,
            between(1, ReadRevisedMemoriesAction.MAX_SIZE)
        );
        assertRoundTrip(request, ReadRevisedMemoriesAction.Request::new);
        assertThat(request.validate(), nullValue());
        assertThat(
            new ReadRevisedMemoriesAction.Request("", null, "yesterday", " ", 0).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [since] must be an ISO 8601 date;4: [after] must not be blank;5: [size] must be between 1 and 1000;"
            )
        );
    }

    public void testListEventsRequest() throws IOException {
        boolean after = randomBoolean();
        ListEventsAction.Request request = new ListEventsAction.Request(
            randomAlphaOfLength(5),
            "ops-memory",
            SINCE,
            UNTIL,
            after ? "session-1" : null,
            after ? "evt-001" : null,
            between(1, ListEventsAction.MAX_SIZE)
        );
        assertRoundTrip(request, ListEventsAction.Request::new);
        assertThat(request.validate(), nullValue());
        assertThat(
            new ListEventsAction.Request(" ", "", null, "later", "session-1", null, 10_001).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [since] must be an ISO 8601 date;4: [until] must be an ISO 8601 date;"
                    + "5: [after_session_id] and [after_event_id] must be set together;6: [size] must be between 1 and 10000;"
            )
        );
    }

    public void testGetTurnRequest() throws IOException {
        GetTurnAction.Request request = new GetTurnAction.Request(
            randomAlphaOfLength(5),
            "ops-memory",
            "session-1",
            "turn-1",
            between(1, GetTurnAction.MAX_SIZE)
        );
        assertRoundTrip(request, GetTurnAction.Request::new);
        assertThat(request.validate(), nullValue());
        assertThat(
            new GetTurnAction.Request("", "", " ", null, 0).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [session_id] must not be blank;4: [turn_id] must not be blank;5: [size] must be between 1 and 10000;"
            )
        );
    }

    private <T extends Writeable> void assertRoundTrip(T original, Writeable.Reader<T> reader) throws IOException {
        assertThat(copyWriteable(original, writableRegistry(), reader), equalTo(original));
    }
}
