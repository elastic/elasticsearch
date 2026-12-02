/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;

public class ListEventsActionRequestTests extends AbstractBWCWireSerializationTestCase<ListEventsAction.Request> {

    @Override
    protected Writeable.Reader<ListEventsAction.Request> instanceReader() {
        return ListEventsAction.Request::new;
    }

    @Override
    protected ListEventsAction.Request createTestInstance() {
        boolean after = randomBoolean();
        return new ListEventsAction.Request(
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            "2026-11-16T09:00:00.000Z",
            "2026-11-16T10:00:00.000Z",
            after ? randomAlphaOfLength(5) : null,
            after ? randomAlphaOfLength(5) : null,
            between(1, ListEventsAction.MAX_SIZE)
        );
    }

    @Override
    protected ListEventsAction.Request mutateInstanceForVersion(ListEventsAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected ListEventsAction.Request mutateInstance(ListEventsAction.Request instance) throws IOException {
        String space = instance.space();
        String aiIndexId = instance.aiIndexId();
        String since = instance.since();
        String until = instance.until();
        String afterSessionId = instance.afterSessionId();
        String afterEventId = instance.afterEventId();
        int size = instance.size();
        switch (between(0, 5)) {
            case 0 -> space += "x";
            case 1 -> aiIndexId += "x";
            case 2 -> since = "2026-11-15T09:00:00.000Z";
            case 3 -> until = "2026-11-17T10:00:00.000Z";
            case 4 -> {
                afterSessionId = afterSessionId == null ? "session-1" : afterSessionId + "x";
                afterEventId = afterEventId == null ? "evt-001" : afterEventId + "x";
            }
            case 5 -> size = size == 1 ? 2 : size - 1;
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new ListEventsAction.Request(space, aiIndexId, since, until, afterSessionId, afterEventId, size);
    }

    public void testValidate() {
        assertNull(createTestInstance().validate());
        assertThat(
            new ListEventsAction.Request(" ", "", null, "later", "session-1", null, 10_001).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [since] must be an ISO 8601 date;4: [until] must be an ISO 8601 date;"
                    + "5: [after_session_id] and [after_event_id] must be set together;6: [size] must be between 1 and 10000;"
            )
        );
    }
}
