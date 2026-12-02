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

public class GetTurnActionRequestTests extends AbstractBWCWireSerializationTestCase<GetTurnAction.Request> {

    @Override
    protected Writeable.Reader<GetTurnAction.Request> instanceReader() {
        return GetTurnAction.Request::new;
    }

    @Override
    protected GetTurnAction.Request createTestInstance() {
        return new GetTurnAction.Request(
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            between(1, GetTurnAction.MAX_SIZE)
        );
    }

    @Override
    protected GetTurnAction.Request mutateInstanceForVersion(GetTurnAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected GetTurnAction.Request mutateInstance(GetTurnAction.Request instance) throws IOException {
        String space = instance.space();
        String aiIndexId = instance.aiIndexId();
        String sessionId = instance.sessionId();
        String turnId = instance.turnId();
        int size = instance.size();
        switch (between(0, 4)) {
            case 0 -> space += "x";
            case 1 -> aiIndexId += "x";
            case 2 -> sessionId += "x";
            case 3 -> turnId += "x";
            case 4 -> size = size == 1 ? 2 : size - 1;
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new GetTurnAction.Request(space, aiIndexId, sessionId, turnId, size);
    }

    public void testValidate() {
        assertNull(createTestInstance().validate());
        assertThat(
            new GetTurnAction.Request("", "", " ", null, 0).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [session_id] must not be blank;4: [turn_id] must not be blank;5: [size] must be between 1 and 10000;"
            )
        );
    }
}
