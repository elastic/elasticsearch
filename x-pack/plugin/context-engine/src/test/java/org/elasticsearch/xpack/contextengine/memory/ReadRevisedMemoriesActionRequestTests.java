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

public class ReadRevisedMemoriesActionRequestTests extends AbstractBWCWireSerializationTestCase<ReadRevisedMemoriesAction.Request> {

    @Override
    protected Writeable.Reader<ReadRevisedMemoriesAction.Request> instanceReader() {
        return ReadRevisedMemoriesAction.Request::new;
    }

    @Override
    protected ReadRevisedMemoriesAction.Request createTestInstance() {
        return new ReadRevisedMemoriesAction.Request(
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            "2026-11-16T09:00:00.000Z",
            randomBoolean() ? randomAlphaOfLength(5) : null,
            between(1, ReadRevisedMemoriesAction.MAX_SIZE)
        );
    }

    @Override
    protected ReadRevisedMemoriesAction.Request mutateInstanceForVersion(
        ReadRevisedMemoriesAction.Request instance,
        TransportVersion version
    ) {
        return instance;
    }

    @Override
    protected ReadRevisedMemoriesAction.Request mutateInstance(ReadRevisedMemoriesAction.Request instance) throws IOException {
        String space = instance.space();
        String aiIndexId = instance.aiIndexId();
        String since = instance.since();
        String after = instance.after();
        int size = instance.size();
        switch (between(0, 4)) {
            case 0 -> space += "x";
            case 1 -> aiIndexId += "x";
            case 2 -> since = "2026-11-17T09:00:00.000Z";
            case 3 -> after = after == null ? "m-1" : after + "x";
            case 4 -> size = size == 1 ? 2 : size - 1;
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new ReadRevisedMemoriesAction.Request(space, aiIndexId, since, after, size);
    }

    public void testValidate() {
        assertNull(createTestInstance().validate());
        assertThat(
            new ReadRevisedMemoriesAction.Request("", null, "yesterday", " ", 0).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [since] must be an ISO 8601 date;4: [after] must not be blank;5: [size] must be between 1 and 1000;"
            )
        );
    }
}
