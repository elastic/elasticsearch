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

public class MemoryExistsActionRequestTests extends AbstractBWCWireSerializationTestCase<MemoryExistsAction.Request> {

    @Override
    protected Writeable.Reader<MemoryExistsAction.Request> instanceReader() {
        return MemoryExistsAction.Request::new;
    }

    @Override
    protected MemoryExistsAction.Request createTestInstance() {
        return new MemoryExistsAction.Request(randomAlphaOfLength(5), randomAlphaOfLength(5), randomAlphaOfLength(5));
    }

    @Override
    protected MemoryExistsAction.Request mutateInstanceForVersion(MemoryExistsAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected MemoryExistsAction.Request mutateInstance(MemoryExistsAction.Request instance) throws IOException {
        return switch (between(0, 2)) {
            case 0 -> new MemoryExistsAction.Request(instance.space() + "x", instance.userId(), instance.aiIndexId());
            case 1 -> new MemoryExistsAction.Request(instance.space(), instance.userId() + "x", instance.aiIndexId());
            case 2 -> new MemoryExistsAction.Request(instance.space(), instance.userId(), instance.aiIndexId() + "x");
            default -> throw new AssertionError("Illegal randomisation branch");
        };
    }

    public void testValidate() {
        assertNull(createTestInstance().validate());
        assertThat(
            new MemoryExistsAction.Request(null, " ", "").validate().getMessage(),
            equalTo("Validation Failed: 1: [space] must not be blank;2: [user_id] must not be blank;3: [ai_index_id] must not be blank;")
        );
    }
}
