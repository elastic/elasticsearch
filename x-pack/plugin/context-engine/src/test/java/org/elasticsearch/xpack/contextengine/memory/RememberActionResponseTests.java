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

import static org.hamcrest.Matchers.equalTo;

public class RememberActionResponseTests extends AbstractBWCWireSerializationTestCase<RememberAction.Response> {

    @Override
    protected Writeable.Reader<RememberAction.Response> instanceReader() {
        return RememberAction.Response::new;
    }

    @Override
    protected RememberAction.Response createTestInstance() {
        return new RememberAction.Response(randomUUID(), randomFrom(MemoryItemResult.CREATED, MemoryItemResult.UPDATED));
    }

    @Override
    protected RememberAction.Response mutateInstanceForVersion(RememberAction.Response instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected RememberAction.Response mutateInstance(RememberAction.Response instance) throws IOException {
        return randomBoolean()
            ? new RememberAction.Response(randomValueOtherThan(instance.id(), () -> randomUUID()), instance.result())
            : new RememberAction.Response(
                instance.id(),
                MemoryItemResult.CREATED.equals(instance.result()) ? MemoryItemResult.UPDATED : MemoryItemResult.CREATED
            );
    }

    public void testToXContent() {
        assertThat(Strings.toString(new RememberAction.Response("m-1", MemoryItemResult.CREATED)), equalTo("""
            {"id":"m-1","result":"created"}"""));
    }
}
