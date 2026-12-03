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

public class MemoryExistsActionResponseTests extends AbstractBWCWireSerializationTestCase<MemoryExistsAction.Response> {

    @Override
    protected Writeable.Reader<MemoryExistsAction.Response> instanceReader() {
        return MemoryExistsAction.Response::new;
    }

    @Override
    protected MemoryExistsAction.Response createTestInstance() {
        return new MemoryExistsAction.Response(randomBoolean());
    }

    @Override
    protected MemoryExistsAction.Response mutateInstanceForVersion(MemoryExistsAction.Response instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected MemoryExistsAction.Response mutateInstance(MemoryExistsAction.Response instance) throws IOException {
        return new MemoryExistsAction.Response(instance.exists() == false);
    }

    public void testToXContent() {
        assertThat(Strings.toString(new MemoryExistsAction.Response(true)), equalTo("""
            {"exists":true}"""));
    }
}
