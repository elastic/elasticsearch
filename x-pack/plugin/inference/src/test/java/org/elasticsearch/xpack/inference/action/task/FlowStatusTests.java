/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action.task;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class FlowStatusTests extends AbstractWireSerializingTestCase<FlowTask.FlowStatus> {

    @Override
    protected Writeable.Reader<FlowTask.FlowStatus> instanceReader() {
        return FlowTask.FlowStatus.STREAM_READER;
    }

    @Override
    protected FlowTask.FlowStatus createTestInstance() {
        return randomFrom(FlowTask.FlowStatus.values());
    }

    @Override
    protected boolean shouldBeSame(FlowTask.FlowStatus newInstance) {
        // enum constants are singletons, so a deserialized value is the same instance
        return true;
    }

    @Override
    protected FlowTask.FlowStatus mutateInstance(FlowTask.FlowStatus instance) {
        return randomValueOtherThan(instance, () -> randomFrom(FlowTask.FlowStatus.values()));
    }

    /**
     * Nodes before the fix wrote the display string ("Connecting"/"Connected"), which must still be readable in a mixed cluster.
     */
    public void testReadsLegacyDisplayString() throws IOException {
        assertThat(readFromString("Connecting"), is(FlowTask.FlowStatus.CONNECTING));
        assertThat(readFromString("Connected"), is(FlowTask.FlowStatus.CONNECTED));
    }

    /**
     * Nodes before the fix read with {@code FlowStatus.valueOf}, so the value written must be the enum name.
     */
    public void testWritesEnumName() throws IOException {
        var status = createTestInstance();
        try (var out = new BytesStreamOutput()) {
            status.writeTo(out);
            try (var in = out.bytes().streamInput()) {
                assertThat(FlowTask.FlowStatus.valueOf(in.readString()), is(status));
            }
        }
    }

    public void testUnknownValueThrows() {
        var e = expectThrows(IllegalArgumentException.class, () -> readFromString("Disconnected"));
        assertThat(e.getMessage(), equalTo("Unknown flow status [Disconnected]"));
    }

    private static FlowTask.FlowStatus readFromString(String value) throws IOException {
        try (var out = new BytesStreamOutput()) {
            out.writeString(value);
            try (var in = out.bytes().streamInput()) {
                return FlowTask.FlowStatus.STREAM_READER.read(in);
            }
        }
    }
}
