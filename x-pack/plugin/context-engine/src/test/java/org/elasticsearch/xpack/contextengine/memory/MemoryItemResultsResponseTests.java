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
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class MemoryItemResultsResponseTests extends AbstractBWCWireSerializationTestCase<ForgetAction.Response> {

    @Override
    protected Writeable.Reader<ForgetAction.Response> instanceReader() {
        return ForgetAction.Response::new;
    }

    @Override
    protected ForgetAction.Response createTestInstance() {
        return new ForgetAction.Response(randomList(0, 5, MemoryItemResultsResponseTests::randomResult));
    }

    @Override
    protected ForgetAction.Response mutateInstanceForVersion(ForgetAction.Response instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected ForgetAction.Response mutateInstance(ForgetAction.Response instance) throws IOException {
        List<MemoryItemResult> results = new ArrayList<>(instance.results());
        results.add(randomResult());
        return new ForgetAction.Response(results);
    }

    static MemoryItemResult randomResult() {
        String id = randomAlphaOfLengthBetween(1, 10);
        return randomBoolean()
            ? MemoryItemResult.failed(id, randomAlphaOfLengthBetween(1, 20))
            : new MemoryItemResult(
                id,
                randomFrom(
                    MemoryItemResult.CREATED,
                    MemoryItemResult.FORGOTTEN,
                    MemoryItemResult.ALREADY_FORGOTTEN,
                    MemoryItemResult.NOT_FOUND
                )
            );
    }

    public void testSaveEventResponseSerialization() throws IOException {
        SaveEventAction.Response response = new SaveEventAction.Response(randomList(0, 5, MemoryItemResultsResponseTests::randomResult));
        assertThat(copyWriteable(response, getNamedWriteableRegistry(), SaveEventAction.Response::new), equalTo(response));
    }

    public void testToXContent() {
        List<MemoryItemResult> results = List.of(
            new MemoryItemResult("a", MemoryItemResult.FORGOTTEN),
            new MemoryItemResult("b", MemoryItemResult.NOT_FOUND),
            MemoryItemResult.failed("c", "rejected")
        );
        String expected = """
            {"results":[{"id":"a","result":"forgotten"},{"id":"b","result":"not_found"},\
            {"id":"c","result":"failed","error":"rejected"}]}""";
        assertThat(Strings.toString(new ForgetAction.Response(results)), equalTo(expected));
        assertThat(Strings.toString(new SaveEventAction.Response(results)), equalTo(expected));
    }
}
