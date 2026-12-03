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
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;

public class GetMemoriesActionRequestTests extends AbstractBWCWireSerializationTestCase<GetMemoriesAction.Request> {

    @Override
    protected Writeable.Reader<GetMemoriesAction.Request> instanceReader() {
        return GetMemoriesAction.Request::new;
    }

    @Override
    protected GetMemoriesAction.Request createTestInstance() {
        return new GetMemoriesAction.Request(
            randomAlphaOfLength(5),
            randomAlphaOfLength(5),
            randomList(1, 5, () -> randomAlphaOfLength(5))
        );
    }

    @Override
    protected GetMemoriesAction.Request mutateInstanceForVersion(GetMemoriesAction.Request instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected GetMemoriesAction.Request mutateInstance(GetMemoriesAction.Request instance) throws IOException {
        String space = instance.space();
        String aiIndexId = instance.aiIndexId();
        List<String> ids = instance.ids();
        switch (between(0, 2)) {
            case 0 -> space += "x";
            case 1 -> aiIndexId += "x";
            case 2 -> {
                ids = new ArrayList<>(ids);
                ids.add(randomAlphaOfLength(5));
            }
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new GetMemoriesAction.Request(space, aiIndexId, ids);
    }

    public void testValidate() {
        assertNull(createTestInstance().validate());
        assertThat(
            new GetMemoriesAction.Request("", " ", List.of()).validate().getMessage(),
            equalTo(
                "Validation Failed: 1: [space] must not be blank;2: [ai_index_id] must not be blank;"
                    + "3: [ids] must name at least one memory;"
            )
        );
        List<String> ids = new ArrayList<>(IntStream.rangeClosed(1, GetMemoriesAction.MAX_IDS).mapToObj(i -> "m-" + i).toList());
        ids.add("m-1");
        assertNull(new GetMemoriesAction.Request("default", "ops-memory", ids).validate());
        ids.add("one-too-many");
        assertThat(
            new GetMemoriesAction.Request("default", "ops-memory", ids).validate().getMessage(),
            equalTo("Validation Failed: 1: [ids] must not name more than 200 memories;")
        );
    }
}
