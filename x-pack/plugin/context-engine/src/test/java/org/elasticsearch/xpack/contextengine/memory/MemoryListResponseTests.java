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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class MemoryListResponseTests extends AbstractBWCWireSerializationTestCase<MemoryListResponse> {

    @Override
    protected Writeable.Reader<MemoryListResponse> instanceReader() {
        return MemoryListResponse::new;
    }

    @Override
    protected MemoryListResponse createTestInstance() {
        return new MemoryListResponse(
            randomList(0, 5, () -> Map.<String, Object>of("id", randomAlphaOfLength(5), "seq", randomIntBetween(0, 100))),
            randomBoolean() ? Map.of("id", randomAlphaOfLength(5)) : null
        );
    }

    @Override
    protected MemoryListResponse mutateInstanceForVersion(MemoryListResponse instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected MemoryListResponse mutateInstance(MemoryListResponse instance) throws IOException {
        List<Map<String, Object>> results = new ArrayList<>(instance.results());
        results.add(Map.of("id", randomAlphaOfLength(5)));
        return new MemoryListResponse(results, instance.next());
    }

    public void testToXContent() {
        Map<String, Object> next = new LinkedHashMap<>();
        next.put("revised_at", "2026-11-16T10:00:00.000Z");
        next.put("id", "m-1");
        assertThat(Strings.toString(new MemoryListResponse(List.of(Map.of("id", "m-1")), next)), equalTo("""
            {"count":1,"results":[{"id":"m-1"}],"next":{"revised_at":"2026-11-16T10:00:00.000Z","id":"m-1"}}"""));
        assertThat(Strings.toString(new MemoryListResponse(List.of(), null)), equalTo("""
            {"count":0,"results":[]}"""));
    }
}
