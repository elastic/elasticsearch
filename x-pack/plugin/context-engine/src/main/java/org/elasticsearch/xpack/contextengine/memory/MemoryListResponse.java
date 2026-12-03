/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The response of the memory read APIs: how many results there are, the results, and where the read stopped when more may follow.
 */
public class MemoryListResponse extends ActionResponse implements ToXContentObject {

    private final List<Map<String, Object>> results;
    @Nullable
    private final Map<String, Object> next;

    public MemoryListResponse(List<Map<String, Object>> results, @Nullable Map<String, Object> next) {
        this.results = results;
        this.next = next;
    }

    public MemoryListResponse(StreamInput in) throws IOException {
        this.results = in.readCollectionAsList(StreamInput::readGenericMap);
        this.next = in.readBoolean() ? in.readGenericMap() : null;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeCollection(results, StreamOutput::writeGenericMap);
        out.writeBoolean(next != null);
        if (next != null) {
            out.writeGenericMap(next);
        }
    }

    public List<Map<String, Object>> results() {
        return results;
    }

    @Nullable
    public Map<String, Object> next() {
        return next;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("count", results.size());
        builder.field("results", results);
        if (next != null) {
            builder.field("next", next);
        }
        builder.endObject();
        return builder;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        MemoryListResponse that = (MemoryListResponse) o;
        return Objects.equals(results, that.results) && Objects.equals(next, that.next);
    }

    @Override
    public int hashCode() {
        return Objects.hash(results, next);
    }
}
