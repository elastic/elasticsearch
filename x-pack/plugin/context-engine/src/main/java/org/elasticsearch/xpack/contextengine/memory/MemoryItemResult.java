/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * What a forget or save event request did to one item. A failed item also has an error.
 */
public record MemoryItemResult(String id, String result, @Nullable String error) implements Writeable, ToXContentObject {

    public static final String CREATED = "created";
    public static final String UPDATED = "updated";
    public static final String FORGOTTEN = "forgotten";
    public static final String ALREADY_FORGOTTEN = "already_forgotten";
    public static final String NOT_FOUND = "not_found";
    public static final String FAILED = "failed";

    public MemoryItemResult(String id, String result) {
        this(id, result, null);
    }

    public MemoryItemResult(StreamInput in) throws IOException {
        this(in.readString(), in.readString(), in.readOptionalString());
    }

    public static MemoryItemResult failed(String id, String error) {
        return new MemoryItemResult(id, FAILED, error);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(id);
        out.writeString(result);
        out.writeOptionalString(error);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(SessionMemoryFields.ID.getPreferredName(), id);
        builder.field(SessionMemoryFields.RESULT.getPreferredName(), result);
        if (error != null) {
            builder.field(SessionMemoryFields.ERROR.getPreferredName(), error);
        }
        builder.endObject();
        return builder;
    }
}
