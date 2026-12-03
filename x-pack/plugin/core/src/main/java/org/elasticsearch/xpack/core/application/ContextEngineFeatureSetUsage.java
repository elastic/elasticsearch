/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.application;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.core.XPackFeatureUsage;
import org.elasticsearch.xpack.core.XPackField;

import java.io.IOException;
import java.util.Objects;

/**
 * Usage of the Context Engine feature, reported under {@code _xpack/usage}.
 */
public final class ContextEngineFeatureSetUsage extends XPackFeatureUsage {
    public static final TransportVersion CONTEXT_ENGINE_USAGE = TransportVersion.fromName("context_engine_usage");

    private final long userAiIndices;
    private final long managedAiIndices;

    public ContextEngineFeatureSetUsage(StreamInput input) throws IOException {
        super(input);
        userAiIndices = input.readVLong();
        managedAiIndices = input.readVLong();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeVLong(userAiIndices);
        out.writeVLong(managedAiIndices);
    }

    public ContextEngineFeatureSetUsage(boolean available, boolean enabled, long userAiIndices, long managedAiIndices) {
        super(XPackField.CONTEXT_ENGINE, available, enabled);
        this.userAiIndices = userAiIndices;
        this.managedAiIndices = managedAiIndices;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return CONTEXT_ENGINE_USAGE;
    }

    public long userAiIndices() {
        return userAiIndices;
    }

    public long managedAiIndices() {
        return managedAiIndices;
    }

    @Override
    protected void innerXContent(XContentBuilder builder, Params params) throws IOException {
        super.innerXContent(builder, params);
        builder.startObject("ai_indices");
        builder.field("count", userAiIndices + managedAiIndices);
        builder.startObject("user");
        builder.field("count", userAiIndices);
        builder.endObject();
        builder.startObject("managed");
        builder.field("count", managedAiIndices);
        builder.endObject();
        builder.endObject();
    }

    @Override
    public int hashCode() {
        return Objects.hash(available, enabled, userAiIndices, managedAiIndices);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        ContextEngineFeatureSetUsage other = (ContextEngineFeatureSetUsage) obj;
        return Objects.equals(available, other.available)
            && Objects.equals(enabled, other.enabled)
            && Objects.equals(userAiIndices, other.userAiIndices)
            && Objects.equals(managedAiIndices, other.managedAiIndices);
    }
}
