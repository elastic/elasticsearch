/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.contextengine;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.core.XPackFeatureUsage;
import org.elasticsearch.xpack.core.XPackField;

import java.io.IOException;
import java.util.Objects;

/**
 * Usage of Context Engine, starting with how many session memories and session events are stored.
 */
public final class ContextEngineFeatureSetUsage extends XPackFeatureUsage {

    public static final TransportVersion CONTEXT_ENGINE_USAGE = TransportVersion.fromName("context_engine_usage");

    private final long sessionMemories;
    private final long sessionEvents;

    public ContextEngineFeatureSetUsage(boolean available, boolean enabled, long sessionMemories, long sessionEvents) {
        super(XPackField.CONTEXT_ENGINE, available, enabled);
        this.sessionMemories = sessionMemories;
        this.sessionEvents = sessionEvents;
    }

    public ContextEngineFeatureSetUsage(StreamInput in) throws IOException {
        super(in);
        this.sessionMemories = in.readVLong();
        this.sessionEvents = in.readVLong();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeVLong(sessionMemories);
        out.writeVLong(sessionEvents);
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return CONTEXT_ENGINE_USAGE;
    }

    public long sessionMemories() {
        return sessionMemories;
    }

    public long sessionEvents() {
        return sessionEvents;
    }

    @Override
    protected void innerXContent(XContentBuilder builder, Params params) throws IOException {
        super.innerXContent(builder, params);
        builder.startObject("memory");
        builder.startObject("session_memories").field("count", sessionMemories).endObject();
        builder.startObject("session_events").field("count", sessionEvents).endObject();
        builder.endObject();
    }

    @Override
    public int hashCode() {
        return Objects.hash(available, enabled, sessionMemories, sessionEvents);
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
        return available == other.available
            && enabled == other.enabled
            && sessionMemories == other.sessionMemories
            && sessionEvents == other.sessionEvents;
    }
}
