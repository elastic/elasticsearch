/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.AbstractTransportRequest;

import java.io.IOException;
import java.util.Map;

/**
 * Worker-to-coordinator RPC requesting the next batch of splits for a hop of a multi-node paged
 * reducing query.
 */
public class NextExternalSplitsRequest extends AbstractTransportRequest {

    private final String sessionId;
    private final String hopSessionId;
    private final int maxSplits;

    public NextExternalSplitsRequest(String sessionId, String hopSessionId, int maxSplits) {
        this.sessionId = requireNonEmpty(sessionId, "sessionId");
        this.hopSessionId = requireNonEmpty(hopSessionId, "hopSessionId");
        if (maxSplits < 1) {
            throw new IllegalArgumentException("maxSplits must be >= 1, got " + maxSplits);
        }
        this.maxSplits = maxSplits;
    }

    public NextExternalSplitsRequest(StreamInput in) throws IOException {
        super(in);
        this.sessionId = requireNonEmpty(in.readString(), "sessionId");
        this.hopSessionId = requireNonEmpty(in.readString(), "hopSessionId");
        int max = in.readVInt();
        if (max < 1) {
            throw new IllegalArgumentException("maxSplits must be >= 1, got " + max);
        }
        this.maxSplits = max;
    }

    private static String requireNonEmpty(String value, String name) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return value;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(sessionId);
        out.writeString(hopSessionId);
        out.writeVInt(maxSplits);
    }

    @Override
    public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        return new CancellableTask(id, type, action, "next_external_splits[" + sessionId + "/" + hopSessionId + "]", parentTaskId, headers);
    }

    public String sessionId() {
        return sessionId;
    }

    public String hopSessionId() {
        return hopSessionId;
    }

    public int maxSplits() {
        return maxSplits;
    }
}
