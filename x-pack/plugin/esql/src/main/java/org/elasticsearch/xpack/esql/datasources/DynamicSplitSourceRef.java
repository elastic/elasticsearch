/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;

/**
 * Coordinates remote pull-based split stealing for multi-node paged reducing scans.
 * Workers carrying this reference read their initial seed splits and then pull
 * subsequent batches from the coordinator broker identified by {@code sessionId}
 * and {@code coordinatorNodeId}.
 */
public record DynamicSplitSourceRef(String sessionId, String coordinatorNodeId, int batchSize, boolean topKBoundRelayEnabled)
    implements
        Writeable {

    public static final TransportVersion ESQL_EXTERNAL_SPLIT_BROKER = TransportVersion.fromName("esql_external_split_broker");
    public static final TransportVersion ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL = TransportVersion.fromName(
        "esql_external_split_broker_ranked_pull"
    );
    public static final TransportVersion ESQL_EXTERNAL_TOPK_BOUND_RELAY = TransportVersion.fromName("esql_external_topk_bound_relay");

    public DynamicSplitSourceRef(String sessionId, String coordinatorNodeId, int batchSize) {
        this(sessionId, coordinatorNodeId, batchSize, false);
    }

    public DynamicSplitSourceRef {
        if (sessionId == null || sessionId.isEmpty()) {
            throw new IllegalArgumentException("sessionId must not be empty");
        }
        if (coordinatorNodeId == null || coordinatorNodeId.isEmpty()) {
            throw new IllegalArgumentException("coordinatorNodeId must not be empty");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1, got " + batchSize);
        }
    }

    public static DynamicSplitSourceRef readFrom(StreamInput in) throws IOException {
        String sessionId = in.readString();
        String coordinatorNodeId = in.readString();
        int batchSize = in.readVInt();
        boolean topKBoundRelayEnabled = in.getTransportVersion().supports(ESQL_EXTERNAL_TOPK_BOUND_RELAY) && in.readBoolean();
        return new DynamicSplitSourceRef(sessionId, coordinatorNodeId, batchSize, topKBoundRelayEnabled);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(sessionId);
        out.writeString(coordinatorNodeId);
        out.writeVInt(batchSize);
        if (out.getTransportVersion().supports(ESQL_EXTERNAL_TOPK_BOUND_RELAY)) {
            out.writeBoolean(topKBoundRelayEnabled);
        }
    }
}
