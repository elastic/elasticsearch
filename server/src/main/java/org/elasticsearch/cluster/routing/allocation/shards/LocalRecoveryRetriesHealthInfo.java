/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.shards;

import org.elasticsearch.cluster.routing.ShardAllocationId;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import java.io.IOException;
import java.util.Map;

/// Unused -- only kept to preserve the deserialization format for [org.elasticsearch.health.node.HealthInfo] and
/// [org.elasticsearch.health.node.UpdateHealthInfoCacheAction.Request]. Safe to delete once that shim is removed,
/// see `transportHasLegacyLocalRetries` in [org.elasticsearch.health.node.HealthInfo].
public record LocalRecoveryRetriesHealthInfo(Map<ShardAllocationId, Integer> localRetries) implements Writeable {

    public static final LocalRecoveryRetriesHealthInfo EMPTY = new LocalRecoveryRetriesHealthInfo(Map.of());

    public LocalRecoveryRetriesHealthInfo {
        localRetries = Map.copyOf(localRetries);
    }

    public LocalRecoveryRetriesHealthInfo(StreamInput in) throws IOException {
        this(in.readMap(ShardAllocationId::new, StreamInput::readVInt));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeMap(localRetries, StreamOutput::writeWriteable, StreamOutput::writeVInt);
    }
}
