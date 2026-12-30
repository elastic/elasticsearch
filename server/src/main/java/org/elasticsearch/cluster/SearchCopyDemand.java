/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;

import java.io.IOException;
import java.util.Map;

/**
 * Measured search demand of one shard copy on one node. {@code cpuDemand} is vCPU and {@code threadDemand} is threads.
 */
public record SearchCopyDemand(double cpuDemand, double threadDemand) implements Writeable {

    /** Zero demand returned when a shard has not reported a total, its index is gone, or it has fewer than one replica. */
    public static final SearchCopyDemand NO_DEMAND = new SearchCopyDemand(0d, 0d);

    /**
     * A shard with no demand entry, an index that is gone, or an index whose {@code number_of_replicas} is below one, returns
     * {@link #NO_DEMAND}.
     */
    public static SearchCopyDemand perReplicaDemand(Metadata metadata, Map<ShardId, SearchCopyDemand> perShardDemands, ShardId shardId) {
        final int replicas = metadata.findIndex(shardId.getIndex()).map(IndexMetadata::getNumberOfReplicas).orElse(0);
        if (replicas < 1) {
            return NO_DEMAND;
        }
        final SearchCopyDemand total = perShardDemands.get(shardId);
        if (total == null) {
            return NO_DEMAND;
        }
        return new SearchCopyDemand(total.cpuDemand() / (double) replicas, total.threadDemand() / (double) replicas);
    }

    public SearchCopyDemand {
        assert Double.isFinite(cpuDemand) && cpuDemand >= 0d : "cpuDemand must be finite and non-negative: " + cpuDemand;
        assert Double.isFinite(threadDemand) && threadDemand >= 0d : "threadDemand must be finite and non-negative: " + threadDemand;
    }

    public SearchCopyDemand(StreamInput in) throws IOException {
        this(in.readDouble(), in.readDouble());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeDouble(cpuDemand);
        out.writeDouble(threadDemand);
    }
}
