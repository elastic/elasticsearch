/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License, v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.index.shard.ShardId;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Resolves the search demand to charge to one search copy on one node: the measured demand published for that node and shard,
 * otherwise the per-replica share of the shard ({@code perShardDemands / number_of_replicas}).
 * <p>
 * The resolver is bound to the {@link Metadata} and {@link ClusterInfo} it is constructed with, and the shares it computes are
 * cached and never invalidated. The shard demands and the number of replicas of a shard are not expected to change during the
 * lifetime of one resolver.
 */
public final class SearchCopyDemandResolver {

    /** A zero demand search load returned when the index in question is gone, or has no replicas */
    private static final SearchCopyDemand NO_DEMAND = new SearchCopyDemand(0d, 0d);

    final Map<ShardId, SearchCopyDemand> perReplicaDemands = new ConcurrentHashMap<>();

    private final Metadata metadata;
    private final ClusterInfo clusterInfo;

    public SearchCopyDemandResolver(Metadata metadata, ClusterInfo clusterInfo) {
        this.metadata = metadata;
        this.clusterInfo = clusterInfo;
    }

    /** Measured demand published for this node and shard, otherwise the per-replica share. */
    public SearchCopyDemand resolve(String nodeId, ShardId shardId) {
        // Return the measured search load if it exists
        final SearchCopyDemand measured = clusterInfo.getSearchCopyDemands().get(new ClusterInfo.NodeAndShard(nodeId, shardId));
        if (measured != null) {
            return measured;
        }

        // The copy has no measurement, so charge the per-replica share
        return perReplicaDemand(shardId);
    }

    /**
     * Whether {@code searchCopyDemands} equals the measured demands this resolver was constructed with. Used to assert that a
     * replacement {@link ClusterInfo} does not change the measured demands this resolver relies on.
     */
    public boolean searchCopyDemandsAreUnchanged(Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands) {
        return clusterInfo.getSearchCopyDemands().equals(searchCopyDemands);
    }

    /**
     * Computes the per-replica share of one shard ({@code perShardDemands / number_of_replicas})
     * <p>
     * A shard with no demand entry returns a zero demand.
     * An index that is gone, or whose {@code number_of_replicas} is below one, returns {@link #NO_DEMAND}.
     */
    public SearchCopyDemand perReplicaDemand(ShardId shardId) {
        final SearchCopyDemand cached = perReplicaDemands.get(shardId);
        if (cached != null) {
            return cached;
        }
        final int replicas = metadata.findIndex(shardId.getIndex()).map(IndexMetadata::getNumberOfReplicas).orElse(0);
        final SearchCopyDemand searchCopyDemand;
        if (replicas < 1) {
            searchCopyDemand = NO_DEMAND;
        } else {
            final SearchCopyDemand total = clusterInfo.getPerShardDemands().get(shardId);
            final double cpu = total == null ? 0d : total.cpuDemand();
            final double threads = total == null ? 0d : total.threadDemand();
            searchCopyDemand = new SearchCopyDemand(cpu / (double) replicas, threads / (double) replicas);
        }
        final SearchCopyDemand raced = perReplicaDemands.putIfAbsent(shardId, searchCopyDemand);
        return raced == null ? searchCopyDemand : raced;
    }
}
