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
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

import java.util.Map;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.Matchers.hasKey;

public class SearchCopyDemandResolverTests extends ESTestCase {

    public void testPerReplicaDemandIsCached() {
        final IndexMetadata index = indexWithReplicas(2, 2);
        final ShardId shard0 = new ShardId(index.getIndex(), 0);
        final ShardId shard1 = new ShardId(index.getIndex(), 1);
        final SearchCopyDemand shard0Total = new SearchCopyDemand(10d, 4d);
        final SearchCopyDemand shard1Total = randomValueOtherThan(
            shard0Total,
            () -> new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true))
        );
        final var searchCopyDemandResolver = searchCopyDemandResolver(index, Map.of(shard0, shard0Total, shard1, shard1Total));

        final SearchCopyDemand share0 = searchCopyDemandResolver.perReplicaDemand(shard0);
        assertThat(share0, equalTo(new SearchCopyDemand(5d, 2d)));
        assertThat(searchCopyDemandResolver.perReplicaDemand(shard0), sameInstance(share0));
        assertThat(searchCopyDemandResolver.perReplicaDemands, not(hasKey(shard1)));

        final SearchCopyDemand share1 = searchCopyDemandResolver.perReplicaDemand(shard1);
        assertThat(share1.cpuDemand(), equalTo(shard1Total.cpuDemand() / 2d));
        assertThat(share1.threadDemand(), equalTo(shard1Total.threadDemand() / 2d));
        assertThat(searchCopyDemandResolver.perReplicaDemand(shard0), sameInstance(share0));
    }

    public void testPerReplicaDemandWithReplicasBelowOne() {
        final int shards = randomIntBetween(1, 3);
        final IndexMetadata index = indexWithReplicas(shards, 0);
        final ShardId shardId = new ShardId(index.getIndex(), randomIntBetween(0, shards - 1));
        final SearchCopyDemand total = new SearchCopyDemand(
            randomDoubleBetween(0.1d, 1_000d, true),
            randomDoubleBetween(0.1d, 1_000d, true)
        );
        final var searchCopyDemandResolver = searchCopyDemandResolver(index, Map.of(shardId, total));

        final SearchCopyDemand share = searchCopyDemandResolver.perReplicaDemand(shardId);
        assertThat(share, equalTo(new SearchCopyDemand(0d, 0d)));
        assertThat(searchCopyDemandResolver.perReplicaDemand(shardId), sameInstance(share));
        assertThat(searchCopyDemandResolver.perReplicaDemands.get(shardId), sameInstance(share));
    }

    public void testPerReplicaDemandWithMissingIndex() {
        final int shards = randomIntBetween(1, 3);
        final IndexMetadata index = indexWithReplicas(shards, randomIntBetween(1, 6));
        final ShardId missing = new ShardId(new Index(randomIdentifier(), randomUUID()), randomIntBetween(0, shards - 1));
        final SearchCopyDemand total = new SearchCopyDemand(
            randomDoubleBetween(0.1d, 1_000d, true),
            randomDoubleBetween(0.1d, 1_000d, true)
        );
        final var searchCopyDemandResolver = searchCopyDemandResolver(index, Map.of(missing, total));

        final SearchCopyDemand share = searchCopyDemandResolver.perReplicaDemand(missing);
        assertThat(share, equalTo(new SearchCopyDemand(0d, 0d)));
        assertThat(searchCopyDemandResolver.perReplicaDemand(missing), sameInstance(share));
        assertThat(searchCopyDemandResolver.perReplicaDemands.get(missing), sameInstance(share));
    }

    public void testResolveReturnsMeasuredDemand() {
        final IndexMetadata index = indexWithReplicas(1, 2);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final String nodeId = randomIdentifier();
        final SearchCopyDemand measured = new SearchCopyDemand(
            randomDoubleBetween(0.1d, 1_000d, true),
            randomDoubleBetween(0.1d, 1_000d, true)
        );
        final var resolver = searchCopyDemandResolver(
            index,
            Map.of(shardId, new SearchCopyDemand(10d, 4d)),
            Map.of(new ClusterInfo.NodeAndShard(nodeId, shardId), measured)
        );

        assertThat(resolver.resolve(nodeId, shardId), sameInstance(measured));
        assertThat(resolver.perReplicaDemands, not(hasKey(shardId)));
    }

    public void testResolveFallsBackToPerReplicaShareWithoutMeasurement() {
        final IndexMetadata index = indexWithReplicas(1, 2);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final String measuredNodeId = randomIdentifier();
        final String otherNodeId = randomValueOtherThan(measuredNodeId, ESTestCase::randomIdentifier);
        final var resolver = searchCopyDemandResolver(
            index,
            Map.of(shardId, new SearchCopyDemand(10d, 4d)),
            Map.of(new ClusterInfo.NodeAndShard(measuredNodeId, shardId), new SearchCopyDemand(1d, 1d))
        );

        assertThat(resolver.resolve(otherNodeId, shardId), equalTo(new SearchCopyDemand(5d, 2d)));
    }

    public void testResolveWithoutAnyDemandReturnsZero() {
        final IndexMetadata index = indexWithReplicas(1, 2);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final var resolver = searchCopyDemandResolver(index, Map.of());

        assertThat(resolver.resolve(randomIdentifier(), shardId), equalTo(new SearchCopyDemand(0d, 0d)));
    }

    public void testResolveWithoutReplicasReturnsZeroEvenWithShardDemand() {
        final IndexMetadata index = indexWithReplicas(1, 0);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final var resolver = searchCopyDemandResolver(index, Map.of(shardId, new SearchCopyDemand(10d, 4d)));

        assertThat(resolver.resolve(randomIdentifier(), shardId), equalTo(new SearchCopyDemand(0d, 0d)));
    }

    private SearchCopyDemandResolver searchCopyDemandResolver(IndexMetadata indexMetadata, Map<ShardId, SearchCopyDemand> perShardDemand) {
        return searchCopyDemandResolver(indexMetadata, perShardDemand, Map.of());
    }

    private SearchCopyDemandResolver searchCopyDemandResolver(
        IndexMetadata indexMetadata,
        Map<ShardId, SearchCopyDemand> perShardDemand,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands
    ) {
        final var clusterInfo = ClusterInfo.builder().perShardDemands(perShardDemand).searchCopyDemands(searchCopyDemands).build();
        return new SearchCopyDemandResolver(metadata(indexMetadata), clusterInfo);
    }

    private static IndexMetadata indexWithReplicas(int shards, int replicas) {
        return IndexMetadata.builder(randomIdentifier()).settings(indexSettings(IndexVersion.current(), shards, replicas)).build();
    }

    private static Metadata metadata(IndexMetadata indexMetadata) {
        return Metadata.builder()
            .projectMetadata(
                Map.of(
                    ProjectId.DEFAULT,
                    ProjectMetadata.builder(ProjectId.DEFAULT).indices(Map.of(indexMetadata.getIndex().getName(), indexMetadata)).build()
                )
            )
            .build();
    }
}
