/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.IndexShardTestCase;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.xpack.stateless.IndexShardCacheWarmer;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationPrewarmAction.Request;

import java.util.Set;

import static org.elasticsearch.xpack.stateless.commits.BccBlob.blobNameFromGeneration;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils.randomNonZeroPositiveLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class StatelessPrimaryRelocationTargetServiceTests extends IndexShardTestCase {

    public void testPrewarmRejectsMismatchedTargetAllocationId() throws Exception {
        var indexShard = newShard(true);
        try {
            final var recoverySource = randomBoolean()
                ? RecoverySource.PeerRecoverySource.INSTANCE
                : RecoverySource.ExistingStoreRecoverySource.INSTANCE;
            final var shardRouting = new TestShardRouting.Builder(
                indexShard.shardId(),
                indexShard.routingEntry().currentNodeId(),
                indexShard.routingEntry().primary(),
                indexShard.routingEntry().state()
            ).withAllocationId(indexShard.routingEntry().allocationId())
                .withRecoverySource(recoverySource)
                .withRole(ShardRouting.Role.INDEX_ONLY)
                .build();
            indexShard = reinitShard(indexShard, shardRouting, DiscoveryNodeUtils.create("source-node"));
            indexShard.markAsRecovering("test");

            final var cacheWarmer = mock(IndexShardCacheWarmer.class);
            final var targetService = createTargetService(indexShard, cacheWarmer);
            final var staleAllocationId = randomValueOtherThan(indexShard.routingEntry().allocationId().getId(), UUIDs::randomBase64UUID);
            final var termAndGen = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomNonZeroPositiveLong());
            final var bccBlob = new BlobFileWithLength(
                new BccBlob(blobNameFromGeneration(termAndGen.generation()), termAndGen),
                randomNonNegativeLong()
            );
            final var request = new Request(indexShard.shardId(), staleAllocationId, bccBlob, randomBoolean());

            safeAwaitFailure(IndexShardClosedException.class, Void.class, l -> targetService.handlePrewarmRelocation(request, l));
            verifyNoInteractions(cacheWarmer);
        } finally {
            closeShards(indexShard);
        }
    }

    private StatelessPrimaryRelocationTargetService createTargetService(IndexShard indexShard, IndexShardCacheWarmer cacheWarmer) {
        final var clusterSettings = new ClusterSettings(
            Settings.EMPTY,
            Set.of(
                TransportStatelessPrimaryRelocationAction.SLOW_HANDOFF_THRESHOLD_SETTING,
                TransportStatelessPrimaryRelocationAction.ID_LOOKUP_PREWARM_MAX_SEGMENTS_SETTING
            )
        );
        final var clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);

        final var indexService = mock(IndexService.class);
        when(indexService.getShard(indexShard.shardId().id())).thenReturn(indexShard);

        final var indicesService = mock(IndicesService.class);
        when(indicesService.indexServiceSafe(indexShard.shardId().getIndex())).thenReturn(indexService);

        return new StatelessPrimaryRelocationTargetService(clusterService, threadPool, indicesService, null, cacheWarmer, null);
    }
}
