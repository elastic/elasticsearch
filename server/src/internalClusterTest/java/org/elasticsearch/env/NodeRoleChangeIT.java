/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.env;

import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.gateway.MetadataStateFormat;
import org.elasticsearch.index.Index;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.NodeRoles;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;

/**
 * Nodes used to refuse to start if they had shard data (or index metadata) on disk but lacked the roles that need it, to guard against
 * that data being imported as a dangling index or having cluster metadata wiped on a node that was inadvertently reconfigured. Neither of
 * those concerns applies any more: dangling indices are never auto-imported, and a node only discards its on-disk metadata on receipt of a
 * committed cluster state. These tests verify that nodes can be freely reconfigured, and that no data is lost by doing so.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class NodeRoleChangeIT extends ESIntegTestCase {

    public void testDataNodeCanTemporarilyLoseDataRole() throws Exception {
        internalCluster().startMasterOnlyNode();
        final var nodeNames = internalCluster().startDataOnlyNodes(2);
        final var reconfiguredNode = randomFrom(nodeNames);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        final int docCount = between(1, 20);
        indexRandom(true, indexName, docCount);
        ensureGreen(indexName);
        final Index index = resolveIndex(indexName);

        logger.info("--> restarting [{}] without the data role", reconfiguredNode);
        internalCluster().restartNode(reconfiguredNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.nonDataNode(NodeRoles.dataOnlyNode());
            }
        });

        // The node starts despite having shard data on disk, and does not touch that data.
        final var shardPaths = internalCluster().getInstance(NodeEnvironment.class, reconfiguredNode).indexPaths(index);
        assertTrue(shardPaths.length > 0);
        var foundShardData = false;
        for (Path indexPath : shardPaths) {
            if (Files.isDirectory(indexPath.resolve("0"))) {
                foundShardData = true;
                break;
            }
        }
        assertTrue(Arrays.toString(shardPaths) + " should still hold shard data", foundShardData);

        // The cluster is unaffected: the index metadata is still there and is not imported as a dangling index, and the remaining copy
        // of the shard keeps serving.
        final var clusterService = internalCluster().getCurrentMasterNodeInstance(ClusterService.class);
        assertTrue(clusterService.state().metadata().getProject().hasIndex(indexName));
        assertThat(clusterService.state().metadata().getProject().indices().size(), equalTo(1));
        assertHitCount(prepareSearch(indexName).setSize(0), docCount);

        logger.info("--> restarting [{}] with the data role restored", reconfiguredNode);
        internalCluster().restartNode(reconfiguredNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.dataOnlyNode();
            }
        });

        // The original shard copy is reused, without data loss
        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName).setSize(0), docCount);
    }

    public void testDataNodeCanLoseBothDataAndMasterRoles() throws Exception {
        internalCluster().startMasterOnlyNode();
        final var dataNode = internalCluster().startNode();

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).put("index.routing.allocation.require._name", dataNode).build());
        final int docCount = between(1, 20);
        indexRandom(true, indexName, docCount);
        ensureGreen(indexName);

        logger.info("--> restarting [{}] as a coordinating-only node", dataNode);
        internalCluster().restartNode(dataNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.noRoles();
            }
        });

        // The node rejoined the same cluster and still has its on-disk state
        final var masterMetadata = internalCluster().getCurrentMasterNodeInstance(ClusterService.class).state().metadata();
        final Metadata nodeMetadata = internalCluster().getInstance(ClusterService.class, dataNode).state().metadata();
        assertThat(nodeMetadata.clusterUUID(), equalTo(masterMetadata.clusterUUID()));
        assertTrue(nodeMetadata.clusterUUIDCommitted());

        logger.info("--> restarting [{}] with its original roles", dataNode);
        internalCluster().restartNode(dataNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.dataOnlyNode();
            }
        });

        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName).setSize(0), docCount);
    }

    /**
     * {@code IndicesClusterStateService} is not registered as an applier on nodes without the data role, so such a node does not clean up
     * the on-disk data of an index that is deleted while it is in that state. The data is not leaked forever, however: it is removed
     * (using the index graveyard) once the node starts up again with the data role.
     */
    public void testStaleIndexDataIsCleanedUpWhenDataRoleRestored() throws Exception {
        internalCluster().startMasterOnlyNode();
        final var nodeNames = internalCluster().startDataOnlyNodes(2);
        final var reconfiguredNode = randomFrom(nodeNames);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        indexRandom(true, indexName, between(1, 20));
        ensureGreen(indexName);
        final Index index = resolveIndex(indexName);
        assertBusy(
            () -> internalCluster().getInstances(IndicesService.class)
                .forEach(indicesService -> assertTrue(indicesService.allPendingDanglingIndicesWritten()))
        );

        internalCluster().restartNode(reconfiguredNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.noRoles();
            }
        });
        ensureStableCluster(3);

        final var nodeEnvironment = internalCluster().getInstance(NodeEnvironment.class, reconfiguredNode);
        for (Path indexPath : nodeEnvironment.indexPaths(index)) {
            assertTrue(indexPath + " should hold index metadata", Files.isDirectory(indexPath.resolve(MetadataStateFormat.STATE_DIR_NAME)));
        }

        assertAcked(indicesAdmin().prepareDelete(indexName));

        internalCluster().restartNode(reconfiguredNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.dataOnlyNode();
            }
        });
        ensureStableCluster(3);

        final var restartedNodeEnvironment = internalCluster().getInstance(NodeEnvironment.class, reconfiguredNode);
        assertBusy(() -> {
            for (Path indexPath : restartedNodeEnvironment.indexPaths(index)) {
                assertFalse(indexPath + " should have been removed", Files.exists(indexPath));
            }
        });
    }

    public void testMasterEligibleNodeCanLoseMasterRole() throws Exception {
        final var masterNodes = internalCluster().startMasterOnlyNodes(3);
        internalCluster().startDataOnlyNode();
        final var reconfiguredNode = randomFrom(masterNodes);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);
        final var clusterUUID = internalCluster().getCurrentMasterNodeInstance(ClusterService.class).state().metadata().clusterUUID();

        logger.info("--> restarting [{}] as a coordinating-only node", reconfiguredNode);
        internalCluster().restartNode(reconfiguredNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.noRoles();
            }
        });

        // It joins the same cluster and receives the committed cluster state
        ensureGreen(indexName);
        final var nodeMetadata = internalCluster().getInstance(ClusterService.class, reconfiguredNode).state().metadata();
        assertThat(nodeMetadata.clusterUUID(), equalTo(clusterUUID));
        assertTrue(nodeMetadata.getProject().hasIndex(indexName));

        logger.info("--> restarting [{}] as a master-eligible node again", reconfiguredNode);
        internalCluster().restartNode(reconfiguredNode, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) {
                return NodeRoles.masterOnlyNode();
            }
        });
        ensureGreen(indexName);
        assertThat(
            internalCluster().getInstance(ClusterService.class, reconfiguredNode).state().metadata().clusterUUID(),
            equalTo(clusterUUID)
        );
    }
}
