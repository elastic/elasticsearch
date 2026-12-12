/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.coordination;

// trigger repeat pipeline test
import org.elasticsearch.action.admin.cluster.stats.ClusterStatsRequest;
import org.elasticsearch.action.admin.cluster.stats.ClusterStatsResponse;
import org.elasticsearch.action.admin.cluster.stats.TransportClusterStatsAction;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.NodeRoles;

import java.util.List;

import static org.elasticsearch.node.Node.INITIAL_STATE_TIMEOUT_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;

@ESIntegTestCase.ClusterScope(numDataNodes = 0, autoManageMasterNodes = false)
public class InitialClusterStateIT extends ESIntegTestCase {

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(INITIAL_STATE_TIMEOUT_SETTING.getKey(), TimeValue.ZERO)
            .build();
    }

    private static void assertClusterUuid(boolean expectCommitted, String expectedValue) {
        for (String nodeName : internalCluster().getNodeNames()) {
            final Metadata metadata = client(nodeName).admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get().getState().metadata();
            assertEquals(expectCommitted, metadata.clusterUUIDCommitted());
            assertEquals(expectedValue, metadata.clusterUUID());

            final ClusterStatsResponse response = safeAwait(
                listener -> client(nodeName).execute(TransportClusterStatsAction.TYPE, new ClusterStatsRequest(), listener)
            );
            assertEquals(expectedValue, response.getClusterUUID());
        }
    }

    public void testMasterReelectedAfterCoordinatingOnlyRestart() throws Exception {
        final var cluster = internalCluster();
        cluster.setBootstrapMasterNodeIndex(0);
        final String nodeName = cluster.startMasterOnlyNode();
        cluster.validateClusterFormed();

        // Create an index template as an example of something we need to persist across the restart
        final String templateName = "retained-template";
        assertAcked(indicesAdmin().preparePutTemplate(templateName).setPatterns(List.of("retained-*")).get());

        final var originalState = cluster.getInstance(ClusterService.class, nodeName).state();
        assertTrue(originalState.metadata().clusterUUIDCommitted());
        final var originalTemplate = originalState.metadata().getProject().templates().get(templateName);
        assertNotNull(originalTemplate);
        final String nodeId = originalState.nodes().getLocalNodeId();
        final Settings noBootstrap = Settings.builder().putList(ClusterBootstrapService.INITIAL_MASTER_NODES_SETTING.getKey()).build();

        cluster.restartNode(nodeName, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String stoppedNodeName) {
                return NodeRoles.noRoles(noBootstrap);
            }

            @Override
            public boolean validateClusterForming() {
                return false;
            }
        });
        final var coordinatingOnlyState = cluster.getInstance(ClusterService.class, nodeName).state();
        assertFalse(coordinatingOnlyState.nodes().getLocalNode().isMasterNode());
        assertNull(coordinatingOnlyState.nodes().getMasterNodeId());

        // With no bootstrap settings, the node must elect itself using the voting configuration it kept on disk.
        cluster.restartNode(nodeName, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String stoppedNodeName) {
                return NodeRoles.masterOnlyNode(noBootstrap);
            }
        });
        final var recoveredState = cluster.getInstance(ClusterService.class, nodeName).state();
        assertEquals(nodeId, recoveredState.nodes().getMasterNodeId());
        assertEquals(originalState.metadata().clusterUUID(), recoveredState.metadata().clusterUUID());
        assertEquals(originalTemplate, recoveredState.metadata().getProject().templates().get(templateName));
    }

    public void testClusterUuidInInitialClusterState() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);

        try {
            internalCluster().startDataOnlyNode();
            assertClusterUuid(false, Metadata.UNKNOWN_CLUSTER_UUID);

            internalCluster().startMasterOnlyNode();
            internalCluster().validateClusterFormed();

            final var clusterUUID = internalCluster().getCurrentMasterNodeInstance(ClusterService.class).state().metadata().clusterUUID();
            assertNotEquals(Metadata.UNKNOWN_CLUSTER_UUID, clusterUUID);
            assertClusterUuid(true, clusterUUID);

            internalCluster().stopCurrentMasterNode();
            assertClusterUuid(true, clusterUUID);

            internalCluster().restartRandomDataNode(new InternalTestCluster.RestartCallback() {
                @Override
                public boolean validateClusterForming() {
                    return false;
                }
            });
            assertClusterUuid(true, clusterUUID);
        } finally {
            while (true) {
                var node = internalCluster().getRandomNodeName();
                if (node == null) {
                    break;
                }
                assertTrue(internalCluster().stopNode(node));
            }
        }
    }
}
