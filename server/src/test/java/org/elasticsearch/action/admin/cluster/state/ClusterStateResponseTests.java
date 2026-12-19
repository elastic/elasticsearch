/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.cluster.state;

import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.HashSet;

public class ClusterStateResponseTests extends AbstractWireSerializingTestCase<ClusterStateResponse> {

    @Override
    protected ClusterStateResponse createTestInstance() {
        ClusterName clusterName = new ClusterName(randomAlphaOfLength(4));
        ClusterState clusterState = randomBoolean() ? randomClusterState(clusterName) : null;
        return new ClusterStateResponse(clusterName, clusterState, randomBoolean());
    }

    private static ClusterState randomClusterState(ClusterName clusterName) {
        ClusterState.Builder clusterStateBuilder = ClusterState.builder(clusterName).version(randomNonNegativeLong());
        if (randomBoolean()) {
            final DiscoveryNode masterNode = DiscoveryNodeUtils.builder(randomAlphaOfLength(4))
                .roles(new HashSet<>(DiscoveryNodeRole.roles()))
                .build();
            clusterStateBuilder.nodes(DiscoveryNodes.builder().add(masterNode).masterNodeId(masterNode.getId()).build());
        }
        return clusterStateBuilder.build();
    }

    @Override
    protected ClusterStateResponse mutateInstance(ClusterStateResponse instance) {
        ClusterName clusterName = instance.getClusterName();
        ClusterState clusterState = instance.getState();
        boolean waitForTimedOut = instance.isWaitForTimedOut();
        switch (between(0, 3)) {
            case 0 -> clusterName = randomValueOtherThan(clusterName, () -> new ClusterName(randomAlphaOfLength(4)));
            case 1 -> waitForTimedOut = waitForTimedOut == false;
            case 2 -> {
                if (clusterState == null) {
                    clusterState = randomClusterState(clusterName);
                } else {
                    clusterState = ClusterState.builder(clusterState)
                        .version(randomValueOtherThan(clusterState.version(), () -> randomNonNegativeLong()))
                        .build();
                }
            }
            case 3 -> {
                if (clusterState == null) {
                    clusterState = randomClusterState(clusterName);
                } else {
                    String currentMasterNodeId = clusterState.nodes().getMasterNodeId();
                    final DiscoveryNode masterNode = DiscoveryNodeUtils.builder(
                        randomValueOtherThan(currentMasterNodeId, () -> randomAlphaOfLength(4))
                    ).roles(new HashSet<>(DiscoveryNodeRole.roles())).build();
                    clusterState = ClusterState.builder(clusterState)
                        .nodes(DiscoveryNodes.builder().add(masterNode).masterNodeId(masterNode.getId()).build())
                        .build();
                }
            }
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new ClusterStateResponse(clusterName, clusterState, waitForTimedOut);
    }

    @Override
    protected Writeable.Reader<ClusterStateResponse> instanceReader() {
        return ClusterStateResponse::new;
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        return new NamedWriteableRegistry(ClusterModule.getNamedWriteables());
    }
}
