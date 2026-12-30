/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gateway;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.coordination.CoordinationState;
import org.elasticsearch.cluster.metadata.IndexMetadataVerifier;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.version.CompatibilityVersions;
import org.elasticsearch.cluster.version.CompatibilityVersionsUtils;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.plugins.MetadataUpgrader;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link GatewayMetaState} constructor accepts a lot of arguments.
 * It's not always easy / convenient to construct these dependencies.
 * This class constructor takes far fewer dependencies and constructs usable {@link GatewayMetaState} with 2 restrictions:
 * no metadata upgrade will be performed and no cluster state updaters will be run. This is sufficient for most of the tests.
 */
public class MockGatewayMetaState extends GatewayMetaState {
    private final DiscoveryNode localNode;

    @Nullable // if using a real executor for the asynchronous writes of a master-ineligible data node
    private final ExecutorService dataOnlyPersistedStateExecutor;

    public MockGatewayMetaState(DiscoveryNode localNode, @Nullable ExecutorService dataOnlyPersistedStateExecutor) {
        this.localNode = localNode;
        this.dataOnlyPersistedStateExecutor = dataOnlyPersistedStateExecutor;
    }

    /**
     * Simulates a data-only node writing its first commit synchronously and subsequent commits asynchronously.
     */
    public static CoordinationState.PersistedState newDataOnlyPersistedState(
        CoordinationState.PersistedState diskState,
        ExecutorService executor
    ) {
        // The override below routes disk writes to the simulated disk, so no Lucene writer is needed.
        return new DataOnlyPersistedState(
            null, // only used in writeFirstCommit() which we override
            diskState.getCurrentTerm(),
            diskState.getLastAcceptedState(),
            executor
        ) {
            @Override
            CoordinationState.PersistedState writeFirstCommit(ClusterState committedState) {
                diskState.setCurrentTerm(committedState.term());
                diskState.setLastAcceptedState(committedState);
                return diskState;
            }
        };
    }

    /**
     * Simulates the one disk write that a coordinating-only node may make when it observes a fresher commit.
     */
    public static CoordinationState.PersistedState newCoordinatingOnlyPersistedState(
        CoordinationState.PersistedState diskState,
        Runnable beforeWrite
    ) {
        final var lastAcceptedState = diskState.getLastAcceptedState();
        final var localNode = lastAcceptedState.nodes().getLocalNode();
        final var metadata = lastAcceptedState.metadata();
        final var onDiskState = new PersistedClusterStateService.OnDiskState(
            localNode.getId(),
            null,
            diskState.getCurrentTerm(),
            lastAcceptedState.version(),
            metadata.clusterUUID(),
            metadata.clusterUUIDCommitted(),
            metadata
        );
        final var simulatedDisk = new PersistedClusterStateService(
            new Path[0],
            localNode.getId(),
            NamedXContentRegistry.EMPTY,
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            () -> 0L,
            () -> false
        ) {
            @Override
            void writeFullStateAndLegacyNodeMetadata(long currentTerm, ClusterState clusterState) {
                beforeWrite.run();
                assert currentTerm == diskState.getCurrentTerm();
                // The restart simulator serializes the whole ClusterState, so include the local node for deserialization.
                diskState.setLastAcceptedState(
                    ClusterStateUpdaters.setLocalNode(clusterState, localNode, CompatibilityVersionsUtils.staticCurrent())
                );
            }
        };
        return new CoordinatingOnlyPersistedState(onDiskState, lastAcceptedState, simulatedDisk);
    }

    @Override
    ExecutorService createDataOnlyPersistedStateExecutor(Settings settings, ThreadPool threadPool) {
        return Objects.requireNonNullElseGet(
            dataOnlyPersistedStateExecutor,
            () -> super.createDataOnlyPersistedStateExecutor(settings, threadPool)
        );
    }

    @Override
    Metadata upgradeMetadataForNode(Metadata metadata, IndexMetadataVerifier indexMetadataVerifier, MetadataUpgrader metadataUpgrader) {
        // Metadata upgrade is tested in GatewayMetaStateTests, we override this method to NOP to make mocking easier
        return metadata;
    }

    @Override
    ClusterState prepareInitialClusterState(
        TransportService transportService,
        ClusterService clusterService,
        ClusterState clusterState,
        CompatibilityVersions compatibilityVersions
    ) {
        // Just set localNode here, not to mess with ClusterService and IndicesService mocking
        return ClusterStateUpdaters.setLocalNode(clusterState, localNode, compatibilityVersions);
    }

    public void start(Settings settings, NodeEnvironment nodeEnvironment, NamedXContentRegistry xContentRegistry) {
        final TransportService transportService = mock(TransportService.class);
        when(transportService.getThreadPool()).thenReturn(mock(ThreadPool.class));
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        final MetaStateService metaStateService = mock(MetaStateService.class);
        start(
            settings,
            transportService,
            clusterService,
            metaStateService,
            null,
            null,
            new PersistedClusterStateService(
                nodeEnvironment,
                xContentRegistry,
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                () -> 0L,
                ESTestCase::randomBoolean
            ),
            List.of(),
            CompatibilityVersionsUtils.staticCurrent()
        );
    }
}
