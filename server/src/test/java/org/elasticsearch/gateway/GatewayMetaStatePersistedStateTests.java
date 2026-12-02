/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gateway;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.mockfile.FilterFileSystemProvider;
import org.apache.lucene.tests.store.MockDirectoryWrapper;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.coordination.ApplyCommitRequest;
import org.elasticsearch.cluster.coordination.CoordinationMetadata;
import org.elasticsearch.cluster.coordination.CoordinationMetadata.VotingConfigExclusion;
import org.elasticsearch.cluster.coordination.CoordinationState;
import org.elasticsearch.cluster.coordination.CoordinationStateRejectedException;
import org.elasticsearch.cluster.coordination.ElectionStrategy;
import org.elasticsearch.cluster.coordination.PublishRequest;
import org.elasticsearch.cluster.coordination.StartJoinRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Manifest;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.version.CompatibilityVersionsUtils;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.PathUtilsForTesting;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.NodeMetadata;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.node.Node;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.NodeRoles;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.junit.After;
import org.junit.Before;

import java.io.Closeable;
import java.io.IOError;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.NodeRoles.nonMasterNode;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GatewayMetaStatePersistedStateTests extends ESTestCase {
    private NodeEnvironment nodeEnvironment;
    private ClusterName clusterName;
    private Settings settings;
    private DiscoveryNode localNode;

    @Before
    public void initNodeEnvironment() throws Exception {
        nodeEnvironment = newNodeEnvironment();
        localNode = DiscoveryNodeUtils.builder("node1").roles(Sets.newHashSet(DiscoveryNodeRole.MASTER_ROLE)).build();
        clusterName = new ClusterName(randomAlphaOfLength(10));
        final Settings.Builder settingsBuilder = Settings.builder().put(ClusterName.CLUSTER_NAME_SETTING.getKey(), clusterName.value());
        if (randomBoolean()) {
            settingsBuilder.put(
                PersistedClusterStateService.DOCUMENT_PAGE_SIZE.getKey(),
                ByteSizeValue.ofBytes(randomLongBetween(1, 1024))
            );
        }
        settings = settingsBuilder.build();
    }

    @After
    public void closeNodeEnvironment() throws Exception {
        nodeEnvironment.close();
    }

    private CoordinationState.PersistedState newGatewayPersistedState() {
        final MockGatewayMetaState gateway = new MockGatewayMetaState(localNode, null);
        gateway.start(settings, nodeEnvironment, xContentRegistry());
        final CoordinationState.PersistedState persistedState = gateway.getPersistedState();
        assertThat(persistedState, instanceOf(GatewayMetaState.LucenePersistedState.class));
        return persistedState;
    }

    private CoordinationState.PersistedState maybeNew(CoordinationState.PersistedState persistedState) throws IOException {
        if (randomBoolean()) {
            persistedState.close();
            return newGatewayPersistedState();
        }
        return persistedState;
    }

    public void testInitialState() throws IOException {
        CoordinationState.PersistedState gateway = null;
        try {
            gateway = newGatewayPersistedState();
            ClusterState state = gateway.getLastAcceptedState();
            assertThat(state.getClusterName(), equalTo(clusterName));
            assertTrue(Metadata.isGlobalStateEquals(state.metadata(), Metadata.EMPTY_METADATA));
            assertThat(state.getVersion(), equalTo(Manifest.empty().clusterStateVersion()));
            assertThat(state.getNodes().getLocalNode(), equalTo(localNode));

            long currentTerm = gateway.getCurrentTerm();
            assertThat(currentTerm, equalTo(Manifest.empty().currentTerm()));
        } finally {
            IOUtils.close(gateway);
        }
    }

    public void testSetCurrentTerm() throws IOException {
        CoordinationState.PersistedState gateway = null;
        try {
            gateway = newGatewayPersistedState();

            for (int i = 0; i < randomIntBetween(1, 5); i++) {
                final long currentTerm = randomNonNegativeLong();
                gateway.setCurrentTerm(currentTerm);
                gateway = maybeNew(gateway);
                assertThat(gateway.getCurrentTerm(), equalTo(currentTerm));
            }
        } finally {
            IOUtils.close(gateway);
        }
    }

    private ClusterState createClusterState(long version, Metadata metadata) {
        return ClusterState.builder(clusterName)
            .nodes(DiscoveryNodes.builder().add(localNode).localNodeId(localNode.getId()).build())
            .version(version)
            .metadata(metadata)
            .build();
    }

    private CoordinationMetadata createCoordinationMetadata(long term) {
        CoordinationMetadata.Builder builder = CoordinationMetadata.builder();
        builder.term(term);
        builder.lastAcceptedConfiguration(
            new CoordinationMetadata.VotingConfiguration(Sets.newHashSet(generateRandomStringArray(10, 10, false)))
        );
        builder.lastCommittedConfiguration(
            new CoordinationMetadata.VotingConfiguration(Sets.newHashSet(generateRandomStringArray(10, 10, false)))
        );
        for (int i = 0; i < randomIntBetween(0, 5); i++) {
            builder.addVotingConfigExclusion(new VotingConfigExclusion(randomAlphaOfLength(10), randomAlphaOfLength(10)));
        }

        return builder.build();
    }

    private static IndexMetadata createIndexMetadata(String indexName, int numberOfShards, long version) {
        return IndexMetadata.builder(indexName)
            .settings(indexSettings(IndexVersion.current(), numberOfShards, 0).put(IndexMetadata.SETTING_INDEX_UUID, indexName).build())
            .version(version)
            .build();
    }

    private void assertClusterStateEqual(ClusterState expected, ClusterState actual) {
        assertThat(actual.version(), equalTo(expected.version()));
        assertTrue(Metadata.isGlobalStateEquals(actual.metadata(), expected.metadata()));
        for (IndexMetadata indexMetadata : expected.metadata().getProject()) {
            assertThat(actual.metadata().getProject().index(indexMetadata.getIndex()), equalTo(indexMetadata));
        }
    }

    public void testSetLastAcceptedState() throws IOException {
        CoordinationState.PersistedState gateway = null;
        try {
            gateway = newGatewayPersistedState();
            final long term = randomNonNegativeLong();

            for (int i = 0; i < randomIntBetween(1, 5); i++) {
                final long version = randomNonNegativeLong();
                final String indexName = randomAlphaOfLength(10);
                final IndexMetadata indexMetadata = createIndexMetadata(indexName, randomIntBetween(1, 5), randomNonNegativeLong());
                final Metadata metadata = Metadata.builder()
                    .persistentSettings(Settings.builder().put(randomAlphaOfLength(10), randomAlphaOfLength(10)).build())
                    .coordinationMetadata(createCoordinationMetadata(term))
                    .put(indexMetadata, false)
                    .build();
                ClusterState state = createClusterState(version, metadata);

                gateway.setLastAcceptedState(state);
                gateway = maybeNew(gateway);

                ClusterState lastAcceptedState = gateway.getLastAcceptedState();
                assertClusterStateEqual(state, lastAcceptedState);
            }
        } finally {
            IOUtils.close(gateway);
        }
    }

    public void testSetLastAcceptedStateTermChanged() throws IOException {
        CoordinationState.PersistedState gateway = null;
        try {
            gateway = newGatewayPersistedState();

            final String indexName = randomAlphaOfLength(10);
            final int numberOfShards = randomIntBetween(1, 5);
            final long version = randomNonNegativeLong();
            final long term = randomValueOtherThan(Long.MAX_VALUE, ESTestCase::randomNonNegativeLong);
            final IndexMetadata indexMetadata = createIndexMetadata(indexName, numberOfShards, version);
            final ClusterState state = createClusterState(
                randomNonNegativeLong(),
                Metadata.builder().coordinationMetadata(createCoordinationMetadata(term)).put(indexMetadata, false).build()
            );
            gateway.setLastAcceptedState(state);

            gateway = maybeNew(gateway);
            final long newTerm = randomLongBetween(term + 1, Long.MAX_VALUE);
            final int newNumberOfShards = randomValueOtherThan(numberOfShards, () -> randomIntBetween(1, 5));
            final IndexMetadata newIndexMetadata = createIndexMetadata(indexName, newNumberOfShards, version);
            final ClusterState newClusterState = createClusterState(
                randomNonNegativeLong(),
                Metadata.builder().coordinationMetadata(createCoordinationMetadata(newTerm)).put(newIndexMetadata, false).build()
            );
            gateway.setLastAcceptedState(newClusterState);

            gateway = maybeNew(gateway);
            assertThat(gateway.getLastAcceptedState().metadata().getProject().index(indexName), equalTo(newIndexMetadata));
        } finally {
            IOUtils.close(gateway);
        }
    }

    public void testCurrentTermAndTermAreDifferent() throws IOException {
        CoordinationState.PersistedState gateway = null;
        try {
            gateway = newGatewayPersistedState();

            long currentTerm = randomNonNegativeLong();
            long term = randomValueOtherThan(currentTerm, ESTestCase::randomNonNegativeLong);

            gateway.setCurrentTerm(currentTerm);
            gateway.setLastAcceptedState(
                createClusterState(
                    randomNonNegativeLong(),
                    Metadata.builder().coordinationMetadata(CoordinationMetadata.builder().term(term).build()).build()
                )
            );

            gateway = maybeNew(gateway);
            assertThat(gateway.getCurrentTerm(), equalTo(currentTerm));
            assertThat(gateway.getLastAcceptedState().coordinationMetadata().term(), equalTo(term));
        } finally {
            IOUtils.close(gateway);
        }
    }

    public void testMarkAcceptedConfigAsCommitted() throws IOException {
        CoordinationState.PersistedState gateway = null;
        try {
            gateway = newGatewayPersistedState();

            // generate random coordinationMetadata with different lastAcceptedConfiguration and lastCommittedConfiguration
            CoordinationMetadata coordinationMetadata;
            do {
                coordinationMetadata = createCoordinationMetadata(randomNonNegativeLong());
            } while (coordinationMetadata.getLastAcceptedConfiguration().equals(coordinationMetadata.getLastCommittedConfiguration()));

            ClusterState state = createClusterState(
                randomNonNegativeLong(),
                Metadata.builder().coordinationMetadata(coordinationMetadata).clusterUUID(randomAlphaOfLength(10)).build()
            );
            gateway.setLastAcceptedState(state);

            gateway = maybeNew(gateway);
            assertThat(
                gateway.getLastAcceptedState().getLastAcceptedConfiguration(),
                not(equalTo(gateway.getLastAcceptedState().getLastCommittedConfiguration()))
            );
            gateway.markLastAcceptedStateAsCommitted();

            CoordinationMetadata expectedCoordinationMetadata = CoordinationMetadata.builder(coordinationMetadata)
                .lastCommittedConfiguration(coordinationMetadata.getLastAcceptedConfiguration())
                .build();
            ClusterState expectedClusterState = ClusterState.builder(state)
                .metadata(
                    Metadata.builder()
                        .coordinationMetadata(expectedCoordinationMetadata)
                        .clusterUUID(state.metadata().clusterUUID())
                        .clusterUUIDCommitted(true)
                        .build()
                )
                .build();

            gateway = maybeNew(gateway);
            assertClusterStateEqual(expectedClusterState, gateway.getLastAcceptedState());
            gateway.markLastAcceptedStateAsCommitted();

            gateway = maybeNew(gateway);
            assertClusterStateEqual(expectedClusterState, gateway.getLastAcceptedState());
        } finally {
            IOUtils.close(gateway);
        }
    }

    public void testStatePersistedOnLoad() throws IOException {
        // open LucenePersistedState to make sure that cluster state is written out to each data path
        final PersistedClusterStateService persistedClusterStateService = new PersistedClusterStateService(
            nodeEnvironment,
            xContentRegistry(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            () -> 0L,
            ESTestCase::randomBoolean
        );
        final ClusterState state = createClusterState(
            randomNonNegativeLong(),
            Metadata.builder().clusterUUID(randomAlphaOfLength(10)).build()
        );

        // noinspection EmptyTryBlock
        try (
            GatewayMetaState.LucenePersistedState ignored = new GatewayMetaState.LucenePersistedState(
                persistedClusterStateService,
                42L,
                state
            )
        ) {

        }

        nodeEnvironment.close();

        // verify that the freshest state was rewritten to each data path
        for (Path path : nodeEnvironment.nodeDataPaths()) {
            Settings settings = Settings.builder()
                .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toAbsolutePath())
                .put(Environment.PATH_DATA_SETTING.getKey(), path.toString())
                .build();
            try (NodeEnvironment nodeEnvironment = new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings))) {
                final PersistedClusterStateService newPersistedClusterStateService = new PersistedClusterStateService(
                    nodeEnvironment,
                    xContentRegistry(),
                    new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                    () -> 0L,
                    ESTestCase::randomBoolean
                );
                final PersistedClusterStateService.OnDiskState onDiskState = newPersistedClusterStateService.loadBestOnDiskState();
                assertFalse(onDiskState.empty());
                assertThat(onDiskState.currentTerm, equalTo(42L));
                assertClusterStateEqual(
                    state,
                    ClusterState.builder(ClusterName.DEFAULT)
                        .version(onDiskState.lastAcceptedVersion)
                        .metadata(onDiskState.metadata)
                        .build()
                );
            }
        }
    }

    /**
     * A master-eligible node that restarts without master or data roles uses an in-memory persisted state, but must leave its on-disk state
     * alone before it sees a fresher commit, so that it still has it if it is restarted as master-eligible before then.
     */
    public void testCoordinatingOnlyRestartRetainsOnDiskState() throws IOException {
        final long term = randomLongBetween(1, 1000);
        final CoordinationMetadata coordinationMetadata = createCoordinationMetadata(term);
        final ClusterState state = createClusterState(
            randomLongBetween(1, 1000),
            Metadata.builder().coordinationMetadata(coordinationMetadata).clusterUUID(randomAlphaOfLength(10)).build()
        );

        try (var persistedState = newGatewayPersistedState()) {
            persistedState.setCurrentTerm(term);
            persistedState.setLastAcceptedState(state);
        }

        final DiscoveryNode coordinatingOnlyNode = DiscoveryNodeUtils.builder(localNode.getId()).roles(Set.of()).build();
        final MockGatewayMetaState coordinatingOnlyGateway = new MockGatewayMetaState(coordinatingOnlyNode, null);
        coordinatingOnlyGateway.start(
            Settings.builder().put(settings).put(NodeRoles.noRoles()).build(),
            nodeEnvironment,
            xContentRegistry()
        );
        try (var coordinatingOnlyState = coordinatingOnlyGateway.getPersistedState()) {
            assertThat(coordinatingOnlyState, not(instanceOf(GatewayMetaState.LucenePersistedState.class)));
            assertThat(coordinatingOnlyState, not(instanceOf(GatewayMetaState.AsyncPersistedState.class)));
            assertThat(coordinatingOnlyState.getCurrentTerm(), equalTo(term));
            assertClusterStateEqual(state, coordinatingOnlyState.getLastAcceptedState());
        }

        try (var restartedState = newGatewayPersistedState()) {
            assertThat(restartedState.getCurrentTerm(), equalTo(term));
            assertThat(restartedState.getLastAcceptedState().version(), equalTo(state.version()));
            assertThat(restartedState.getLastAcceptedState().metadata().coordinationMetadata(), equalTo(coordinationMetadata));
            assertThat(restartedState.getLastAcceptedState().metadata().clusterUUID(), equalTo(state.metadata().clusterUUID()));
        }
    }

    public void testCoordinatingOnlyStartupDoesNotCopyNodeIdToEmptyDataPath() throws IOException {
        final Path originalPath = createTempDir();
        final Path newPath = createTempDir();
        final Settings masterSettings = NodeRoles.masterOnlyNode(
            Settings.builder()
                .put(settings)
                .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir())
                .put(Environment.PATH_DATA_SETTING.getKey(), originalPath)
                .put(NodeEnvironment.NODE_ID_SEED_SETTING.getKey(), 0L)
                .build()
        );
        final String nodeId;
        try (var environment = new NodeEnvironment(masterSettings, TestEnvironment.newEnvironment(masterSettings))) {
            nodeId = environment.nodeId();
            final var masterNode = DiscoveryNodeUtils.builder(nodeId).roles(Set.of(DiscoveryNodeRole.MASTER_ROLE)).build();
            try (var gateway = new MockGatewayMetaState(masterNode, null)) {
                gateway.start(masterSettings, environment, xContentRegistry());
                gateway.getPersistedState().setCurrentTerm(1L);
            }
        }

        final Settings coordinatingOnlySettings = NodeRoles.noRoles(
            Settings.builder()
                .put(masterSettings)
                .putList(Environment.PATH_DATA_SETTING.getKey(), originalPath.toString(), newPath.toString())
                .build()
        );
        final var coordinatingOnlyNode = DiscoveryNodeUtils.builder(nodeId).roles(Set.of()).build();
        try (
            var environment = new NodeEnvironment(coordinatingOnlySettings, TestEnvironment.newEnvironment(coordinatingOnlySettings));
            var gateway = new MockGatewayMetaState(coordinatingOnlyNode, null)
        ) {
            assertEquals(nodeId, environment.nodeId());
            gateway.start(coordinatingOnlySettings, environment, xContentRegistry());
            assertEquals(1L, gateway.getPersistedState().getCurrentTerm());
        }

        final Settings newPathOnlySettings = Settings.builder()
            .put(masterSettings)
            .put(Environment.PATH_DATA_SETTING.getKey(), newPath)
            .put(NodeEnvironment.NODE_ID_SEED_SETTING.getKey(), 1L)
            .build();
        try (var environment = new NodeEnvironment(newPathOnlySettings, TestEnvironment.newEnvironment(newPathOnlySettings))) {
            assertNotEquals(nodeId, environment.nodeId());
        }
    }

    public void testCoordinatingOnlyNodeCompactsOnCommitInSameTerm() throws IOException {
        final long term = randomLongBetween(1, 1000);
        assertCoordinatingOnlyNodeCompactsOnCommit(term, term, term);
    }

    public void testCoordinatingOnlyNodeCompactsOnCommitInNewTerm() throws IOException {
        final long term = randomLongBetween(1, 1000);
        assertCoordinatingOnlyNodeCompactsOnCommit(term, term + 1, term + 2);
    }

    public void testCoordinatingOnlyNodeRetainsTermZeroStateUntilCommit() throws IOException {
        assertCoordinatingOnlyNodeCompactsOnCommit(0L, 0L, 1L);
    }

    public void testFreshCoordinatingOnlyNodePersistsNodeIdWithoutBindingClusterUuid() throws IOException {
        for (final Path path : nodeEnvironment.nodeDataPaths()) {
            Files.createDirectories(path.resolve(PersistedClusterStateService.METADATA_DIRECTORY_NAME));
        }
        final var coordinatingOnlyNode = DiscoveryNodeUtils.builder(nodeEnvironment.nodeId()).roles(Set.of()).build();
        final var coordinatingOnlySettings = Settings.builder().put(settings).put(NodeRoles.noRoles()).build();
        final String clusterUuid = randomAlphaOfLength(10);
        try (var gateway = new MockGatewayMetaState(coordinatingOnlyNode, null)) {
            gateway.start(coordinatingOnlySettings, nodeEnvironment, xContentRegistry());
            assertThat(gateway.getPersistedState().getCurrentTerm(), equalTo(0L));
            assertThat(
                PersistedClusterStateService.nodeMetadata(nodeEnvironment.nodeDataPaths()).nodeId(),
                equalTo(coordinatingOnlyNode.getId())
            );
            assertEquals(
                coordinatingOnlyNode.getId(),
                NodeMetadata.FORMAT.loadLatestState(logger, NamedXContentRegistry.EMPTY, nodeEnvironment.nodeDataPaths()).nodeId()
            );
            final var coordinationState = new CoordinationState(
                coordinatingOnlyNode,
                gateway.getPersistedState(),
                ElectionStrategy.DEFAULT_INSTANCE
            );
            final var leader = DiscoveryNodeUtils.create("leader");
            coordinationState.handleStartJoin(new StartJoinRequest(leader, 1L));
            coordinationState.handlePublishRequest(
                new PublishRequest(
                    createClusterState(
                        1L,
                        Metadata.builder().coordinationMetadata(createCoordinationMetadata(1L)).clusterUUID(clusterUuid).build()
                    )
                )
            );
            coordinationState.handleCommit(new ApplyCommitRequest(leader, 1L, 1L));
            final var committedMetadata = coordinationState.getLastAcceptedState().metadata();
            assertTrue(committedMetadata.clusterUUIDCommitted());
            assertEquals(clusterUuid, committedMetadata.clusterUUID());
        }
        try (var gateway = new MockGatewayMetaState(coordinatingOnlyNode, null)) {
            gateway.start(coordinatingOnlySettings, nodeEnvironment, xContentRegistry());
            final var persistedState = gateway.getPersistedState().getLastAcceptedState();
            assertThat(persistedState.metadata().clusterUUID(), equalTo(Metadata.UNKNOWN_CLUSTER_UUID));
            assertFalse(persistedState.metadata().clusterUUIDCommitted());
            assertThat(persistedState.term(), equalTo(0L));
            assertThat(persistedState.version(), equalTo(0L));
        }
    }

    private void assertCoordinatingOnlyNodeCompactsOnCommit(long acceptedTerm, long startupTerm, long commitTerm) throws IOException {
        final boolean newTerm = commitTerm > acceptedTerm;
        final long version = randomLongBetween(2, 1000);
        final var startupState = createClusterState(
            version,
            Metadata.builder()
                .coordinationMetadata(createCoordinationMetadata(acceptedTerm))
                .clusterUUID(randomAlphaOfLength(10))
                .clusterUUIDCommitted(newTerm == false)
                .put(createIndexMetadata("test", 1, 1L), false)
                .build()
        );
        try (var persistedState = newGatewayPersistedState()) {
            persistedState.setCurrentTerm(startupTerm);
            persistedState.setLastAcceptedState(startupState);
        }

        final var disk = new PersistedClusterStateService(
            nodeEnvironment,
            xContentRegistry(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            () -> 0L,
            ESTestCase::randomBoolean
        );
        final Path statePath = disk.getDataPaths()[0].resolve(PersistedClusterStateService.METADATA_DIRECTORY_NAME);
        final long startupGeneration;
        try (var directory = disk.createDirectory(statePath)) {
            startupGeneration = SegmentInfos.getLastCommitGeneration(directory);
        }
        final var coordinatingOnlyNode = DiscoveryNodeUtils.builder(localNode.getId()).roles(Set.of()).build();
        try (var gateway = new MockGatewayMetaState(coordinatingOnlyNode, null)) {
            gateway.start(Settings.builder().put(settings).put(NodeRoles.noRoles()).build(), nodeEnvironment, xContentRegistry());
            final var coordinationState = new CoordinationState(
                coordinatingOnlyNode,
                gateway.getPersistedState(),
                ElectionStrategy.DEFAULT_INSTANCE
            );
            final var leader = DiscoveryNodeUtils.create("leader");
            if (newTerm) {
                coordinationState.handleStartJoin(new StartJoinRequest(leader, commitTerm));
            }

            final var publishedCoordinationMetadata = CoordinationMetadata.builder(startupState.coordinationMetadata())
                .term(coordinationState.getCurrentTerm());
            if (newTerm) {
                // Compaction must also run when handling the commit requires no update to the in-memory state.
                publishedCoordinationMetadata.lastCommittedConfiguration(startupState.getLastAcceptedConfiguration());
            }
            final var publishedState = ClusterState.builder(startupState)
                .version(newTerm ? version - 1 : version + 1)
                .metadata(
                    Metadata.builder(startupState.metadata())
                        .clusterUUIDCommitted(true)
                        .coordinationMetadata(publishedCoordinationMetadata.build())
                )
                .build();
            coordinationState.handlePublishRequest(new PublishRequest(publishedState));
            expectThrows(
                CoordinationStateRejectedException.class,
                () -> coordinationState.handleCommit(new ApplyCommitRequest(leader, publishedState.term(), publishedState.version() + 1))
            );
            final var beforeCommit = disk.loadBestOnDiskState();
            assertThat(beforeCommit.currentTerm, equalTo(startupTerm));
            assertThat(beforeCommit.lastAcceptedVersion, equalTo(version));
            assertTrue(Metadata.isGlobalStateEquals(beforeCommit.metadata, startupState.metadata()));
            assertNotNull(beforeCommit.metadata.getProject().index("test"));
            try (var directory = disk.createDirectory(statePath)) {
                assertThat(SegmentInfos.getLastCommitGeneration(directory), equalTo(startupGeneration));
            }

            coordinationState.handleCommit(new ApplyCommitRequest(leader, publishedState.term(), publishedState.version()));
            assertThat(coordinationState.getLastAcceptedState().version(), equalTo(publishedState.version()));
            assertThat(coordinationState.getLastCommittedConfiguration(), equalTo(publishedState.getLastAcceptedConfiguration()));
            assertNotNull(coordinationState.getLastAcceptedState().metadata().getProject().index("test"));
        }

        try (var restartedState = newGatewayPersistedState()) {
            assertThat(restartedState.getCurrentTerm(), equalTo(startupTerm));
            final var compacted = restartedState.getLastAcceptedState();
            assertThat(compacted.term(), equalTo(acceptedTerm));
            assertThat(compacted.version(), equalTo(version));
            assertThat(compacted.getLastAcceptedConfiguration(), equalTo(GatewayMetaState.STALE_STATE_CONFIGURATION));
            assertThat(compacted.getLastCommittedConfiguration(), equalTo(GatewayMetaState.STALE_STATE_CONFIGURATION));
            final boolean hasNonzeroStartupTerm = startupTerm != 0L;
            assertEquals(hasNonzeroStartupTerm, compacted.metadata().clusterUUIDCommitted());
            assertEquals(
                hasNonzeroStartupTerm ? startupState.metadata().clusterUUID() : Metadata.UNKNOWN_CLUSTER_UUID,
                compacted.metadata().clusterUUID()
            );
            assertTrue(compacted.metadata().getProject().indices().isEmpty());
            assertTrue(compacted.coordinationMetadata().getVotingConfigExclusions().isEmpty());
        }
    }

    public void testDataOnlyNodePersistence() throws Exception {
        final List<Closeable> cleanup = new ArrayList<>(2);

        try {
            DiscoveryNode localNode = DiscoveryNodeUtils.builder("node1").roles(Sets.newHashSet(DiscoveryNodeRole.DATA_ROLE)).build();
            Settings settings = Settings.builder()
                .put(ClusterName.CLUSTER_NAME_SETTING.getKey(), clusterName.value())
                .put(nonMasterNode())
                .put(Node.NODE_NAME_SETTING.getKey(), "test")
                .build();
            TestThreadPool threadPool = new TestThreadPool("testMarkAcceptedConfigAsCommittedOnDataOnlyNode");
            cleanup.add(() -> ThreadPool.terminate(threadPool, SAFE_AWAIT_TIMEOUT.seconds(), TimeUnit.SECONDS));
            // a single thread, as in production, tracked so that we can wait for all the async writes to complete
            final ExecutorService asyncWriteExecutor = EsExecutors.newFixed(
                "async-persisted-state-writes",
                1,
                1,
                EsExecutors.daemonThreadFactory("test", "async-persisted-state-writes"),
                threadPool.getThreadContext(),
                EsExecutors.TaskTrackingConfig.DO_NOT_TRACK
            );
            cleanup.add(() -> ThreadPool.terminate(asyncWriteExecutor, SAFE_AWAIT_TIMEOUT.seconds(), TimeUnit.SECONDS));
            final TrackingExecutor trackingExecutor = new TrackingExecutor(asyncWriteExecutor);
            final MockGatewayMetaState gateway = new MockGatewayMetaState(localNode, trackingExecutor);
            cleanup.add(gateway);
            final TransportService transportService = mock(TransportService.class);
            when(transportService.getThreadPool()).thenReturn(threadPool);
            ClusterService clusterService = mock(ClusterService.class);
            when(clusterService.getClusterSettings()).thenReturn(
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
            );
            final PersistedClusterStateService persistedClusterStateService = new PersistedClusterStateService(
                nodeEnvironment,
                xContentRegistry(),
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                () -> 0L,
                ESTestCase::randomBoolean
            );
            gateway.start(
                settings,
                transportService,
                clusterService,
                new MetaStateService(nodeEnvironment, xContentRegistry()),
                null,
                null,
                persistedClusterStateService,
                List.of(),
                CompatibilityVersionsUtils.staticCurrent()
            );
            final CoordinationState.PersistedState persistedState = gateway.getPersistedState();
            assertThat(persistedState, instanceOf(GatewayMetaState.AsyncPersistedState.class));

            // generate random coordinationMetadata with different lastAcceptedConfiguration and lastCommittedConfiguration
            CoordinationMetadata coordinationMetadata;
            do {
                coordinationMetadata = createCoordinationMetadata(randomNonNegativeLong());
            } while (coordinationMetadata.getLastAcceptedConfiguration().equals(coordinationMetadata.getLastCommittedConfiguration()));

            ClusterState state = createClusterState(
                randomNonNegativeLong(),
                Metadata.builder().coordinationMetadata(coordinationMetadata).clusterUUID(randomAlphaOfLength(10)).build()
            );
            persistedState.setCurrentTerm(state.term());
            persistedState.setLastAcceptedState(state);
            trackingExecutor.awaitAllTasksComplete();

            assertThat(
                persistedState.getLastAcceptedState().getLastAcceptedConfiguration(),
                not(equalTo(persistedState.getLastAcceptedState().getLastCommittedConfiguration()))
            );
            CoordinationMetadata persistedCoordinationMetadata = persistedClusterStateService.loadBestOnDiskState(false).metadata
                .coordinationMetadata();
            assertThat(persistedCoordinationMetadata.getLastAcceptedConfiguration(), equalTo(GatewayMetaState.STALE_STATE_CONFIGURATION));
            assertThat(persistedCoordinationMetadata.getLastCommittedConfiguration(), equalTo(GatewayMetaState.STALE_STATE_CONFIGURATION));

            persistedState.markLastAcceptedStateAsCommitted();
            trackingExecutor.awaitAllTasksComplete();

            CoordinationMetadata expectedCoordinationMetadata = CoordinationMetadata.builder(coordinationMetadata)
                .lastCommittedConfiguration(coordinationMetadata.getLastAcceptedConfiguration())
                .build();
            ClusterState expectedClusterState = ClusterState.builder(state)
                .metadata(
                    Metadata.builder()
                        .coordinationMetadata(expectedCoordinationMetadata)
                        .clusterUUID(state.metadata().clusterUUID())
                        .clusterUUIDCommitted(true)
                        .build()
                )
                .build();

            assertClusterStateEqual(expectedClusterState, persistedState.getLastAcceptedState());
            persistedCoordinationMetadata = persistedClusterStateService.loadBestOnDiskState(false).metadata.coordinationMetadata();
            assertThat(persistedCoordinationMetadata.getLastAcceptedConfiguration(), equalTo(GatewayMetaState.STALE_STATE_CONFIGURATION));
            assertThat(persistedCoordinationMetadata.getLastCommittedConfiguration(), equalTo(GatewayMetaState.STALE_STATE_CONFIGURATION));
            assertTrue(persistedClusterStateService.loadBestOnDiskState(false).metadata.clusterUUIDCommitted());

            // generate a series of updates and check if batching works
            final String indexName = randomAlphaOfLength(10);
            long currentTerm = state.term();
            boolean wroteState = false;
            final int iterations = randomIntBetween(1, 1000);
            for (int i = 0; i < iterations; i++) {
                final boolean mustWriteState = wroteState == false && i == iterations - 1;
                if (rarely() && mustWriteState == false) {
                    // bump term
                    currentTerm = currentTerm + (rarely() ? randomIntBetween(1, 5) : 0L);
                    persistedState.setCurrentTerm(currentTerm);
                } else {
                    // update cluster state
                    final int numberOfShards = randomIntBetween(1, 5);
                    final long term = Math.min(state.term() + (rarely() ? randomIntBetween(1, 5) : 0L), currentTerm);
                    final IndexMetadata indexMetadata = createIndexMetadata(indexName, numberOfShards, i);
                    state = createClusterState(
                        state.version() + 1,
                        Metadata.builder().coordinationMetadata(createCoordinationMetadata(term)).put(indexMetadata, false).build()
                    );
                    persistedState.setLastAcceptedState(state);
                    wroteState = true;
                }
            }
            assertTrue(wroteState); // must write it at least once
            assertEquals(currentTerm, persistedState.getCurrentTerm());
            assertClusterStateEqual(state, persistedState.getLastAcceptedState());
            trackingExecutor.awaitAllTasksComplete();

            gateway.close();
            assertTrue(cleanup.remove(gateway));

            try (CoordinationState.PersistedState reloadedPersistedState = newGatewayPersistedState()) {
                assertEquals(currentTerm, reloadedPersistedState.getCurrentTerm());
                assertClusterStateEqual(
                    GatewayMetaState.AsyncPersistedState.resetVotingConfiguration(state),
                    reloadedPersistedState.getLastAcceptedState()
                );
                assertNotNull(reloadedPersistedState.getLastAcceptedState().metadata().getProject().index(indexName));
            }
        } finally {
            IOUtils.close(cleanup);
        }
    }

    /**
     * Runs tasks on a delegate executor, tracking how many have been submitted but not yet completed, and checking that there is never
     * more than one task submitted that has not yet started to run.
     */
    private static class TrackingExecutor extends AbstractExecutorService {
        private final ExecutorService delegate;
        private final AtomicInteger queuedTasks = new AtomicInteger();
        private final AtomicInteger incompleteTasks = new AtomicInteger();

        @SuppressForbidden(reason = "delegates to an executor that properly rethrows errors")
        TrackingExecutor(ExecutorService delegate) {
            this.delegate = delegate;
        }

        @Override
        public void execute(Runnable command) {
            assertEquals("update task already queued", 0, queuedTasks.getAndIncrement());
            incompleteTasks.incrementAndGet();
            boolean submitted = false;
            try {
                delegate.execute(() -> {
                    queuedTasks.decrementAndGet();
                    try {
                        command.run();
                    } finally {
                        incompleteTasks.decrementAndGet();
                    }
                });
                submitted = true;
            } finally {
                if (submitted == false) {
                    queuedTasks.decrementAndGet();
                    incompleteTasks.decrementAndGet();
                }
            }
        }

        void awaitAllTasksComplete() throws Exception {
            assertBusy(() -> assertEquals("incomplete tasks", 0, incompleteTasks.get()), 30, TimeUnit.SECONDS);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public List<Runnable> shutdownNow() {
            return delegate.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return delegate.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return delegate.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.awaitTermination(timeout, unit);
        }
    }

    public void testStatePersistenceWithIOIssues() throws IOException {
        final AtomicReference<Double> ioExceptionRate = new AtomicReference<>(0.01d);
        final List<MockDirectoryWrapper> list = new ArrayList<>();
        final PersistedClusterStateService persistedClusterStateService = new PersistedClusterStateService(
            nodeEnvironment,
            xContentRegistry(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
            () -> 0L,
            ESTestCase::randomBoolean
        ) {
            @Override
            protected Directory createDirectory(Path path) {
                final MockDirectoryWrapper wrapper = newMockFSDirectory(path);
                wrapper.setAllowRandomFileNotFoundException(randomBoolean());
                wrapper.setRandomIOExceptionRate(ioExceptionRate.get());
                wrapper.setRandomIOExceptionRateOnOpen(ioExceptionRate.get());
                list.add(wrapper);
                return wrapper;
            }

            @Override
            CheckedBiConsumer<Path, DirectoryReader, IOException> getAssertOnCommit() {
                // IO issues might prevent reloading the state to verify that it round-trips
                return null;
            }
        };
        ClusterState state = createClusterState(randomNonNegativeLong(), Metadata.builder().clusterUUID(randomAlphaOfLength(10)).build());
        long currentTerm = 42L;
        try (
            GatewayMetaState.LucenePersistedState persistedState = new GatewayMetaState.LucenePersistedState(
                persistedClusterStateService,
                currentTerm,
                state
            )
        ) {

            try {
                if (randomBoolean()) {
                    final ClusterState newState = createClusterState(
                        randomNonNegativeLong(),
                        Metadata.builder().clusterUUID(randomAlphaOfLength(10)).build()
                    );
                    persistedState.setLastAcceptedState(newState);
                    state = newState;
                } else {
                    final long newTerm = currentTerm + 1;
                    persistedState.setCurrentTerm(newTerm);
                    currentTerm = newTerm;
                }
            } catch (IOError | Exception e) {
                assertNotNull(ExceptionsHelper.unwrap(e, IOException.class));
            }

            ioExceptionRate.set(0.0d);
            for (MockDirectoryWrapper wrapper : list) {
                wrapper.setRandomIOExceptionRate(ioExceptionRate.get());
                wrapper.setRandomIOExceptionRateOnOpen(ioExceptionRate.get());
            }

            for (int i = between(1, 5); 0 <= i; i--) {
                if (randomBoolean()) {
                    final long version = randomNonNegativeLong();
                    final String indexName = randomAlphaOfLength(10);
                    final IndexMetadata indexMetadata = createIndexMetadata(indexName, randomIntBetween(1, 5), randomNonNegativeLong());
                    final Metadata metadata = Metadata.builder()
                        .persistentSettings(Settings.builder().put(randomAlphaOfLength(10), randomAlphaOfLength(10)).build())
                        .coordinationMetadata(createCoordinationMetadata(1L))
                        .put(indexMetadata, false)
                        .build();
                    state = createClusterState(version, metadata);
                    persistedState.setLastAcceptedState(state);
                } else {
                    currentTerm += 1;
                    persistedState.setCurrentTerm(currentTerm);
                }
            }

            assertEquals(state, persistedState.getLastAcceptedState());
            assertEquals(currentTerm, persistedState.getCurrentTerm());

        } catch (IOError | Exception e) {
            if (ioExceptionRate.get() == 0.0d) {
                throw e;
            }
            assertNotNull(ExceptionsHelper.unwrap(e, IOException.class));
            return;
        }

        nodeEnvironment.close();

        // verify that the freshest state was rewritten to each data path
        for (Path path : nodeEnvironment.nodeDataPaths()) {
            Settings settings = Settings.builder()
                .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toAbsolutePath())
                .put(Environment.PATH_DATA_SETTING.getKey(), path.toString())
                .build();
            try (NodeEnvironment nodeEnvironment = new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings))) {
                final PersistedClusterStateService newPersistedClusterStateService = new PersistedClusterStateService(
                    nodeEnvironment,
                    xContentRegistry(),
                    new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                    () -> 0L,
                    ESTestCase::randomBoolean
                ) {
                    @Override
                    CheckedBiConsumer<Path, DirectoryReader, IOException> getAssertOnCommit() {
                        // IO issues might prevent reloading the state to verify that it round-trips
                        return null;
                    }
                };
                final PersistedClusterStateService.OnDiskState onDiskState = newPersistedClusterStateService.loadBestOnDiskState();
                assertFalse(onDiskState.empty());
                assertThat(onDiskState.currentTerm, equalTo(currentTerm));
                assertClusterStateEqual(
                    state,
                    ClusterState.builder(ClusterName.DEFAULT)
                        .version(onDiskState.lastAcceptedVersion)
                        .metadata(onDiskState.metadata)
                        .build()
                );
            }
        }
    }

    public void testStatePersistenceWithFatalError() throws IOException {
        long currentTerm = 42L;
        ClusterState state = createClusterState(randomNonNegativeLong(), Metadata.builder().clusterUUID(randomAlphaOfLength(10)).build());

        final AtomicBoolean throwError = new AtomicBoolean();
        final AtomicBoolean openedFile = new AtomicBoolean();
        PathUtilsForTesting.installMock(new FilterFileSystemProvider("throwerror://", PathUtils.getDefaultFileSystem()) {
            @Override
            public OutputStream newOutputStream(Path path, OpenOption... options) throws IOException {
                if (throwError.get() && path.getFileName().toString().startsWith("pending_segments_")) {
                    openedFile.set(true);
                    if (randomBoolean()) {
                        throw randomBoolean() ? new TestTragicError() : new TestComedicError();
                    }
                }
                return super.newOutputStream(path, options);
            }
        }.getFileSystem(null));

        final Path[] dataPaths;
        try (NodeEnvironment nodeEnvironment = newNodeEnvironment()) { // a new node environment is needed to pick up the fake filesystem
            dataPaths = nodeEnvironment.nodeDataPaths();
            try (
                GatewayMetaState.LucenePersistedState persistedState = new GatewayMetaState.LucenePersistedState(
                    new PersistedClusterStateService(
                        nodeEnvironment,
                        xContentRegistry(),
                        new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                        () -> 0L,
                        ESTestCase::randomBoolean
                    ),
                    currentTerm,
                    state
                )
            ) {
                throwError.set(true);
                for (int i = between(1, 5); 0 <= i; i--) {
                    if (randomBoolean()) {
                        final ClusterState newState = createClusterState(
                            randomNonNegativeLong(),
                            Metadata.builder()
                                .clusterUUID(randomAlphaOfLength(10))
                                .coordinationMetadata(CoordinationMetadata.builder().term(currentTerm).build())
                                .build()
                        );
                        try {
                            persistedState.setLastAcceptedState(newState);
                            state = newState;
                        } catch (TestTragicError | TestComedicError e) {
                            logger.info("--> test error", e);
                            // ok
                        }
                    } else {
                        final long newTerm = currentTerm + 1;
                        try {
                            persistedState.setCurrentTerm(newTerm);
                            currentTerm = newTerm;
                        } catch (TestTragicError | TestComedicError e) {
                            logger.info("--> test error", e);
                            // ok
                        }
                    }
                }

                assertEquals(state, persistedState.getLastAcceptedState());
                assertEquals(currentTerm, persistedState.getCurrentTerm());
            }
        } finally {
            PathUtilsForTesting.teardown();
        }
        assertTrue(openedFile.get()); // make sure we had opportunity to throw an error

        nodeEnvironment.close();

        for (Path path : dataPaths) {
            Settings settings = Settings.builder()
                .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toAbsolutePath())
                .put(Environment.PATH_DATA_SETTING.getKey(), path.toString())
                .build();
            try (NodeEnvironment nodeEnvironment = new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings))) {
                final PersistedClusterStateService newPersistedClusterStateService = new PersistedClusterStateService(
                    nodeEnvironment,
                    xContentRegistry(),
                    new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                    () -> 0L,
                    ESTestCase::randomBoolean
                );
                final PersistedClusterStateService.OnDiskState onDiskState = newPersistedClusterStateService.loadBestOnDiskState();
                assertFalse("loaded state from " + path, onDiskState.empty());
                assertThat(onDiskState.currentTerm, equalTo(currentTerm));
                assertClusterStateEqual(
                    state,
                    ClusterState.builder(ClusterName.DEFAULT)
                        .version(onDiskState.lastAcceptedVersion)
                        .metadata(onDiskState.metadata)
                        .build()
                );
            }
        }
    }

    /**
     * An {@link Error} which is tragic.
     */
    private static final class TestTragicError extends VirtualMachineError {
        TestTragicError() {
            super("test tragic error");
        }
    }

    /**
     * An {@link Error} which is not tragic.
     */
    private static final class TestComedicError extends Error {
        TestComedicError() {
            super("test comedic error");
        }
    }
}
