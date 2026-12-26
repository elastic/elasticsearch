/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gateway;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.coordination.CoordinationMetadata;
import org.elasticsearch.cluster.coordination.CoordinationState.PersistedState;
import org.elasticsearch.cluster.coordination.InMemoryPersistedState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadataVerifier;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.version.CompatibilityVersions;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugins.ClusterCoordinationPlugin;
import org.elasticsearch.plugins.MetadataUpgrader;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static org.elasticsearch.common.util.concurrent.EsExecutors.daemonThreadFactory;

/**
 * Loads (and maybe upgrades) cluster metadata at startup, and persistently stores cluster metadata for future restarts.
 *
 * When started, ensures that this version is compatible with the state stored on disk, and performs a state upgrade if necessary. Note that
 * the state being loaded when constructing the instance of this class is not necessarily the state that will be used as {@link
 * ClusterState#metadata()} because it might be stale or incomplete. Master-eligible nodes must perform an election to find a complete and
 * non-stale state, and master-ineligible nodes receive the real cluster state from the elected master after joining the cluster.
 */
public class GatewayMetaState implements Closeable {

    /**
     * Fake node ID for a voting configuration written by a master-ineligible node to indicate that its on-disk state cannot be used to
     * start as master. If the node restarts as master-eligible, it cannot win an election until it has received a fresh cluster state.
     */
    public static final String STALE_STATE_CONFIG_NODE_ID = "STALE_STATE_CONFIG";
    static final CoordinationMetadata.VotingConfiguration STALE_STATE_CONFIGURATION = new CoordinationMetadata.VotingConfiguration(
        Collections.singleton(STALE_STATE_CONFIG_NODE_ID)
    );

    // Set by calling start()
    private final SetOnce<PersistedState> persistedState = new SetOnce<>();

    public PersistedState getPersistedState() {
        final PersistedState persistedState = this.persistedState.get();
        assert persistedState != null : "not started";
        return persistedState;
    }

    public Metadata getMetadata() {
        return getPersistedState().getLastAcceptedState().metadata();
    }

    public void start(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        MetaStateService metaStateService,
        IndexMetadataVerifier indexMetadataVerifier,
        MetadataUpgrader metadataUpgrader,
        PersistedClusterStateService persistedClusterStateService,
        List<ClusterCoordinationPlugin> clusterCoordinationPlugins,
        CompatibilityVersions compatibilityVersions
    ) {
        assert persistedState.get() == null : "should only start once, but already have " + persistedState.get();
        try {
            persistedState.set(
                createPersistedState(
                    settings,
                    transportService,
                    clusterService,
                    metaStateService,
                    indexMetadataVerifier,
                    metadataUpgrader,
                    persistedClusterStateService,
                    clusterCoordinationPlugins,
                    compatibilityVersions
                )
            );
        } catch (IOException e) {
            throw new ElasticsearchException("failed to load metadata", e);
        }
    }

    private PersistedState createPersistedState(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        MetaStateService metaStateService,
        IndexMetadataVerifier indexMetadataVerifier,
        MetadataUpgrader metadataUpgrader,
        PersistedClusterStateService persistedClusterStateService,
        List<ClusterCoordinationPlugin> clusterCoordinationPlugins,
        CompatibilityVersions compatibilityVersions
    ) throws IOException {
        final var persistedStateFactories = clusterCoordinationPlugins.stream()
            .map(ClusterCoordinationPlugin::getPersistedStateFactory)
            .flatMap(Optional::stream)
            .toList();

        if (persistedStateFactories.size() > 1) {
            throw new IllegalStateException("multiple persisted-state factories found: " + persistedStateFactories);
        }

        if (persistedStateFactories.size() == 1) {
            return persistedStateFactories.get(0).createPersistedState(settings, transportService, persistedClusterStateService);
        }

        if (DiscoveryNode.isMasterNode(settings)) {
            return createMasterEligiblePersistedState(
                settings,
                transportService,
                clusterService,
                metaStateService,
                indexMetadataVerifier,
                metadataUpgrader,
                persistedClusterStateService,
                compatibilityVersions
            );
        }
        if (DiscoveryNode.canContainData(settings)) {
            return createDataOnlyPersistedState(
                settings,
                transportService,
                clusterService,
                metaStateService,
                persistedClusterStateService,
                compatibilityVersions
            );
        }

        return createCoordinatingOnlyPersistedState(
            settings,
            transportService,
            clusterService,
            metaStateService,
            persistedClusterStateService,
            compatibilityVersions
        );
    }

    private PersistedState createMasterEligiblePersistedState(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        MetaStateService metaStateService,
        IndexMetadataVerifier indexMetadataVerifier,
        MetadataUpgrader metadataUpgrader,
        PersistedClusterStateService persistedClusterStateService,
        CompatibilityVersions compatibilityVersions
    ) throws IOException {
        final PersistedClusterStateService.OnDiskState onDiskState = persistedClusterStateService.loadBestOnDiskState();

        final ClusterState clusterState = prepareInitialClusterState(
            transportService,
            clusterService,
            ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.get(settings))
                .version(onDiskState.lastAcceptedVersion)
                .metadata(upgradeMetadataForNode(onDiskState.metadata, indexMetadataVerifier, metadataUpgrader))
                .build(),
            compatibilityVersions
        );
        final var persistedState = new LucenePersistedState(persistedClusterStateService, onDiskState.currentTerm, clusterState);
        boolean success = false;
        try {
            if (DiscoveryNode.canContainData(settings)) {
                metaStateService.unreferenceAll(); // unreference legacy files (only keep them for dangling indices functionality)
            } else {
                metaStateService.deleteAll(); // delete legacy files
            }
            persistedClusterStateService.writeLegacyNodeMetadata(clusterState);
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(persistedState);
            }
        }

        return persistedState;
    }

    private PersistedState createDataOnlyPersistedState(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        MetaStateService metaStateService,
        PersistedClusterStateService persistedClusterStateService,
        CompatibilityVersions compatibilityVersions
    ) throws IOException {
        // Load the full on-disk state, which ensures no corruption and overall readability but does not perform any validation or upgrades
        // of settings or other metadata.
        final var onDiskState = persistedClusterStateService.loadBestOnDiskState();

        // Retain the cluster identity and last accepted term/version needed to rejoin. The master supplies everything else.
        // This skeleton state is never written to disk.
        final ClusterState clusterState = prepareInitialClusterState(
            transportService,
            clusterService,
            ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.get(settings))
                .version(onDiskState.lastAcceptedVersion)
                .metadata(
                    Metadata.builder()
                        .clusterUUID(onDiskState.metadata.clusterUUID())
                        .clusterUUIDCommitted(onDiskState.metadata.clusterUUIDCommitted())
                        .coordinationMetadata(
                            CoordinationMetadata.builder()
                                .term(onDiskState.metadata.coordinationMetadata().term())
                                .lastAcceptedConfiguration(STALE_STATE_CONFIGURATION)
                                .lastCommittedConfiguration(STALE_STATE_CONFIGURATION)
                                .build()
                        )
                )
                .build(),
            compatibilityVersions
        );
        metaStateService.unreferenceAll(); // unreference legacy files (only keep them for dangling indices functionality)

        // If there's already an on-disk state then we mustn't overwrite it yet: it may be that the on-disk state was written when this node
        // was master-eligible, and the reconfiguration of this node as data-only may have been a mistake. We need to know there's a quorum
        // of other master-eligible nodes still running before overwriting anything or else we could enter an unrecoverable state: for
        // instance we may be upgrading, but for some reason this node cannot join the cluster in its upgraded state, and yet it's required
        // as master-eligible in order to complete the quorum. By delaying the first write operation we allow the node to be downgraded
        // again while the problem is fixed.
        //
        // A fresh node has no such concerns, and needs an on-disk state to retain its persistent node ID, so in that case we write its
        // state out straight away:
        if (onDiskState.empty()) {
            final ClusterState emptyState = ClusterState.builder(clusterState.getClusterName()).build();
            persistedClusterStateService.writeFullStateAndLegacyNodeMetadata(0L, emptyState);
        }

        return new DataOnlyPersistedState(
            persistedClusterStateService,
            onDiskState.currentTerm,
            clusterState,
            createDataOnlyPersistedStateExecutor(settings, transportService.getThreadPool())
        );
    }

    private PersistedState createCoordinatingOnlyPersistedState(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        MetaStateService metaStateService,
        PersistedClusterStateService persistedClusterStateService,
        CompatibilityVersions compatibilityVersions
    ) throws IOException {
        final ClusterState emptyClusterState = prepareInitialClusterState(
            transportService,
            clusterService,
            ClusterState.builder(ClusterName.CLUSTER_NAME_SETTING.get(settings)).build(),
            compatibilityVersions
        );
        if (persistedClusterStateService.getDataPaths().length > 0) {
            // delete legacy cluster state files
            metaStateService.deleteAll();
            final var onDiskState = persistedClusterStateService.loadBestOnDiskState();
            if (onDiskState.empty()) {
                // A fresh node needs an on-disk state to retain its persistent node ID.
                persistedClusterStateService.writeFullStateAndLegacyNodeMetadata(0L, emptyClusterState);
            }
            return new CoordinatingOnlyPersistedState(onDiskState, emptyClusterState, persistedClusterStateService);
        }
        return new InMemoryPersistedState(0L, emptyClusterState);
    }

    // exposed so it can be overridden by tests
    ClusterState prepareInitialClusterState(
        TransportService transportService,
        ClusterService clusterService,
        ClusterState clusterState,
        CompatibilityVersions compatibilityVersions
    ) {
        assert clusterState.nodes().getLocalNode() == null : "prepareInitialClusterState must only be called once";
        assert transportService.getLocalNode() != null : "transport service is not yet started";
        return Function.<ClusterState>identity()
            .andThen(ClusterStateUpdaters::addStateNotRecoveredBlock)
            .andThen(state -> ClusterStateUpdaters.setLocalNode(state, transportService.getLocalNode(), compatibilityVersions))
            .andThen(state -> ClusterStateUpdaters.upgradeAndArchiveUnknownOrInvalidSettings(state, clusterService.getClusterSettings()))
            .andThen(ClusterStateUpdaters::recoverClusterBlocks)
            .apply(clusterState);
    }

    // exposed so it can be overridden by tests
    Metadata upgradeMetadataForNode(Metadata metadata, IndexMetadataVerifier indexMetadataVerifier, MetadataUpgrader metadataUpgrader) {
        return upgradeMetadata(metadata, indexMetadataVerifier, metadataUpgrader);
    }

    /**
     * This method uses {@link IndexMetadataVerifier} to ensure that indices are compatible
     * with the current version. It also calls into plugins to update their index templates.
     *
     * @return input <code>metadata</code> if no upgrade is needed or an upgraded metadata
     */
    static Metadata upgradeMetadata(Metadata metadata, IndexMetadataVerifier indexMetadataVerifier, MetadataUpgrader metadataUpgrader) {
        boolean changed = false;
        final Metadata.Builder upgradedMetadata = Metadata.builder(metadata);
        for (ProjectMetadata projectMetadata : metadata.projects().values()) {
            final ProjectMetadata upgradedProjectMetadata = upgradeProjectMetadata(
                projectMetadata,
                indexMetadataVerifier,
                metadataUpgrader
            );
            changed |= projectMetadata != upgradedProjectMetadata;
            upgradedMetadata.put(upgradedProjectMetadata);
        }
        return changed ? upgradedMetadata.build() : metadata;
    }

    private static ProjectMetadata upgradeProjectMetadata(
        ProjectMetadata metadata,
        IndexMetadataVerifier indexMetadataVerifier,
        MetadataUpgrader metadataUpgrader
    ) {
        boolean changed = false;
        final ProjectMetadata.Builder upgradedMetadata = ProjectMetadata.builder(metadata);
        for (IndexMetadata indexMetadata : metadata) {
            IndexMetadata newMetadata = indexMetadataVerifier.verifyIndexMetadata(
                indexMetadata,
                IndexVersions.MINIMUM_COMPATIBLE,
                IndexVersions.MINIMUM_READONLY_COMPATIBLE,
                false
            );
            changed |= indexMetadata != newMetadata;
            upgradedMetadata.put(newMetadata, false);
        }
        // upgrade current templates
        if (applyPluginTemplateUpgraders(
            metadata.templates(),
            metadataUpgrader.indexTemplateMetadataUpgraders,
            upgradedMetadata::removeTemplate,
            (s, indexTemplateMetadata) -> upgradedMetadata.put(indexTemplateMetadata)
        )) {
            changed = true;
        }
        // upgrade custom metadata
        for (Map.Entry<String, UnaryOperator<Metadata.ProjectCustom>> entry : metadataUpgrader.customMetadataUpgraders.entrySet()) {
            String type = entry.getKey();
            Function<Metadata.ProjectCustom, Metadata.ProjectCustom> upgrader = entry.getValue();
            Metadata.ProjectCustom original = metadata.custom(type);
            if (original != null) {
                Metadata.ProjectCustom upgraded = upgrader.apply(original);
                if (upgraded.equals(original) == false) {
                    upgradedMetadata.putCustom(type, upgraded);
                    changed = true;
                }
            }
        }
        return changed ? upgradedMetadata.build() : metadata;
    }

    private static boolean applyPluginTemplateUpgraders(
        Map<String, IndexTemplateMetadata> existingData,
        UnaryOperator<Map<String, IndexTemplateMetadata>> upgrader,
        Consumer<String> removeData,
        BiConsumer<String, IndexTemplateMetadata> putData
    ) {
        // collect current data
        Map<String, IndexTemplateMetadata> existingMap = new HashMap<>();
        for (Map.Entry<String, IndexTemplateMetadata> customCursor : existingData.entrySet()) {
            existingMap.put(customCursor.getKey(), customCursor.getValue());
        }
        // upgrade global custom meta data
        Map<String, IndexTemplateMetadata> upgradedCustoms = upgrader.apply(existingMap);
        if (upgradedCustoms.equals(existingMap) == false) {
            // remove all data first so a plugin can remove custom metadata or templates if needed
            existingMap.keySet().forEach(removeData);
            for (Map.Entry<String, IndexTemplateMetadata> upgradedCustomEntry : upgradedCustoms.entrySet()) {
                putData.accept(upgradedCustomEntry.getKey(), upgradedCustomEntry.getValue());
            }
            return true;
        }
        return false;
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(persistedState.get());
    }

    /**
     * Discards older metadata on the first commit, retaining the startup term and accepted position that constrain future votes.
     * Persists the committed cluster UUID if the startup term is nonzero.
     * <p>
     * This is mostly to handle the (rare but possible) case of a master-eligible node being restarted as master-ineligible and then
     * becoming master-eligible again later on. It might never join the cluster as a master-ineligible node, for instance if it was the only
     * master-eligible node before the restart. In that case we need to keep hold of the on-disk state to allow the user to fix their
     * configuration by restarting the node as master-eligible again. On the other hand if it _does_ join a cluster as a master-ineligible
     * node then none of its votes count for anything and do not need to be persisted. We still need to keep a record of how it voted while
     * it was master-eligible, i.e. the on-disk current term and last-accepted term and version. But once we've seen a fresher commit, this
     * node knows it will never be able to use its on-disk state to become master, so it is ok to  discard everything apart from the voting
     * record, and the cluster UUID.
     * <p>
     * NB we assume every node joins the cluster (i.e. applies at least one commit between major upgrades). Note in particular that if a
     * node fails to join the cluster then it doesn't change this version-specific data on disk which means it can be downgraded back to
     * its previous version, which might well help fix whatever is going wrong.
     */
    static final class CoordinatingOnlyPersistedState extends InMemoryPersistedState {
        private final long startupTerm;
        private final PersistedClusterStateService persistedClusterStateService;
        @Nullable
        private ClusterState stateForPersistence;

        CoordinatingOnlyPersistedState(
            PersistedClusterStateService.OnDiskState onDiskState,
            ClusterState initialState,
            PersistedClusterStateService persistedClusterStateService
        ) {
            super(
                onDiskState.currentTerm,
                ClusterState.builder(initialState).version(onDiskState.lastAcceptedVersion).metadata(onDiskState.metadata).build()
            );
            this.startupTerm = onDiskState.currentTerm;
            this.persistedClusterStateService = persistedClusterStateService;
            this.stateForPersistence = ClusterState.builder(initialState.getClusterName())
                .version(onDiskState.lastAcceptedVersion)
                .metadata(
                    Metadata.builder()
                        .coordinationMetadata(
                            CoordinationMetadata.builder()
                                .term(onDiskState.metadata.coordinationMetadata().term())
                                .lastAcceptedConfiguration(STALE_STATE_CONFIGURATION)
                                .lastCommittedConfiguration(STALE_STATE_CONFIGURATION)
                                .build()
                        )
                )
                .build();
        }

        @Override
        public void markLastAcceptedStateAsCommitted() {
            super.markLastAcceptedStateAsCommitted();
            if (stateForPersistence != null) {
                final ClusterState committedState = getLastAcceptedState();
                // The master sends a commit only after this incarnation acknowledges the publication. Acknowledging it requires
                // accepting a state strictly fresher than the startup state.
                assert committedState.term() > stateForPersistence.term()
                    || (committedState.term() == stateForPersistence.term() && committedState.version() > stateForPersistence.version());
                final ClusterState stateToWrite;
                if (startupTerm == 0L) {
                    // A node with no recorded votes may join a different cluster after restarting.
                    stateToWrite = stateForPersistence;
                    assert stateToWrite.metadata().clusterUUIDCommitted() == false;
                } else {
                    stateToWrite = ClusterState.builder(stateForPersistence)
                        .metadata(
                            Metadata.builder(stateForPersistence.metadata())
                                .clusterUUID(committedState.metadata().clusterUUID())
                                .clusterUUIDCommitted(true)
                        )
                        .build();
                }
                try {
                    persistedClusterStateService.writeFullStateAndLegacyNodeMetadata(startupTerm, stateToWrite);
                } catch (IOException e) {
                    throw new ElasticsearchException(e);
                }
                stateForPersistence = null;
            }
        }
    }

    /**
     * Keeps a backup of committed global metadata on data-only nodes. The first commit after startup confirms that the elected master
     * obtained a publication quorum while this node was master-ineligible. Until then, preserve the existing Lucene state and
     * legacy node metadata so that a node which fails to join can return to its previous version or role.
     * <p>
     * Persist the first commit before local application can write shard data. This makes the committed cluster UUID durable before
     * any shard writes, so the node cannot restart and join a different cluster with that data. Persist later commits asynchronously.
     */
    static class DataOnlyPersistedState extends InMemoryPersistedState {

        private static final Logger logger = LogManager.getLogger(DataOnlyPersistedState.class);

        static final String THREAD_NAME = "DataOnlyPersistedState#updateTask";

        private final PersistedClusterStateService persistedClusterStateService;
        private final ExecutorService threadPoolExecutor;

        private final Object mutex = new Object();
        @Nullable
        private PersistedState persistedState;
        @Nullable
        private ClusterState pendingCommittedState;

        DataOnlyPersistedState(
            PersistedClusterStateService persistedClusterStateService,
            long currentTerm,
            ClusterState initialState,
            ExecutorService threadPoolExecutor
        ) {
            super(currentTerm, initialState);
            this.persistedClusterStateService = persistedClusterStateService;
            this.threadPoolExecutor = threadPoolExecutor;
        }

        @Override
        public void markLastAcceptedStateAsCommitted() {
            super.markLastAcceptedStateAsCommitted();
            final ClusterState committedState = getLastAcceptedState();
            synchronized (mutex) {
                if (persistedState == null) {
                    if (threadPoolExecutor.isShutdown()) {
                        throw new AlreadyClosedException("persisted state has been closed");
                    }
                    try {
                        // The synchronous first write deliberately delays local application and its acknowledgement until persistence
                        // completes.
                        persistedState = writeFirstCommit(stateForPersistence(committedState));
                    } catch (IOException e) {
                        throw new ElasticsearchException(e);
                    }
                    return;
                }

                final boolean updateQueued = pendingCommittedState != null;
                pendingCommittedState = committedState;
                if (updateQueued == false) {
                    scheduleUpdate(persistedState);
                }
            }
        }

        // Overridden by the in-memory disk simulation in the coordination tests.
        PersistedState writeFirstCommit(ClusterState committedState) throws IOException {
            final var persistedState = new GlobalMetadataOnlyLucenePersistedState(committedState);
            boolean success = false;
            try {
                persistedClusterStateService.writeLegacyNodeMetadata(committedState);
                success = true;
                return persistedState;
            } finally {
                if (success == false) {
                    IOUtils.closeWhileHandlingException(persistedState);
                }
            }
        }

        private void scheduleUpdate(PersistedState persistedState) {
            assert Thread.holdsLock(mutex);
            threadPoolExecutor.execute(new AbstractRunnable() {

                @Override
                public void onFailure(Exception e) {
                    logger.error("Exception occurred when storing new meta data", e);
                }

                @Override
                public void onRejection(Exception e) {
                    assert threadPoolExecutor.isShutdown() : "only expect rejections when shutting down";
                }

                @Override
                protected void doRun() {
                    final ClusterState committedState;
                    synchronized (mutex) {
                        committedState = pendingCommittedState;
                        assert committedState != null;
                        pendingCommittedState = null;
                    }
                    // Use the committed state's term as the current term for this write.
                    if (persistedState.getCurrentTerm() < committedState.term()) {
                        persistedState.setCurrentTerm(committedState.term());
                    }
                    persistedState.setLastAcceptedState(stateForPersistence(committedState));
                }
            });
        }

        /// Removes all index metadata and sets the voting configurations to [STALE_STATE_CONFIGURATION].
        private static ClusterState stateForPersistence(ClusterState clusterState) {
            return ClusterState.builder(clusterState)
                .metadata(
                    Metadata.builder(clusterState.metadata())
                        .coordinationMetadata(
                            CoordinationMetadata.builder(clusterState.coordinationMetadata())
                                .lastAcceptedConfiguration(STALE_STATE_CONFIGURATION)
                                .lastCommittedConfiguration(STALE_STATE_CONFIGURATION)
                                .build()
                        )
                        .forEachProject(ProjectMetadata.Builder::removeAllIndices)
                )
                .build();
        }

        @Override
        public void close() throws IOException {
            try {
                ThreadPool.terminate(threadPoolExecutor, 10, TimeUnit.SECONDS);
                // doesn't matter if this drops a pending write on shutdown
            } finally {
                synchronized (mutex) {
                    IOUtils.close(persistedState);
                }
            }
        }

        /// Backs up the global metadata, skipping term-only writes as they don't matter for the backup. If assertions enabled, checks that
        /// index metadata is filtered out from all states it sees.
        private class GlobalMetadataOnlyLucenePersistedState extends LucenePersistedState {
            GlobalMetadataOnlyLucenePersistedState(ClusterState initialState) throws IOException {
                super(persistedClusterStateService, initialState.term(), assertGlobalMetadataOnly(initialState));
            }

            @Override
            protected void writeCurrentTermToDisk(long currentTerm) {
                // Not needed for the backup. It gets captured in the next write via `setLastAcceptedState()`.
            }

            @Override
            public void setLastAcceptedState(ClusterState clusterState) {
                super.setLastAcceptedState(assertGlobalMetadataOnly(clusterState));
            }

            private static ClusterState assertGlobalMetadataOnly(ClusterState clusterState) {
                assert clusterState.metadata().projects().values().stream().allMatch(project -> project.indices().isEmpty())
                    : "expected only global metadata";
                return clusterState;
            }
        }
    }

    // exposed so it can be overridden by tests
    ExecutorService createDataOnlyPersistedStateExecutor(Settings settings, ThreadPool threadPool) {
        final String nodeName = Objects.requireNonNull(Node.NODE_NAME_SETTING.get(settings));
        return EsExecutors.newFixed(
            nodeName + "/" + DataOnlyPersistedState.THREAD_NAME,
            1,
            1,
            daemonThreadFactory(nodeName, DataOnlyPersistedState.THREAD_NAME),
            threadPool.getThreadContext(),
            EsExecutors.TaskTrackingConfig.DO_NOT_TRACK
        );
    }

    /**
     * Encapsulates the incremental writing of metadata to a {@link PersistedClusterStateService.Writer}.
     */
    public static class LucenePersistedState implements PersistedState {

        private long currentTerm;
        private ClusterState lastAcceptedState;
        private final PersistedClusterStateService persistedClusterStateService;

        // As the close method can be concurrently called to the other PersistedState methods, this class has extra protection in place.
        private final AtomicReference<PersistedClusterStateService.Writer> persistenceWriter = new AtomicReference<>();
        private boolean writeNextStateFully;

        @SuppressWarnings("this-escape")
        public LucenePersistedState(
            PersistedClusterStateService persistedClusterStateService,
            long currentTerm,
            ClusterState lastAcceptedState
        ) throws IOException {
            this.persistedClusterStateService = persistedClusterStateService;
            this.currentTerm = currentTerm;
            this.lastAcceptedState = lastAcceptedState;
            // Write the whole state out to be sure it's fresh and using the latest format. Called during initialisation, so that
            // (1) throwing an IOException is enough to halt the node, and
            // (2) the index is currently empty since it was opened with IndexWriterConfig.OpenMode.CREATE

            // In the common case it's actually sufficient to commit() the existing state and not do any indexing. For instance,
            // this is true if there's only one data path on this master node, and the commit we just loaded was already written out
            // by this version of Elasticsearch. TODO TBD should we avoid indexing when possible?
            final PersistedClusterStateService.Writer writer = persistedClusterStateService.createWriter();
            maybeWriteInitialState(currentTerm, lastAcceptedState, writer);
            persistenceWriter.set(writer);
        }

        protected void maybeWriteInitialState(long currentTerm, ClusterState lastAcceptedState, PersistedClusterStateService.Writer writer)
            throws IOException {
            try {
                writer.writeFullStateAndCommit(currentTerm, lastAcceptedState);
            } catch (Exception e) {
                try {
                    writer.close();
                } catch (Exception e2) {
                    e.addSuppressed(e2);
                }
                throw e;
            }
        }

        @Override
        public long getCurrentTerm() {
            return currentTerm;
        }

        @Override
        public ClusterState getLastAcceptedState() {
            return lastAcceptedState;
        }

        @Override
        public void setCurrentTerm(long currentTerm) {
            writeCurrentTermToDisk(currentTerm);
            this.currentTerm = currentTerm;
        }

        protected void writeCurrentTermToDisk(long currentTerm) {
            try {
                if (writeNextStateFully) {
                    getWriterSafe().writeFullStateAndCommit(currentTerm, lastAcceptedState);
                } else {
                    writeNextStateFully = true; // in case of failure; this flag is cleared on success
                    Metadata metadata = lastAcceptedState.metadata();
                    getWriterSafe().writeIncrementalTermUpdateAndCommit(
                        currentTerm,
                        lastAcceptedState.version(),
                        metadata.oldestIndexVersionAllProjects(),
                        metadata.clusterUUID(),
                        metadata.clusterUUIDCommitted()
                    );
                }
            } catch (IOException e) {
                throw new ElasticsearchException(e);
            }

            writeNextStateFully = false;
        }

        @Override
        public void setLastAcceptedState(ClusterState clusterState) {
            writeClusterStateToDisk(clusterState);
            lastAcceptedState = clusterState;
        }

        protected void writeClusterStateToDisk(ClusterState clusterState) {
            try {
                if (writeNextStateFully) {
                    getWriterSafe().writeFullStateAndCommit(currentTerm, clusterState);
                } else {
                    writeNextStateFully = true; // in case of failure; this flag is cleared on success
                    if (clusterState.term() != lastAcceptedState.term()) {
                        assert clusterState.term() > lastAcceptedState.term() : clusterState.term() + " vs " + lastAcceptedState.term();
                        // In a new currentTerm, we cannot compare the persisted metadata's lastAcceptedVersion to those in the new state,
                        // so it's simplest to write everything again.
                        getWriterSafe().writeFullStateAndCommit(currentTerm, clusterState);
                    } else {
                        // Within the same currentTerm, we _can_ use metadata versions to skip unnecessary writing.
                        getWriterSafe().writeIncrementalStateAndCommit(currentTerm, lastAcceptedState, clusterState);
                    }
                }
            } catch (IOException e) {
                throw new ElasticsearchException(e);
            }
            writeNextStateFully = false;
        }

        private PersistedClusterStateService.Writer getWriterSafe() {
            final PersistedClusterStateService.Writer writer = persistenceWriter.get();
            if (writer == null) {
                throw new AlreadyClosedException("persisted state has been closed");
            }
            if (writer.isOpen()) {
                return writer;
            } else {
                try {
                    final PersistedClusterStateService.Writer newWriter = persistedClusterStateService.createWriter();
                    if (persistenceWriter.compareAndSet(writer, newWriter)) {
                        return newWriter;
                    } else {
                        assert persistenceWriter.get() == null : "expected no concurrent calls to getWriterSafe";
                        newWriter.close();
                        throw new AlreadyClosedException("persisted state has been closed");
                    }
                } catch (Exception e) {
                    throw ExceptionsHelper.convertToRuntime(e);
                }
            }
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(persistenceWriter.getAndSet(null));
        }
    }
}
