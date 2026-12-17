/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.RestoreInProgress.ShardRestoreStatus;
import org.elasticsearch.cluster.SnapshotDeletionsInProgress;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamAlias;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadataVerifier;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.MetadataCreateDataStreamService;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.cluster.metadata.MetadataDataStreamsService;
import org.elasticsearch.cluster.metadata.MetadataDeleteIndexService;
import org.elasticsearch.cluster.metadata.MetadataIndexStateService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RecoverySource.SnapshotRecoverySource;
import org.elasticsearch.cluster.routing.RoutingChangesObserver;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.allocator.AllocationActionListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.collect.ImmutableOpenMap;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.shard.IndexLongFieldRange;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.ShardLimitValidator;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.indices.recovery.RecoveryFeatures;
import org.elasticsearch.plugins.internal.RestoreProjectCustomUpdater;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.Repository;
import org.elasticsearch.repositories.RepositoryData;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.reservedstate.service.FileSettingsService;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Collections.unmodifiableSet;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_CREATION_DATE;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_HISTORY_UUID;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_INDEX_UUID;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.MAX_INDEX_NAME_BYTES;
import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.index.IndexModule.INDEX_STORE_TYPE_SETTING;
import static org.elasticsearch.repositories.ProjectRepo.projectRepoString;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOTS_DELETE_SNAPSHOT_ON_INDEX_DELETION;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOTS_REPOSITORY_NAME_SETTING_KEY;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOTS_REPOSITORY_UUID_SETTING_KEY;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOTS_SNAPSHOT_NAME_SETTING_KEY;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOTS_SNAPSHOT_UUID_SETTING_KEY;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOT_INDEX_ID_SETTING_KEY;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SEARCHABLE_SNAPSHOT_INDEX_NAME_SETTING_KEY;
import static org.elasticsearch.snapshots.SnapshotUtils.filterIndices;
import static org.elasticsearch.snapshots.SnapshotsService.NO_FEATURE_STATES_VALUE;

/**
 * Service responsible for restoring snapshots
 * <p>
 * Restore operation is performed in several stages.
 * <p>
 * First {@link #restoreSnapshot(ProjectId, RestoreSnapshotRequest, org.elasticsearch.action.ActionListener)}
 * method reads information about snapshot and metadata from repository. In update cluster state task it checks restore
 * preconditions, restores global state if needed, creates {@link RestoreInProgress} record with list of shards that needs
 * to be restored and adds this shard to the routing table using {@link RoutingTable.Builder#addAsRestore} method.
 * <p>
 * Individual shards are getting restored as part of normal recovery process in
 * {@link IndexShard#restoreFromRepository} )}
 * method, which detects that shard should be restored from snapshot rather than recovered from gateway by looking
 * at the {@link ShardRouting#recoverySource()} property.
 * <p>
 * At the end of the successful restore process {@code RestoreService} calls {@link #removeCompletedRestoresFromClusterState()},
 * which removes {@link RestoreInProgress} when all shards are completed. In case of
 * restore failure a normal recovery fail-over process kicks in.
 */
public final class RestoreService implements ClusterStateApplier {

    private static final Logger logger = LogManager.getLogger(RestoreService.class);

    public static final Setting<Boolean> REFRESH_REPO_UUID_ON_RESTORE_SETTING = Setting.boolSetting(
        "snapshot.refresh_repo_uuid_on_restore",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private static final Set<String> UNMODIFIABLE_SETTINGS = Set.of(
        SETTING_NUMBER_OF_SHARDS,
        SETTING_VERSION_CREATED,
        SETTING_INDEX_UUID,
        SETTING_CREATION_DATE,
        SETTING_HISTORY_UUID,
        IndexSettings.MODE.getKey(),
        IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(),
        IndexSettings.RETAINS_UNMAPPED_FIELDS_SETTING.getKey(),
        IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_ORDER_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_MODE_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_MISSING_SETTING.getKey()
    );

    // It's OK to change some settings, but we shouldn't allow simply removing them
    private static final Set<String> UNREMOVABLE_SETTINGS;

    static {
        Set<String> unremovable = Sets.newHashSetWithExpectedSize(UNMODIFIABLE_SETTINGS.size() + 4);
        unremovable.addAll(UNMODIFIABLE_SETTINGS);
        unremovable.add(SETTING_NUMBER_OF_REPLICAS);
        unremovable.add(SETTING_AUTO_EXPAND_REPLICAS);
        UNREMOVABLE_SETTINGS = unmodifiableSet(unremovable);
    }

    private final ClusterService clusterService;

    private final RepositoriesService repositoriesService;

    private final AllocationService allocationService;

    private final MetadataCreateIndexService createIndexService;

    private final IndexMetadataVerifier indexMetadataVerifier;
    private final boolean deserializeProjectMetadata;

    private final ShardLimitValidator shardLimitValidator;

    private final ClusterSettings clusterSettings;

    private final SystemIndices systemIndices;

    private final IndicesService indicesService;

    private final FileSettingsService fileSettingsService;

    private final ThreadPool threadPool;

    private final Executor snapshotMetaExecutor;

    private final IndexMetadataRestoreTransformer indexMetadataRestoreTransformer;

    private final SnapshotGlobalStateTransformer snapshotGlobalStateTransformer;

    private final FeatureService featureService;

    private volatile boolean refreshRepositoryUuidOnRestore;

    private final RestoreProjectCustomUpdater customUpdater;

    private final RestoreMetrics restoreMetrics;

    public RestoreService(
        ClusterService clusterService,
        RepositoriesService repositoriesService,
        AllocationService allocationService,
        MetadataCreateIndexService createIndexService,
        IndexMetadataVerifier indexMetadataVerifier,
        ShardLimitValidator shardLimitValidator,
        SystemIndices systemIndices,
        IndicesService indicesService,
        FileSettingsService fileSettingsService,
        ThreadPool threadPool,
        boolean deserializeProjectMetadata,
        IndexMetadataRestoreTransformer indexMetadataRestoreTransformer,
        FeatureService featureService,
        RestoreProjectCustomUpdater restoreProjectCustomUpdater,
        RestoreMetrics restoreMetrics,
        SnapshotGlobalStateTransformer snapshotGlobalStateTransformer
    ) {
        this.clusterService = clusterService;
        this.repositoriesService = repositoriesService;
        this.allocationService = allocationService;
        this.createIndexService = createIndexService;
        this.indexMetadataVerifier = indexMetadataVerifier;
        this.deserializeProjectMetadata = deserializeProjectMetadata;
        this.restoreMetrics = Objects.requireNonNull(restoreMetrics);
        if (DiscoveryNode.isMasterNode(clusterService.getSettings())) {
            clusterService.addStateApplier(this);
        }
        this.clusterSettings = clusterService.getClusterSettings();
        this.shardLimitValidator = shardLimitValidator;
        this.systemIndices = systemIndices;
        this.indicesService = indicesService;
        this.fileSettingsService = fileSettingsService;
        this.threadPool = threadPool;
        this.snapshotMetaExecutor = threadPool.executor(ThreadPool.Names.SNAPSHOT_META);
        this.refreshRepositoryUuidOnRestore = REFRESH_REPO_UUID_ON_RESTORE_SETTING.get(clusterService.getSettings());
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(REFRESH_REPO_UUID_ON_RESTORE_SETTING, this::setRefreshRepositoryUuidOnRestore);
        this.indexMetadataRestoreTransformer = indexMetadataRestoreTransformer;
        this.featureService = featureService;
        this.customUpdater = Objects.requireNonNull(restoreProjectCustomUpdater);
        this.snapshotGlobalStateTransformer = Objects.requireNonNull(snapshotGlobalStateTransformer);
    }

    /**
     * Restores snapshot specified in the restore request.
     *
     * @param projectId project for the restore
     * @param request  restore request
     * @param listener restore listener
     */
    public void restoreSnapshot(
        final ProjectId projectId,
        final RestoreSnapshotRequest request,
        final ActionListener<RestoreCompletionResponse> listener
    ) {
        restoreSnapshot(projectId, request, listener, (clusterState, builder) -> {});
    }

    /**
     * Restores snapshot specified in the restore request.
     *
     * @param projectId project for the restore
     * @param request  restore request
     * @param listener restore listener
     * @param updater  handler that allows callers to make modifications to {@link ProjectMetadata}
     *                 in the same cluster state update as the restore operation
     */
    public void restoreSnapshot(
        final ProjectId projectId,
        final RestoreSnapshotRequest request,
        final ActionListener<RestoreCompletionResponse> listener,
        final BiConsumer<ClusterState, ProjectMetadata.Builder> updater
    ) {
        restoreSnapshot(projectId, request, UUIDs.randomBase64UUID(), listener, updater);
    }

    /**
     * Restores a snapshot using a caller-supplied restore UUID so the caller can correlate the restore
     * with an external record (e.g. a persistent task). A UUID matching an existing
     * {@link RestoreInProgress} entry is treated as an idempotent retry and applies nothing.
     *
     * @param projectId   project for the restore
     * @param request     restore request
     * @param restoreUUID caller-supplied UUID for the restore entry; must not be
     *                    {@link SnapshotRecoverySource#NO_API_RESTORE_UUID}
     * @param listener    restore listener
     * @param updater     handler that allows callers to make modifications to {@link ProjectMetadata}
     *                    in the same cluster state update as the restore operation
     */
    public void restoreSnapshot(
        final ProjectId projectId,
        final RestoreSnapshotRequest request,
        final String restoreUUID,
        final ActionListener<RestoreCompletionResponse> listener,
        final BiConsumer<ClusterState, ProjectMetadata.Builder> updater
    ) {
        restoreSnapshot(projectId, request, restoreUUID, /* reportShardRestoring = */ false, listener, updater);
    }

    /**
     * As {@link #restoreSnapshot(ProjectId, RestoreSnapshotRequest, String, ActionListener, BiConsumer)}, but the caller states whether
     * requests that hit a shard of this restore should fail with {@link ShardRestoringException}. That is off by default, and the restore
     * entry points that do not take this parameter never report, so a restore keeps the generic shard-unavailable errors unless its
     * caller explicitly opts in through an overload that does.
     *
     * <p>A call whose {@code restoreUUID} already has a {@link RestoreInProgress} entry is an idempotent retry that applies nothing, so it
     * never changes {@code reportShardRestoring} for the existing restore: the value from the first call stays.
     *
     * @param reportShardRestoring {@code true} to have requests that hit a shard of this restore fail with
     *                             {@link ShardRestoringException}; see {@link RestoreInProgress.Entry#reportShardRestoring()}
     */
    public void restoreSnapshot(
        final ProjectId projectId,
        final RestoreSnapshotRequest request,
        final String restoreUUID,
        final boolean reportShardRestoring,
        final ActionListener<RestoreCompletionResponse> listener,
        final BiConsumer<ClusterState, ProjectMetadata.Builder> updater
    ) {
        restoreSnapshot(projectId, request, restoreUUID, reportShardRestoring, /* requireDataStreamTemplates = */ false, listener, updater);
    }

    public void restoreSnapshot(
        final ProjectId projectId,
        final RestoreSnapshotRequest request,
        final String restoreUUID,
        final boolean reportShardRestoring,
        final boolean requireDataStreamTemplates,
        final ActionListener<RestoreCompletionResponse> listener,
        final BiConsumer<ClusterState, ProjectMetadata.Builder> updater
    ) {
        Objects.requireNonNull(restoreUUID);
        if (SnapshotRecoverySource.NO_API_RESTORE_UUID.equals(restoreUUID)) {
            throw new IllegalArgumentException(
                "restore UUID must not be the reserved value [" + SnapshotRecoverySource.NO_API_RESTORE_UUID + "]"
            );
        }
        assert Repository.assertSnapshotMetaThread();

        if (clusterService.state().metadata().hasProject(projectId) == false) {
            listener.onFailure(
                new SnapshotRestoreException(request.repository(), request.snapshot(), "project [" + projectId + "] does not exist")
            );
            return;
        }

        // Try and fill in any missing repository UUIDs in case they're needed during the restore
        final var repositoryUuidRefreshStep = SubscribableListener.newForked(
            l -> refreshRepositoryUuids(
                refreshRepositoryUuidOnRestore,
                projectId,
                repositoriesService,
                () -> l.onResponse(null),
                snapshotMetaExecutor
            )
        );

        // AtomicReference just so we have somewhere to hold these objects, there's no interesting concurrency here
        final AtomicReference<Repository> repositoryRef = new AtomicReference<>();
        final AtomicReference<RepositoryData> repositoryDataRef = new AtomicReference<>();

        SubscribableListener

            .<Void>newForked(repositorySetListener -> {
                // do this within newForked for exception handling
                repositoryRef.set(repositoriesService.repository(projectId, request.repository()));
                repositorySetListener.onResponse(null);
            })

            .<RepositoryData>andThen(
                repositoryDataListener -> repositoryRef.get().getRepositoryData(snapshotMetaExecutor, repositoryDataListener)
            )
            .andThenAccept(repositoryDataRef::set)
            .andThen(repositoryUuidRefreshStep::addListener)

            .<SnapshotInfo>andThen(snapshotInfoListener -> {
                assert Repository.assertSnapshotMetaThread();
                final String snapshotName = request.snapshot();
                final SnapshotId snapshotId = repositoryDataRef.get()
                    .getSnapshotIds()
                    .stream()
                    .filter(s -> snapshotName.equals(s.getName()))
                    .findFirst()
                    .orElseThrow(() -> new SnapshotRestoreException(request.repository(), snapshotName, "snapshot does not exist"));

                if (request.snapshotUuid() != null && request.snapshotUuid().equals(snapshotId.getUUID()) == false) {
                    throw new SnapshotRestoreException(
                        request.repository(),
                        snapshotName,
                        "snapshot UUID mismatch: expected [" + request.snapshotUuid() + "] but got [" + snapshotId.getUUID() + "]"
                    );
                }

                repositoryRef.get().getSnapshotInfo(snapshotId, snapshotInfoListener);
            })

            .<RestoreCompletionResponse>andThen(
                (responseListener, snapshotInfo) -> startRestore(
                    snapshotInfo,
                    repositoryRef.get(),
                    request,
                    repositoryDataRef.get(),
                    restoreUUID,
                    updater,
                    reportShardRestoring,
                    requireDataStreamTemplates,
                    responseListener
                )
            )

            .addListener(listener.delegateResponse((delegate, e) -> {
                logger.warn(
                    () -> "["
                        + projectRepoString(projectId, request.repository())
                        + ":"
                        + request.snapshot()
                        + "] failed to restore snapshot",
                    e
                );
                delegate.onFailure(e);
            }));
    }

    /**
     * Decrypts the snapshot's encrypted data with the password from {@code encryptedData} and re-encrypts it under this cluster's
     * project encryption key, or drops it for type {@value SnapshotEncryptedData#TYPE_NONE}. The returned validator has to be run in
     * the cluster state update that applies the metadata.
     */
    static SnapshotGlobalStateTransformer.RestoreTransformation restoreEncryptedData(
        SnapshotGlobalStateTransformer transformer,
        ProjectId projectId,
        SnapshotInfo snapshotInfo,
        @Nullable SnapshotEncryptedData encryptedData,
        Metadata metadata
    ) {
        if (SnapshotEncryptedData.FEATURE_FLAG.isEnabled() == false) {
            return SnapshotGlobalStateTransformer.RestoreTransformation.unchanged(metadata);
        }
        if (snapshotInfo.hasEncryptedData() == false) {
            if (encryptedData != null && SnapshotEncryptedData.TYPE_PASSWORD.equals(encryptedData.type())) {
                HeaderWarning.addWarning("snapshot [{}] contains no encrypted data, ignoring [encrypted_data]", snapshotInfo.snapshot());
            }
            return SnapshotGlobalStateTransformer.RestoreTransformation.unchanged(metadata);
        }
        final String passwordIdHint = snapshotInfo.encryptedDataPasswordId() == null
            ? ""
            : " under password_id [" + snapshotInfo.encryptedDataPasswordId() + "]";
        if (encryptedData == null) {
            throw new IllegalArgumentException(
                "snapshot ["
                    + snapshotInfo.snapshot()
                    + "] contains encrypted data"
                    + passwordIdHint
                    + "; provide [encrypted_data.password], or [encrypted_data.type] [none] to skip it"
            );
        }
        if (SnapshotEncryptedData.TYPE_NONE.equals(encryptedData.type())) {
            return transformer.transformForRestore(projectId, metadata, null);
        }
        try {
            final var transformation = transformer.transformForRestore(projectId, metadata, encryptedData.password());
            return new SnapshotGlobalStateTransformer.RestoreTransformation(transformation.metadata(), currentState -> {
                try {
                    transformation.validator().accept(currentState);
                } catch (ElasticsearchException e) {
                    throw new ElasticsearchStatusException(
                        "cannot restore the encrypted data in snapshot [{}]: {}",
                        e.status(),
                        e,
                        snapshotInfo.snapshot(),
                        e.getMessage()
                    );
                }
            });
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "cannot restore the encrypted data in snapshot ["
                    + snapshotInfo.snapshot()
                    + "]"
                    + passwordIdHint
                    + ": "
                    + e.getMessage()
                    + " (use [encrypted_data.type] [none] to skip it)",
                e
            );
        } catch (ElasticsearchException e) {
            throw new ElasticsearchStatusException(
                "cannot restore the encrypted data in snapshot [{}] (use [encrypted_data.type] [none] to skip it): {}",
                e.status(),
                e,
                snapshotInfo.snapshot(),
                e.getMessage()
            );
        }
    }

    /**
     * Start the snapshot restore process. First validate that the snapshot can be restored based on the contents of the repository and
     * the restore request. If it can be restored, compute the metadata to be restored for the current restore request and submit the
     * cluster state update request to start the restore.
     *
     * @param snapshotInfo   snapshot info for the snapshot to restore
     * @param repository     the repository to restore from
     * @param request        restore request
     * @param repositoryData current repository data for the repository to restore from
     * @param updater        handler that allows callers to make modifications to {@link ProjectMetadata} in the same cluster state update
     *                       as the restore operation
     * @param reportShardRestoring whether requests that hit a shard of this restore should fail with {@link ShardRestoringException};
     *                             see {@link RestoreInProgress.Entry#reportShardRestoring()}
     * @param requireDataStreamTemplates whether restore fails if the name that a data stream is restored to has no matching index template
     * @param listener       listener to resolve once restore has been started
     * @throws IOException   on failure to load metadata from the repository
     */
    private void startRestore(
        SnapshotInfo snapshotInfo,
        Repository repository,
        RestoreSnapshotRequest request,
        RepositoryData repositoryData,
        String restoreUUID,
        BiConsumer<ClusterState, ProjectMetadata.Builder> updater,
        boolean reportShardRestoring,
        boolean requireDataStreamTemplates,
        ActionListener<RestoreCompletionResponse> listener
    ) throws IOException {
        assert Repository.assertSnapshotMetaThread();
        final SnapshotId snapshotId = snapshotInfo.snapshotId();
        final String repositoryName = repository.getMetadata().name();
        final Snapshot snapshot = new Snapshot(snapshotInfo.projectId(), repositoryName, snapshotId);

        // Make sure that we can restore from this snapshot
        validateSnapshotRestorable(request, repository.getMetadata(), snapshotInfo, repositoriesService.getPreRestoreVersionChecks());

        final var projectId = snapshotInfo.projectId();
        // Get the global state if necessary
        Metadata globalMetadata = null;
        final Metadata.Builder metadataBuilder;
        final Consumer<ClusterState> globalMetadataValidator;
        if (request.includeGlobalState()) {
            final var transformation = restoreEncryptedData(
                snapshotGlobalStateTransformer,
                projectId,
                snapshotInfo,
                request.encryptedData(),
                repository.getSnapshotGlobalMetadata(snapshotId, deserializeProjectMetadata)
            );
            globalMetadata = transformation.metadata();
            globalMetadataValidator = transformation.validator();
            metadataBuilder = Metadata.builder(globalMetadata);
        } else {
            globalMetadataValidator = state -> {};
            metadataBuilder = Metadata.builder();
        }

        // TODO: https://github.com/elastic/elasticsearch/issues/119545 - This does not yet support selectors
        final String[] indicesInRequest = request.indices();
        List<String> requestIndices = new ArrayList<>(indicesInRequest.length);
        if (indicesInRequest.length == 0) {
            // no specific indices request means restore everything
            requestIndices.add("*");
        } else {
            Collections.addAll(requestIndices, indicesInRequest);
        }

        // Determine system indices to restore from requested feature states
        final Map<String, List<String>> featureStatesToRestore = getFeatureStatesToRestore(request, snapshotInfo, snapshot);
        final Set<String> featureStateIndices = featureStatesToRestore.values()
            .stream()
            .flatMap(Collection::stream)
            .collect(Collectors.toSet());

        final Set<String> featureStateDataStreams = featureStatesToRestore.keySet().stream().filter(featureName -> {
            if (systemIndices.getFeatureNames().contains(featureName)) {
                return true;
            }
            logger.warn(
                () -> format(
                    "Restoring snapshot[%s] skipping feature [%s] because it is not available in this cluster",
                    snapshotInfo.snapshot(),
                    featureName
                )
            );
            return false;
        })
            .map(systemIndices::getFeature)
            .flatMap(feature -> feature.getDataStreamDescriptors().stream())
            .map(SystemDataStreamDescriptor::getDataStreamName)
            .collect(Collectors.toSet());

        // Get data stream metadata for requested data streams
        Tuple<Map<String, DataStream>, Map<String, DataStreamAlias>> result = getDataStreamsToRestore(
            repository,
            snapshotId,
            snapshotInfo,
            globalMetadata,
            requestIndices,
            featureStateDataStreams,
            request.includeAliases()
        );
        Map<String, DataStream> dataStreamsToRestore = result.v1();
        Map<String, DataStreamAlias> dataStreamAliasesToRestore = result.v2();

        // A restore that requires the templates fails instead of warning about a data stream that has none
        if (requireDataStreamTemplates == false) {
            validateDataStreamTemplatesExistAndWarnIfMissing(dataStreamsToRestore, snapshotInfo, globalMetadata);
        } else if (request.includeGlobalState()) {
            // Restoring the global state replaces the templates of the project with those of the snapshot, which do not change,
            // so they can be checked before the restore cluster state update task starts.
            // Otherwise, the restore checks the templates that exist when it runs, see RestoreSnapshotStateTask#execute
            ensureDataStreamTemplatesExist(dataStreamsToRestore.values(), request, globalMetadata.getProject(projectId));
        }
        ensureNoDataStreamMatchesSystemIndexPattern(dataStreamsToRestore.values(), request, systemIndices, snapshot);

        // Remove the data streams from the list of requested indices
        requestIndices.removeAll(dataStreamsToRestore.keySet());

        // And add the backing indices and failure indices of data streams (the distinction is important for renaming)
        final Set<String> systemDataStreamIndices;
        final Set<String> nonSystemDataStreamBackingIndices;
        final Set<String> nonSystemDataStreamFailureIndices;
        {
            Map<Boolean, Set<String>> backingIndices = dataStreamsToRestore.values()
                .stream()
                .flatMap(ds -> ds.getIndices().stream().map(idx -> new Tuple<>(ds.isSystem(), idx.getName())))
                .collect(Collectors.partitioningBy(Tuple::v1, Collectors.mapping(Tuple::v2, Collectors.toSet())));
            Map<Boolean, Set<String>> failureIndices = dataStreamsToRestore.values()
                .stream()
                .flatMap(ds -> ds.getFailureIndices().stream().map(idx -> new Tuple<>(ds.isSystem(), idx.getName())))
                .collect(Collectors.partitioningBy(Tuple::v1, Collectors.mapping(Tuple::v2, Collectors.toSet())));
            systemDataStreamIndices = Sets.union(backingIndices.getOrDefault(true, Set.of()), failureIndices.getOrDefault(true, Set.of()));
            nonSystemDataStreamBackingIndices = backingIndices.getOrDefault(false, Set.of());
            nonSystemDataStreamFailureIndices = failureIndices.getOrDefault(false, Set.of());
        }
        requestIndices.addAll(nonSystemDataStreamBackingIndices);
        requestIndices.addAll(nonSystemDataStreamFailureIndices);
        final Set<String> allSystemIndicesToRestore = Stream.of(systemDataStreamIndices, featureStateIndices)
            .flatMap(Collection::stream)
            .collect(Collectors.toSet());

        // Strip system indices out of the list of "available" indices - these should only come from feature states.
        List<String> availableNonSystemIndices;
        {
            Set<String> systemIndicesInSnapshot = new HashSet<>();
            snapshotInfo.featureStates().stream().flatMap(state -> state.getIndices().stream()).forEach(systemIndicesInSnapshot::add);
            // And the system data stream backing indices too
            snapshotInfo.indices().stream().filter(systemIndices::isSystemIndexBackingDataStream).forEach(systemIndicesInSnapshot::add);

            Set<String> explicitlyRequestedSystemIndices = new HashSet<>(requestIndices);
            explicitlyRequestedSystemIndices.retainAll(systemIndicesInSnapshot);

            if (explicitlyRequestedSystemIndices.size() > 0) {
                throw new IllegalArgumentException(
                    format(
                        "requested system indices %s, but system indices can only be restored as part of a feature state",
                        explicitlyRequestedSystemIndices
                    )
                );
            }

            availableNonSystemIndices = snapshotInfo.indices()
                .stream()
                .filter(idxName -> systemIndicesInSnapshot.contains(idxName) == false)
                .toList();
        }

        // Resolve the indices that were directly requested
        final List<String> requestedIndicesInSnapshot = filterIndices(
            availableNonSystemIndices,
            requestIndices.toArray(String[]::new),
            request.indicesOptions()
        );

        // Combine into the final list of indices to be restored
        final List<String> requestedIndicesIncludingSystem = Stream.of(
            requestedIndicesInSnapshot,
            featureStateIndices,
            systemDataStreamIndices
        ).flatMap(Collection::stream).distinct().toList();

        final Set<String> explicitlyRequestedSystemIndices = new HashSet<>();

        ProjectMetadata.Builder projectBuilder = metadataBuilder.getProject(projectId);
        if (projectBuilder == null) {
            projectBuilder = ProjectMetadata.builder(projectId);
            metadataBuilder.put(projectBuilder);
        }
        // Repository identity and raw (pre-transform) metadata of each snapshot index, captured as we read it so that a restore over an
        // existing data stream (below) can describe every backing/failure-store index of its snapshot-side destination without re-reading
        // it from the repository. Every such index passes through this loop because it is part of requestedIndicesIncludingSystem.
        final Map<String, DataStreamRestoreTarget.SnapshotIndex> snapshotIndicesByName = new HashMap<>();
        for (IndexId indexId : repositoryData.resolveIndices(requestedIndicesIncludingSystem).values()) {
            IndexMetadata snapshotIndexMetaData = repository.getSnapshotIndexMetaData(repositoryData, snapshotId, indexId);
            snapshotIndicesByName.put(indexId.getName(), new DataStreamRestoreTarget.SnapshotIndex(indexId, snapshotIndexMetaData));
            // Update the snapshot index metadata before adding it to the metadata
            snapshotIndexMetaData = indexMetadataRestoreTransformer.updateIndexMetadata(snapshotIndexMetaData);
            if (snapshotIndexMetaData.isSystem()) {
                if (requestIndices.contains(indexId.getName())) {
                    explicitlyRequestedSystemIndices.add(indexId.getName());
                }
            }
            projectBuilder.put(snapshotIndexMetaData, false);
        }

        assert explicitlyRequestedSystemIndices.size() == 0
            : "it should be impossible to reach this point with explicitly requested system indices, but got: "
                + explicitlyRequestedSystemIndices;

        projectBuilder.dataStreams(dataStreamsToRestore, dataStreamAliasesToRestore);

        // Get map of new index name to old IndexId:
        final Map<String, IndexId> indicesToRestore = renamedIndices(
            request,
            requestedIndicesIncludingSystem,
            nonSystemDataStreamBackingIndices,
            nonSystemDataStreamFailureIndices,
            allSystemIndicesToRestore,
            repositoryData
        );

        // When explicitly requested via RestoreSnapshotRequest#restoreOverExisting(), restore over destinations that already exist instead
        // of failing because they exist. A destination that is a data stream is deleted (along with its backing/failure-store indices) and
        // recreated from the snapshot in this same cluster-state update. A plain destination index that is currently open is restored over
        // in place. Each destination's exact current identity is resolved here so that one deleted and recreated under the same name before
        // this update is published is rejected rather than silently overwritten.
        final List<DataStreamRestoreTarget> existingDataStreamTargets;
        final Map<String, Index> openIndexTargets;
        if (request.restoreOverExisting()) {
            final ProjectMetadata currentProject = clusterService.state().metadata().getProject(projectId);

            // Here we build a delete-and-restore target for each snapshot data stream whose destination currently exists, and remember the
            // snapshot-side index names it owns so the plain-index pass below does not also try to restore over them.
            existingDataStreamTargets = new ArrayList<>();
            final Set<String> dataStreamOwnedIndexNames = new HashSet<>();
            for (Map.Entry<String, DataStream> entry : dataStreamsToRestore.entrySet()) {
                final DataStream snapshotDataStream = entry.getValue();
                // Every data stream's backing/failure indices are handled as part of their data stream, so keep them out of the plain
                // open-index pass below regardless of whether the data stream itself becomes a restore_over_existing target.
                Stream.concat(snapshotDataStream.getIndices().stream(), snapshotDataStream.getFailureIndices().stream())
                    .map(Index::getName)
                    .forEach(dataStreamOwnedIndexNames::add);
                // System data streams are restored only as part of a feature state, which deletes and recreates them itself, so they are
                // never restore_over_existing destinations; skip them here to avoid deleting them twice in the same update.
                if (snapshotDataStream.isSystem()) {
                    continue;
                }
                final DataStream currentDataStream = currentProject.dataStreams().get(entry.getKey());
                if (currentDataStream == null) {
                    continue;
                }
                final Map<String, DataStreamRestoreTarget.SnapshotIndex> snapshotIndices = new HashMap<>();
                Stream.concat(snapshotDataStream.getIndices().stream(), snapshotDataStream.getFailureIndices().stream())
                    .map(Index::getName)
                    .forEach(indexName -> snapshotIndices.put(indexName, snapshotIndicesByName.get(indexName)));
                existingDataStreamTargets.add(new DataStreamRestoreTarget(currentDataStream, snapshotDataStream, snapshotIndices));
            }

            // Here we build plain index destinations. We want to restore over any that are currently open, except a data stream's
            // backing/failure-store indices, which the data-stream pass above already deletes and recreates. Routing such an index through
            // the open-index path too would fail, because that deletion removes it before the open-index path validates it.
            openIndexTargets = new HashMap<>();
            for (String renamedIndexName : indicesToRestore.keySet()) {
                if (dataStreamOwnedIndexNames.contains(renamedIndexName)) {
                    continue;
                }
                final IndexMetadata currentIndexMetadata = currentProject.index(renamedIndexName);
                if (currentIndexMetadata != null && currentIndexMetadata.getState() == IndexMetadata.State.OPEN) {
                    openIndexTargets.put(renamedIndexName, currentIndexMetadata.getIndex());
                }
            }
        } else {
            existingDataStreamTargets = List.of();
            openIndexTargets = Map.of();
        }

        // Now we can start the actual restore process by adding shards to be recovered in the cluster state
        // and updating cluster metadata (global and index) as needed
        submitUnbatchedTask(
            "restore_snapshot[" + snapshotId.getName() + ']',
            new RestoreSnapshotStateTask(
                listener,
                request,
                snapshot,
                featureStatesToRestore.keySet(),
                indicesToRestore,
                snapshotInfo,
                metadataBuilder.build(),
                dataStreamsToRestore.values(),
                updater,
                clusterService.getSettings(),
                restoreUUID,
                reportShardRestoring,
                requireDataStreamTemplates,
                existingDataStreamTargets,
                openIndexTargets,
                globalMetadataValidator
            )
        );
    }

    /**
     * A single destination for {@link #restoreSnapshotOverOpenIndices}. This represents the exact identity of the existing open index to
     * restore over, the repository-side identity of the snapshot index to restore it from, and that snapshot index's metadata.
     *
     * @param destinationIndex      the exact current identity (name and index UUID) of the open index to restore over, resolved by the
     *                              caller before submitting the restore, so that an index deleted and recreated under the same name is
     *                              never silently adopted
     * @param snapshotIndexId       the repository-side identity of the index to restore from within the snapshot
     * @param snapshotIndexMetadata the {@link IndexMetadata} exactly as recorded in the snapshot. The caller is not responsible for
     *                              applying {@link RestoreService#indexMetadataRestoreTransformer} because
     *                              {@link RestoreService#restoreSnapshotOverOpenIndices} applies it internally, the same as
     *                              {@link RestoreService#restoreSnapshot} does for every other index restored from a snapshot
     */
    public record OpenIndexRestoreTarget(Index destinationIndex, IndexId snapshotIndexId, IndexMetadata snapshotIndexMetadata) {
        public OpenIndexRestoreTarget {
            Objects.requireNonNull(destinationIndex, "destinationIndex");
            Objects.requireNonNull(snapshotIndexId, "snapshotIndexId");
            Objects.requireNonNull(snapshotIndexMetadata, "snapshotIndexMetadata");
        }
    }

    /**
     * Restores over already-open destination indices from pre-resolved targets, in one cluster-state update that atomically applies the
     * restored metadata and a new history UUID, rebuilds the index blocks, replaces routing with snapshot-recovery routing, adds the
     * correlated {@link RestoreInProgress} entry, and reroutes. Every target is validated before anything is mutated, so a conflict on any
     * one target, such as an active snapshot of the destination, leaves every destination unchanged.
     * <p>
     * Unlike {@link #restoreSnapshot}, this does not resolve indices by name against a {@link RestoreSnapshotRequest}. The caller supplies
     * the exact resolved {@link Index} identities and snapshot metadata for every target directly. Renaming, feature states, global state
     * restore, and partial restore are not supported here.
     * <p>
     * A retry that supplies the same {@code restoreUUID} as an already-applied restore observes the correlated {@link RestoreInProgress}
     * entry and is a no-op rather than a second initialization, but only while that first entry still exists. That entry is transient.
     * {@link #removeCompletedRestoresFromClusterState()} removes it once the restore completes. After it is gone, a retry carrying the same
     * {@code restoreUUID} is <em>not</em> deduplicated here, because restoring over an open index preserves the destination's index UUID,
     * so the exact-identity check in {@link #validateExistingOpenIndexForRestore} still passes and a second restore is initialized,
     * creating a fresh history UUID and discarding any writes accepted after the first restore completed. (This differs from
     * {@link #restoreOverExistingDataStreams}, whose post-cleanup retry instead fails, because that operation replaces the backing indices
     * with new UUIDs that no longer match the stale identity the retry carries.)
     * <p>
     * This method therefore provides at-most-once initialization only <em>while the restore is in progress</em>. Guaranteeing at-most-once
     * across the full restore lifecycle is the caller's responsibility: the intended production caller is a durable, resumable executor
     * (like a persistent task) that owns a stable identifier across retries and failovers, passes it here as the restore UUID, and must not
     * resubmit a restore it has already observed complete. The caller-supplied stable UUID is the main difference from the public
     * {@link #restoreSnapshot} path, which always creates a random restore UUID.
     *
     * @param restoreUUID the caller-supplied UUID correlating this restore, matching {@link RestoreInProgress.Entry#uuid()}
     */
    public void restoreSnapshotOverOpenIndices(
        ProjectId projectId,
        Snapshot snapshot,
        SnapshotInfo snapshotInfo,
        TimeValue masterNodeTimeout,
        String restoreUUID,
        List<OpenIndexRestoreTarget> targets,
        ActionListener<RestoreCompletionResponse> listener
    ) {
        restoreSnapshotOverOpenIndices(
            projectId,
            snapshot,
            snapshotInfo,
            masterNodeTimeout,
            restoreUUID,
            /* reportShardRestoring = */ false,
            targets,
            listener
        );
    }

    /**
     * As {@link #restoreSnapshotOverOpenIndices(ProjectId, Snapshot, SnapshotInfo, TimeValue, String, List, ActionListener)}, but the
     * caller states whether requests that hit a shard of this restore should fail with {@link ShardRestoringException}. That is off by
     * default, so a restore keeps the generic shard-unavailable errors unless its caller explicitly opts in here.
     *
     * <p>A retry that supplies the same {@code restoreUUID} as an existing {@link RestoreInProgress} entry applies nothing, so it never
     * changes {@code reportShardRestoring} for the existing restore: the value from the first call stays.
     *
     * @param reportShardRestoring {@code true} to have requests that hit a shard of this restore fail with
     *                             {@link ShardRestoringException}; see {@link RestoreInProgress.Entry#reportShardRestoring()}
     */
    public void restoreSnapshotOverOpenIndices(
        ProjectId projectId,
        Snapshot snapshot,
        SnapshotInfo snapshotInfo,
        TimeValue masterNodeTimeout,
        String restoreUUID,
        boolean reportShardRestoring,
        List<OpenIndexRestoreTarget> targets,
        ActionListener<RestoreCompletionResponse> listener
    ) {
        Objects.requireNonNull(targets, "targets");
        if (targets.isEmpty()) {
            throw new IllegalArgumentException("targets must not be empty");
        }
        final Map<String, IndexId> indicesToRestore = new HashMap<>();
        final Map<String, Index> openIndexTargets = new HashMap<>();
        final ProjectMetadata.Builder snapshotProjectBuilder = ProjectMetadata.builder(projectId);
        for (OpenIndexRestoreTarget target : targets) {
            final String name = target.destinationIndex().getName();
            indicesToRestore.put(name, target.snapshotIndexId());
            openIndexTargets.put(name, target.destinationIndex());
            // mirrors the equivalent step in #restoreSnapshot, after reading each IndexMetadata from the repository
            snapshotProjectBuilder.put(indexMetadataRestoreTransformer.updateIndexMetadata(target.snapshotIndexMetadata()), false);
        }
        final Metadata snapshotMetadata = Metadata.builder().put(snapshotProjectBuilder).build();
        final RestoreSnapshotRequest request = new RestoreSnapshotRequest(
            masterNodeTimeout,
            snapshot.getRepository(),
            snapshot.getSnapshotId().getName()
        );
        submitUnbatchedTask(
            "restore_snapshot_over_open_index[" + restoreUUID + "]",
            new RestoreSnapshotStateTask(
                listener,
                request,
                snapshot,
                Set.of(),
                indicesToRestore,
                snapshotInfo,
                snapshotMetadata,
                List.of(),
                (state, builder) -> {},
                clusterService.getSettings(),
                restoreUUID,
                reportShardRestoring,
                /* requireDataStreamTemplates = */ false,
                List.of(),
                openIndexTargets,
                state -> {}
            )
        );
    }

    /**
     * A single destination for {@link #restoreOverExistingDataStreams}: the exact identity of the existing data stream to delete and
     * restore over, the snapshot-side {@link DataStream} to restore, and the repository-side identity plus metadata of every backing and
     * failure-store index the snapshot-side data stream references.
     *
     * @param destinationDataStream the exact current identity (name plus exact backing/failure {@link Index} identities) of the data
     *                              stream to delete and restore over, resolved by the caller before submitting the restore, so
     *                              that a data stream deleted and recreated under the same name is never silently adopted
     * @param snapshotDataStream    the data stream as recorded in the snapshot, to be restored under the same name
     * @param snapshotIndices       every backing/failure-store index referenced by {@code snapshotDataStream}, keyed by name
     */
    public record DataStreamRestoreTarget(
        DataStream destinationDataStream,
        DataStream snapshotDataStream,
        Map<String, SnapshotIndex> snapshotIndices
    ) {
        public DataStreamRestoreTarget {
            if (destinationDataStream.getName().equals(snapshotDataStream.getName()) == false) {
                throw new IllegalArgumentException(
                    "cannot restore data stream ["
                        + snapshotDataStream.getName()
                        + "] over data stream ["
                        + destinationDataStream.getName()
                        + "] because a restore over an existing data stream only supports restoring it over one of the same name"
                );
            }
            final Set<String> expectedIndexNames = Stream.concat(
                snapshotDataStream.getIndices().stream(),
                snapshotDataStream.getFailureIndices().stream()
            ).map(Index::getName).collect(Collectors.toSet());
            if (snapshotIndices.keySet().equals(expectedIndexNames) == false) {
                throw new IllegalArgumentException(
                    "cannot restore data stream ["
                        + destinationDataStream.getName()
                        + "] because the supplied indices to restore do not exactly match its backing and failure-store indices"
                );
            }
            for (Map.Entry<String, SnapshotIndex> entry : snapshotIndices.entrySet()) {
                final SnapshotIndex snapshotIndex = entry.getValue();
                if (entry.getKey().equals(snapshotIndex.indexId().getName()) == false
                    || entry.getKey().equals(snapshotIndex.metadata().getIndex().getName()) == false) {
                    throw new IllegalArgumentException(
                        "cannot restore data stream ["
                            + destinationDataStream.getName()
                            + "] because index ["
                            + entry.getKey()
                            + "] does not match the name of its supplied IndexId or IndexMetadata"
                    );
                }
            }
        }

        /**
         * The repository-side identity and metadata of a single index within a snapshot, neither of which is derivable from the
         * {@link DataStream}'s own {@link Index} references: {@link IndexId} is a repository-generated identifier distinct from the
         * index's cluster-side UUID, and {@link IndexMetadata} (settings, mappings, aliases) isn't part of {@link DataStream} at all.
         *
         * @param metadata the {@link IndexMetadata} exactly as recorded in the snapshot, e.g. from {@link
         *                 Repository#getSnapshotIndexMetaData}; the caller is not responsible for applying
         *                 {@link RestoreService#indexMetadataRestoreTransformer}, {@link RestoreService#restoreOverExistingDataStreams}
         *                 applies it internally, the same as {@link RestoreService#restoreSnapshot} does for every other index restored
         *                 from a snapshot
         */
        public record SnapshotIndex(IndexId indexId, IndexMetadata metadata) {}
    }

    /**
     * The atomic delete-and-restore operation for existing data streams: deletes the given destination data streams and their
     * backing/failure-store indices and restores the corresponding snapshot data streams under the same names, in one
     * cluster-state update that atomically removes the old destinations, applies the restored metadata, adds snapshot-recovery routing
     * for the newly-restored backing/failure indices, installs the correlated {@link RestoreInProgress} entry, and reroutes. Every target
     * is validated before anything is deleted, so a conflict on any one target leaves every destination unchanged.
     * <p>
     * Unlike {@link #restoreSnapshot}, this does not resolve indices or data streams by name against a {@link RestoreSnapshotRequest}:
     * the caller has already completed backup lookup, source expansion, destination mapping, and preflight, and supplies the
     * exact resolved {@link DataStream} identity and snapshot metadata for every target directly. Renaming, feature states, global state
     * restore, and partial restore are not supported here.
     * <p>
     * A retry that supplies the same {@code restoreUUID} as an already-applied restore observes the correlated
     * {@link RestoreInProgress} entry and is a no-op rather than a second initialization while that first entry still exists. If that
     * first entry no longer exists, the retry will fail because the check now sees the restored backing/failure indices' new UUIDs and
     * rejects the stale identity the retry still carries.
     *
     * @param restoreUUID               the caller-supplied UUID correlating this restore, matching {@link RestoreInProgress.Entry#uuid()}
     * @param snapshotDataStreamAliases every data-stream alias recorded in the snapshot's global metadata, keyed by alias name; only the
     *                                  entries that reference a data stream actually being restored are applied. Data-stream deletion
     *                                  removes the destination from every existing alias that referenced it, so this is the only source
     *                                  from which a restored data stream's aliases can be repopulated.
     */
    public void restoreOverExistingDataStreams(
        ProjectId projectId,
        Snapshot snapshot,
        SnapshotInfo snapshotInfo,
        TimeValue masterNodeTimeout,
        String restoreUUID,
        List<DataStreamRestoreTarget> targets,
        Map<String, DataStreamAlias> snapshotDataStreamAliases,
        ActionListener<RestoreCompletionResponse> listener
    ) {
        restoreOverExistingDataStreams(
            projectId,
            snapshot,
            snapshotInfo,
            masterNodeTimeout,
            restoreUUID,
            /* reportShardRestoring = */ false,
            targets,
            snapshotDataStreamAliases,
            listener
        );
    }

    /**
     * As
     * {@link #restoreOverExistingDataStreams(ProjectId, Snapshot, SnapshotInfo, TimeValue, String, List, Map, ActionListener)}, but the
     * caller states whether requests that hit a shard of this restore should fail with {@link ShardRestoringException}. That is off by
     * default, so a restore keeps the generic shard-unavailable errors unless its caller explicitly opts in here.
     *
     * <p>A retry that supplies the same {@code restoreUUID} as an existing {@link RestoreInProgress} entry applies nothing, so it never
     * changes {@code reportShardRestoring} for the existing restore: the value from the first call stays.
     *
     * @param reportShardRestoring {@code true} to have requests that hit a shard of this restore fail with
     *                             {@link ShardRestoringException}; see {@link RestoreInProgress.Entry#reportShardRestoring()}
     */
    public void restoreOverExistingDataStreams(
        ProjectId projectId,
        Snapshot snapshot,
        SnapshotInfo snapshotInfo,
        TimeValue masterNodeTimeout,
        String restoreUUID,
        boolean reportShardRestoring,
        List<DataStreamRestoreTarget> targets,
        Map<String, DataStreamAlias> snapshotDataStreamAliases,
        ActionListener<RestoreCompletionResponse> listener
    ) {
        final Map<String, IndexId> indicesToRestore = new HashMap<>();
        final Map<String, DataStream> dataStreamsToRestore = new HashMap<>();
        final ProjectMetadata.Builder snapshotProjectBuilder = ProjectMetadata.builder(projectId);
        for (DataStreamRestoreTarget target : targets) {
            dataStreamsToRestore.put(target.snapshotDataStream().getName(), target.snapshotDataStream());
            for (Map.Entry<String, DataStreamRestoreTarget.SnapshotIndex> entry : target.snapshotIndices().entrySet()) {
                indicesToRestore.put(entry.getKey(), entry.getValue().indexId());
                // mirrors the equivalent step in #restoreSnapshot, right after reading each IndexMetadata from the repository
                snapshotProjectBuilder.put(indexMetadataRestoreTransformer.updateIndexMetadata(entry.getValue().metadata()), false);
            }
        }
        final Map<String, DataStreamAlias> restoredDataStreamAliases = new HashMap<>();
        for (DataStreamAlias alias : snapshotDataStreamAliases.values()) {
            final DataStreamAlias intersected = alias.intersect(dataStreamsToRestore::containsKey);
            if (intersected.getDataStreams().isEmpty() == false) {
                restoredDataStreamAliases.put(alias.getName(), intersected);
            }
        }
        snapshotProjectBuilder.dataStreams(dataStreamsToRestore, restoredDataStreamAliases);
        final Metadata snapshotMetadata = Metadata.builder().put(snapshotProjectBuilder).build();
        final RestoreSnapshotRequest request = new RestoreSnapshotRequest(
            masterNodeTimeout,
            snapshot.getRepository(),
            snapshot.getSnapshotId().getName()
        );
        submitUnbatchedTask(
            "restore_snapshot_over_existing_data_stream[" + restoreUUID + "]",
            new RestoreSnapshotStateTask(
                listener,
                request,
                snapshot,
                Set.of(),
                indicesToRestore,
                snapshotInfo,
                snapshotMetadata,
                dataStreamsToRestore.values(),
                (state, builder) -> {},
                clusterService.getSettings(),
                restoreUUID,
                reportShardRestoring,
                // the data streams that are restored over already have to have a matching template, see
                // validateAndDeleteExistingDataStreams
                /* requireDataStreamTemplates = */ false,
                List.copyOf(targets),
                Map.of(),
                state -> {}
            )
        );
    }

    /**
     * Fails if the name that a data stream is restored to has no matching index template
     * with a data stream configuration in {@code project}.
     * System data streams are not checked, they have no templates.
     *
     * @throws MissingDataStreamTemplateException for the first data stream that has no template
     */
    private static void ensureDataStreamTemplatesExist(
        Collection<DataStream> dataStreams,
        RestoreSnapshotRequest request,
        ProjectMetadata project
    ) {
        for (DataStream dataStream : dataStreams) {
            if (dataStream.isSystem() == false) {
                final String destination = renameDataStream(dataStream.getName(), request);
                try {
                    MetadataCreateDataStreamService.lookupTemplateForDataStream(destination, project);
                } catch (IllegalArgumentException e) {
                    throw new MissingDataStreamTemplateException(destination, e);
                }
            }
        }
    }

    private void validateDataStreamTemplatesExistAndWarnIfMissing(
        Map<String, DataStream> dataStreamsToRestore,
        SnapshotInfo snapshotInfo,
        Metadata globalMetadata
    ) {
        final var projectId = snapshotInfo.projectId();
        Stream<ComposableIndexTemplate> streams = Stream.concat(
            clusterService.state().metadata().getProject(projectId).templatesV2().values().stream(),
            globalMetadata == null ? Stream.empty() : globalMetadata.getProject(projectId).templatesV2().values().stream()
        );

        Set<String> templatePatterns = streams.filter(cit -> cit.getDataStreamTemplate() != null)
            .flatMap(cit -> cit.indexPatterns().stream())
            .collect(Collectors.toSet());
        warnIfIndexTemplateMissing(dataStreamsToRestore, templatePatterns, snapshotInfo);
    }

    // Visible for testing
    static void warnIfIndexTemplateMissing(
        Map<String, DataStream> dataStreamsToRestore,
        Set<String> templatePatterns,
        SnapshotInfo snapshotInfo
    ) {
        for (var entry : dataStreamsToRestore.entrySet()) {
            String name = entry.getKey();
            DataStream dataStream = entry.getValue();
            if (dataStream.isSystem() == false && templatePatterns.stream().noneMatch(pattern -> Regex.simpleMatch(pattern, name))) {
                String warningMessage = format(
                    "Snapshot [%s] contains data stream [%s] but custer does not have a matching index template. This will cause"
                        + " rollover to fail until a matching index template is created",
                    snapshotInfo.snapshot(),
                    name
                );
                logger.warn(() -> warningMessage);
                HeaderWarning.addWarning(warningMessage);
            }
        }
    }

    @SuppressForbidden(reason = "legacy usage of unbatched task") // TODO add support for batching here
    private void submitUnbatchedTask(String source, ClusterStateUpdateTask task) {
        clusterService.submitUnbatchedStateUpdateTask(source, task);
    }

    private void setRefreshRepositoryUuidOnRestore(boolean refreshRepositoryUuidOnRestore) {
        this.refreshRepositoryUuidOnRestore = refreshRepositoryUuidOnRestore;
    }

    /**
     * Best-effort attempt to make sure that we know all the repository UUIDs. Calls {@link Repository#getRepositoryData} on every
     * {@link BlobStoreRepository} with a missing UUID.
     *
     * @param enabled             If {@code false} this method completes the listener immediately
     * @param projectId           project for the restore
     * @param repositoriesService Supplies the repositories to check
     * @param onCompletion        Action that is executed when all repositories have been refreshed.
     * @param responseExecutor    Executor on which to execute {@code onCompletion} if not using the calling thread.
     */
    // Exposed for tests
    static void refreshRepositoryUuids(
        boolean enabled,
        ProjectId projectId,
        RepositoriesService repositoriesService,
        Runnable onCompletion,
        Executor responseExecutor
    ) {
        try (var refs = new RefCountingRunnable(onCompletion)) {
            if (enabled == false) {
                logger.debug("repository UUID refresh is disabled");
                return;
            }

            for (Repository repository : repositoriesService.getProjectRepositories(projectId).values()) {
                // We only care about BlobStoreRepositories because they're the only ones that can contain a searchable snapshot, and we
                // only care about ones with missing UUIDs. It's possible to have the UUID change from under us if, e.g., the repository was
                // wiped by an external force, but in this case any searchable snapshots are lost anyway so it doesn't really matter.
                if (repository instanceof BlobStoreRepository && repository.getMetadata().uuid().equals(RepositoryData.MISSING_UUID)) {
                    final var repositoryName = repository.getMetadata().name();
                    logger.info("refreshing repository UUID for repository [{}]", repositoryName);
                    repository.getRepositoryData(responseExecutor, ActionListener.releaseAfter(new ActionListener<>() {
                        @Override
                        public void onResponse(RepositoryData repositoryData) {
                            logger.debug(() -> format("repository UUID [%s] refresh completed", repositoryName));
                        }

                        @Override
                        public void onFailure(Exception e) {
                            logger.debug(() -> format("repository UUID [%s] refresh failed", repositoryName), e);
                        }
                    }, refs.acquire()));
                }
            }
        }
    }

    private boolean isSystemIndex(IndexMetadata indexMetadata) {
        return indexMetadata.isSystem() || systemIndices.isSystemName(indexMetadata.getIndex().getName());
    }

    private Tuple<Map<String, DataStream>, Map<String, DataStreamAlias>> getDataStreamsToRestore(
        Repository repository,
        SnapshotId snapshotId,
        SnapshotInfo snapshotInfo,
        Metadata globalMetadata,
        List<String> requestIndices,
        Collection<String> featureStateDataStreams,
        boolean includeAliases
    ) {
        Map<String, DataStream> allDataStreams;
        Map<String, DataStreamAlias> dataStreamAliases;
        List<String> requestedDataStreams = filterIndices(
            snapshotInfo.dataStreams(),
            Stream.of(requestIndices, featureStateDataStreams).flatMap(Collection::stream).toArray(String[]::new),
            IndicesOptions.lenientExpand()
        );
        if (requestedDataStreams.isEmpty()) {
            allDataStreams = Map.of();
            dataStreamAliases = Map.of();
        } else {
            if (globalMetadata == null) {
                globalMetadata = repository.getSnapshotGlobalMetadata(snapshotId, deserializeProjectMetadata);
            }
            final ProjectId projectId = snapshotInfo.projectId();
            final Map<String, DataStream> dataStreamsInSnapshot = globalMetadata.getProject(projectId).dataStreams();
            allDataStreams = Maps.newMapWithExpectedSize(requestedDataStreams.size());
            Map<String, DataStream> systemDataStreams = new HashMap<>();
            for (String requestedDataStream : requestedDataStreams) {
                final DataStream dataStreamInSnapshot = dataStreamsInSnapshot.get(requestedDataStream);
                assert dataStreamInSnapshot != null : "DataStream [" + requestedDataStream + "] not found in snapshot";

                if (dataStreamInSnapshot.isSystem() == false) {
                    allDataStreams.put(requestedDataStream, dataStreamInSnapshot);
                } else if (requestIndices.contains(requestedDataStream)) {
                    throw new IllegalArgumentException(
                        format(
                            "requested system data stream [%s], but system data streams can only be restored as part of a feature state",
                            requestedDataStream
                        )
                    );
                } else if (featureStateDataStreams.contains(requestedDataStream)) {
                    allDataStreams.put(requestedDataStream, dataStreamInSnapshot);
                    systemDataStreams.put(requestedDataStream, dataStreamInSnapshot);
                } else {
                    logger.debug(
                        "omitting system data stream [{}] from snapshot restoration because its feature state was not requested",
                        requestedDataStream
                    );
                }
            }
            if (includeAliases || systemDataStreams.isEmpty() == false) {
                dataStreamAliases = new HashMap<>();
                final Map<String, DataStreamAlias> dataStreamAliasesInSnapshot = globalMetadata.getProject(projectId).dataStreamAliases();
                Map<String, DataStream> dataStreamsWithAliases = includeAliases ? allDataStreams : systemDataStreams;
                for (DataStreamAlias alias : dataStreamAliasesInSnapshot.values()) {
                    DataStreamAlias copy = alias.intersect(dataStreamsWithAliases.keySet()::contains);
                    if (copy.getDataStreams().isEmpty() == false) {
                        dataStreamAliases.put(alias.getName(), copy);
                    }
                }
            } else {
                dataStreamAliases = Map.of();
            }
        }
        return new Tuple<>(allDataStreams, dataStreamAliases);
    }

    private Map<String, List<String>> getFeatureStatesToRestore(
        RestoreSnapshotRequest request,
        SnapshotInfo snapshotInfo,
        Snapshot snapshot
    ) {
        if (snapshotInfo.featureStates() == null) {
            return Collections.emptyMap();
        }
        final Map<String, List<String>> snapshotFeatureStates = snapshotInfo.featureStates()
            .stream()
            .collect(Collectors.toMap(SnapshotFeatureInfo::getPluginName, SnapshotFeatureInfo::getIndices));

        final Map<String, List<String>> featureStatesToRestore;
        final String[] requestedFeatureStates = request.featureStates();

        if (requestedFeatureStates == null || requestedFeatureStates.length == 0) {
            // Handle the default cases - defer to the global state value
            if (request.includeGlobalState()) {
                featureStatesToRestore = new HashMap<>(snapshotFeatureStates);
            } else {
                featureStatesToRestore = Collections.emptyMap();
            }
        } else if (requestedFeatureStates.length == 1 && NO_FEATURE_STATES_VALUE.equalsIgnoreCase(requestedFeatureStates[0])) {
            // If there's exactly one value and it's "none", include no states
            featureStatesToRestore = Collections.emptyMap();
        } else {
            // Otherwise, handle the list of requested feature states
            final Set<String> requestedStates = Set.of(requestedFeatureStates);
            if (requestedStates.contains(NO_FEATURE_STATES_VALUE)) {
                throw new SnapshotRestoreException(
                    snapshot,
                    "the feature_states value ["
                        + NO_FEATURE_STATES_VALUE
                        + "] indicates that no feature states should be restored, but other feature states were requested: "
                        + requestedStates
                );
            }
            if (snapshotFeatureStates.keySet().containsAll(requestedStates) == false) {
                Set<String> nonExistingRequestedStates = new HashSet<>(requestedStates);
                nonExistingRequestedStates.removeAll(snapshotFeatureStates.keySet());
                throw new SnapshotRestoreException(
                    snapshot,
                    "requested feature states [" + nonExistingRequestedStates + "] are not present in snapshot"
                );
            }
            featureStatesToRestore = new HashMap<>(snapshotFeatureStates);
            featureStatesToRestore.keySet().retainAll(requestedStates);
        }

        final List<String> featuresNotOnThisNode = featureStatesToRestore.keySet()
            .stream()
            .filter(s -> systemIndices.getFeatureNames().contains(s) == false)
            .toList();
        if (featuresNotOnThisNode.isEmpty() == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "requested feature states "
                    + featuresNotOnThisNode
                    + " are present in "
                    + "snapshot but those features are not installed on the current master node"
            );
        }
        return featureStatesToRestore;
    }

    /**
     * Resolves a set of index names that currently exist in the cluster that are part of a feature state which is about to be restored,
     * and should therefore be removed prior to restoring those feature states from the snapshot.
     *
     * @param projectMetadata The current project metadata
     * @param featureStatesToRestore A set of feature state names that are about to be restored
     * @return A set of index names that should be removed based on the feature states being restored
     */
    private Set<Index> resolveSystemIndicesToDelete(ProjectMetadata projectMetadata, Set<String> featureStatesToRestore) {
        if (featureStatesToRestore == null) {
            return Collections.emptySet();
        }

        return featureStatesToRestore.stream()
            .map(systemIndices::getFeature)
            .filter(Objects::nonNull) // Features that aren't present on this node will be warned about in `getFeatureStatesToRestore`
            .flatMap(feature -> feature.getIndexDescriptors().stream())
            .flatMap(descriptor -> descriptor.getMatchingIndices(projectMetadata).stream())
            .map(indexName -> {
                assert projectMetadata.hasIndex(indexName) : "index [" + indexName + "] not found in metadata but must be present";
                return projectMetadata.indices().get(indexName).getIndex();
            })
            .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Resolves a set of datastream names that currently exist in the cluster that are part of a feature state which is
     * about to be restored, and should therefore be removed prior to restoring those feature states from the snapshot.
     *
     * @param projectMetadata        The current project metadata
     * @param featureStatesToRestore A set of feature state names that are about to be restored
     * @return A set of datastream names that should be removed based on the feature states being restored
     */
    private Set<DataStream> resolveSystemDataStreamsToDelete(ProjectMetadata projectMetadata, Set<String> featureStatesToRestore) {
        if (featureStatesToRestore == null) {
            return Collections.emptySet();
        }

        return featureStatesToRestore.stream()
            .map(systemIndices::getFeature)
            .filter(Objects::nonNull) // Features that aren't present on this node will be warned about in `getFeatureStatesToRestore`
            .flatMap(feature -> feature.getDataStreamDescriptors().stream())
            .map(SystemDataStreamDescriptor::getDataStreamName)
            .filter(datastreamName -> projectMetadata.dataStreams().containsKey(datastreamName))
            .map(dataStreamName -> projectMetadata.dataStreams().get(dataStreamName))
            .collect(Collectors.toUnmodifiableSet());
    }

    // visible for testing
    static void ensureNoDataStreamMatchesSystemIndexPattern(
        Collection<DataStream> dataStreams,
        RestoreSnapshotRequest request,
        SystemIndices systemIndices,
        Snapshot snapshot
    ) {
        final List<String> conflicts = new ArrayList<>();
        for (DataStream dataStream : dataStreams) {
            final String restoredName = renameDataStream(dataStream.getName(), request);
            final SystemIndexDescriptor matchingDescriptor = systemIndices.findMatchingDescriptor(restoredName);
            if (matchingDescriptor != null) {
                final String target = restoredName.equals(dataStream.getName())
                    ? "[" + restoredName + "]"
                    : "[" + dataStream.getName() + "] as [" + restoredName + "]";
                conflicts.add(target + " matches [" + matchingDescriptor.getIndexPattern() + "]");
            }
        }
        if (conflicts.isEmpty() == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot restore data streams matching system index patterns: " + String.join(", ", conflicts) + "; rename or exclude them"
            );
        }
    }

    // visible for testing
    static DataStream updateDataStream(DataStream dataStream, ProjectMetadata.Builder projectMetadata, RestoreSnapshotRequest request) {
        String dataStreamName = renameDataStream(dataStream.getName(), request);
        List<Index> updatedIndices = dataStream.getIndices()
            .stream()
            .map(i -> projectMetadata.get(renameIndex(i.getName(), request, true, false)).getIndex())
            .toList();
        List<Index> updatedFailureIndices = dataStream.getFailureComponent()
            .getIndices()
            .stream()
            .map(i -> projectMetadata.get(renameIndex(i.getName(), request, false, true)).getIndex())
            .toList();
        return dataStream.copy()
            .setName(dataStreamName)
            .setBackingIndices(dataStream.getDataComponent().copy().setIndices(updatedIndices).build())
            .setFailureIndices(dataStream.getFailureComponent().copy().setIndices(updatedFailureIndices).build())
            .build();
    }

    private static String renameDataStream(String dataStreamName, RestoreSnapshotRequest request) {
        if (request.renamePattern() != null && request.renameReplacement() != null) {
            return dataStreamName.replaceAll(request.renamePattern(), request.renameReplacement());
        }
        return dataStreamName;
    }

    /**
     * Puts the data streams that are restored over back in the aliases that they were in before, with the filters and the write data
     * stream flags that they had there. A data stream that is restored over is deleted and created again, and deleting a data stream
     * removes it from all of its aliases. When the aliases of the snapshot are not restored, nothing else would put them back, and the
     * aliases that exist are meant to be the ones that are in effect after the restore, like they are for an index that is restored over.
     *
     * @param before            the project before the data streams that are restored over were deleted
     * @param replacedTargets   the data streams that are restored over
     * @param restored          the project after the restore, which has the data streams that were restored
     */
    // visible for testing
    static void keepAliasesOfReplacedDataStreams(
        ProjectMetadata before,
        Collection<DataStreamRestoreTarget> replacedTargets,
        ProjectMetadata.Builder restored
    ) {
        for (DataStreamRestoreTarget target : replacedTargets) {
            final String dataStream = target.destinationDataStream().getName();
            for (DataStreamAlias alias : before.dataStreamAliases().values()) {
                if (alias.getDataStreams().contains(dataStream)) {
                    final CompressedXContent filter = alias.getFilter(dataStream);
                    restored.put(
                        alias.getName(),
                        dataStream,
                        dataStream.equals(alias.getWriteDataStream()),
                        filter == null ? null : filter.string()
                    );
                }
            }
        }
    }

    public static RestoreInProgress updateRestoreStateWithDeletedIndices(RestoreInProgress oldRestore, Set<Index> deletedIndices) {
        boolean changesMade = false;
        RestoreInProgress.Builder builder = new RestoreInProgress.Builder();
        for (RestoreInProgress.Entry entry : oldRestore) {
            ImmutableOpenMap.Builder<ShardId, ShardRestoreStatus> shardsBuilder = null;
            for (Map.Entry<ShardId, ShardRestoreStatus> cursor : entry.shards().entrySet()) {
                ShardId shardId = cursor.getKey();
                if (deletedIndices.contains(shardId.getIndex())) {
                    changesMade = true;
                    if (shardsBuilder == null) {
                        shardsBuilder = ImmutableOpenMap.builder(entry.shards());
                    }
                    shardsBuilder.put(
                        shardId,
                        ShardRestoreStatus.failed(null, RestoreInProgress.ShardRestoreFailureReason.INDEX_DELETED, "index was deleted")
                    );
                }
            }
            if (shardsBuilder != null) {
                ImmutableOpenMap<ShardId, ShardRestoreStatus> shards = shardsBuilder.build();
                builder.add(
                    new RestoreInProgress.Entry(
                        entry.uuid(),
                        entry.snapshot(),
                        overallState(RestoreInProgress.State.STARTED, shards),
                        entry.quiet(),
                        entry.indices(),
                        shards,
                        entry.reportShardRestoring()
                    )
                );
            } else {
                builder.add(entry);
            }
        }
        if (changesMade) {
            return builder.build();
        } else {
            return oldRestore;
        }
    }

    /**
     * Result of starting a restore.
     *
     * @param restoreInfo the outcome if all shard statuses were final at initialization, or {@code null} if shard results were pending
     */
    public record RestoreCompletionResponse(String uuid, Snapshot snapshot, @Nullable RestoreInfo restoreInfo) {}

    /**
     * The failure of a restore that requires index templates for its data streams (see
     * {@link #restoreSnapshot(ProjectId, RestoreSnapshotRequest, String, boolean, boolean, ActionListener, BiConsumer)}) when no
     * index template with a data stream configuration matches the name that one of them is restored to. It is an
     * {@link IllegalArgumentException} with the message of creating that data stream, so that it is the same bad request, which lets
     * the caller tell it apart from the other failures of a restore by its type and not by its message.
     */
    public static final class MissingDataStreamTemplateException extends IllegalArgumentException {

        private final String dataStream;

        public MissingDataStreamTemplateException(String dataStream, IllegalArgumentException cause) {
            super(cause.getMessage(), cause);
            this.dataStream = dataStream;
        }

        /** The name that the data stream is restored to, after the renaming of the restore, which no index template matches. */
        public String dataStream() {
            return dataStream;
        }
    }

    public static class RestoreInProgressUpdater implements RoutingChangesObserver {

        /**
         * Records nothing and leaves {@link RestoreInProgress} unchanged. Used for allocation simulation.
         */
        public static final RestoreInProgressUpdater NOOP = new RestoreInProgressUpdater() {
            @Override
            public void shardStarted(ShardRouting initializingShard, ShardRouting startedShard) {}

            @Override
            public void shardFailed(ShardRouting failedShard, UnassignedInfo unassignedInfo) {}

            @Override
            public void shardInitialized(ShardRouting unassignedShard, ShardRouting initializedShard) {}

            @Override
            public void unassignedInfoUpdated(ShardRouting unassignedShard, UnassignedInfo newUnassignedInfo) {}

            @Override
            public RestoreInProgress applyChanges(RestoreInProgress oldRestore) {
                return oldRestore;
            }
        };

        // Map of RestoreUUID to a of changes to the shards' restore statuses
        private final Map<String, Map<ShardId, ShardRestoreStatus>> shardChanges = new HashMap<>();

        @Override
        public void shardStarted(ShardRouting initializingShard, ShardRouting startedShard) {
            // mark snapshot as completed
            if (initializingShard.primary()) {
                RecoverySource recoverySource = initializingShard.recoverySource();
                if (recoverySource.getType() == RecoverySource.Type.SNAPSHOT) {
                    changes(recoverySource).put(
                        initializingShard.shardId(),
                        new ShardRestoreStatus(initializingShard.currentNodeId(), RestoreInProgress.State.SUCCESS)
                    );
                }
            }
        }

        @Override
        public void shardFailed(ShardRouting failedShard, UnassignedInfo unassignedInfo) {
            if (failedShard.primary() && failedShard.initializing()) {
                RecoverySource recoverySource = failedShard.recoverySource();
                if (recoverySource.getType() == RecoverySource.Type.SNAPSHOT) {
                    // mark restore entry for this shard as failed when it's due to a file corruption. There is no need wait on retries
                    // to restore this shard on another node if the snapshot files are corrupt. In case where a node just left or crashed,
                    // however, we only want to acknowledge the restore operation once it has been successfully restored on another node.
                    if (unassignedInfo.failure() != null && Lucene.isCorruptionException(unassignedInfo.failure().getCause())) {
                        changes(recoverySource).put(
                            failedShard.shardId(),
                            ShardRestoreStatus.failed(
                                failedShard.currentNodeId(),
                                RestoreInProgress.ShardRestoreFailureReason.CORRUPTION,
                                unassignedInfo.failure().getCause().getMessage()
                            )
                        );
                    }
                }
            }
        }

        @Override
        public void shardInitialized(ShardRouting unassignedShard, ShardRouting initializedShard) {
            // if we force an empty primary, we should also fail the restore entry
            if (unassignedShard.recoverySource().getType() == RecoverySource.Type.SNAPSHOT
                && initializedShard.recoverySource().getType() != RecoverySource.Type.SNAPSHOT) {
                changes(unassignedShard.recoverySource()).put(
                    unassignedShard.shardId(),
                    ShardRestoreStatus.failed(
                        null,
                        RestoreInProgress.ShardRestoreFailureReason.RECOVERY_SOURCE_CHANGED,
                        "recovery source type changed from snapshot to " + initializedShard.recoverySource()
                    )
                );
            }
        }

        @Override
        public void unassignedInfoUpdated(ShardRouting unassignedShard, UnassignedInfo newUnassignedInfo) {
            RecoverySource recoverySource = unassignedShard.recoverySource();
            if (recoverySource.getType() == RecoverySource.Type.SNAPSHOT) {
                if (newUnassignedInfo.lastAllocationStatus() == UnassignedInfo.AllocationStatus.DECIDERS_NO) {
                    String reason = "shard could not be allocated to any of the nodes";
                    // A shard whose last allowed attempt failed with a more specific reason, such as corruption, in this same allocation is
                    // then refused by every node because its retries are used up. Keep the specific reason rather than this generic one.
                    changes(recoverySource).putIfAbsent(
                        unassignedShard.shardId(),
                        ShardRestoreStatus.failed(
                            unassignedShard.currentNodeId(),
                            RestoreInProgress.ShardRestoreFailureReason.NO_ELIGIBLE_NODE,
                            reason
                        )
                    );
                }
            }
        }

        /**
         * Helper method that creates update entry for the given recovery source's restore uuid
         * if such an entry does not exist yet.
         */
        private Map<ShardId, ShardRestoreStatus> changes(RecoverySource recoverySource) {
            assert recoverySource.getType() == RecoverySource.Type.SNAPSHOT;
            return shardChanges.computeIfAbsent(((SnapshotRecoverySource) recoverySource).restoreUUID(), k -> new HashMap<>());
        }

        public RestoreInProgress applyChanges(final RestoreInProgress oldRestore) {
            if (shardChanges.isEmpty() == false) {
                RestoreInProgress.Builder builder = new RestoreInProgress.Builder();
                for (RestoreInProgress.Entry entry : oldRestore) {
                    Map<ShardId, ShardRestoreStatus> updates = shardChanges.get(entry.uuid());
                    Map<ShardId, ShardRestoreStatus> shardStates = entry.shards();
                    if (updates != null && updates.isEmpty() == false) {
                        Map<ShardId, ShardRestoreStatus> shardsBuilder = new HashMap<>(shardStates);
                        for (Map.Entry<ShardId, ShardRestoreStatus> shard : updates.entrySet()) {
                            ShardId shardId = shard.getKey();
                            ShardRestoreStatus status = shardStates.get(shardId);
                            if (status == null || status.state().completed() == false) {
                                shardsBuilder.put(shardId, shard.getValue());
                            }
                        }

                        Map<ShardId, ShardRestoreStatus> shards = Map.copyOf(shardsBuilder);
                        RestoreInProgress.State newState = overallState(RestoreInProgress.State.STARTED, shards);
                        builder.add(
                            new RestoreInProgress.Entry(
                                entry.uuid(),
                                entry.snapshot(),
                                newState,
                                entry.quiet(),
                                entry.indices(),
                                shards,
                                entry.reportShardRestoring()
                            )
                        );
                    } else {
                        builder.add(entry);
                    }
                }
                return builder.build();
            } else {
                return oldRestore;
            }
        }
    }

    private static RestoreInProgress.State overallState(
        RestoreInProgress.State nonCompletedState,
        Map<ShardId, RestoreInProgress.ShardRestoreStatus> shards
    ) {
        boolean hasFailed = false;
        for (RestoreInProgress.ShardRestoreStatus status : shards.values()) {
            if (status.state().completed() == false) {
                return nonCompletedState;
            }
            if (status.state() == RestoreInProgress.State.FAILURE) {
                hasFailed = true;
            }
        }
        if (hasFailed) {
            return RestoreInProgress.State.FAILURE;
        } else {
            return RestoreInProgress.State.SUCCESS;
        }
    }

    public static boolean completed(Map<ShardId, RestoreInProgress.ShardRestoreStatus> shards) {
        for (RestoreInProgress.ShardRestoreStatus status : shards.values()) {
            if (status.state().completed() == false) {
                return false;
            }
        }
        return true;
    }

    public static int failedShards(Map<ShardId, RestoreInProgress.ShardRestoreStatus> shards) {
        int failedShards = 0;
        for (RestoreInProgress.ShardRestoreStatus status : shards.values()) {
            if (status.state() == RestoreInProgress.State.FAILURE) {
                failedShards++;
            }
        }
        return failedShards;
    }

    private static String renameIndex(String index, RestoreSnapshotRequest request, boolean isBackingIndex, boolean isFailureStore) {
        if (request.renameReplacement() == null || request.renamePattern() == null) {
            return index;
        }
        String prefix = null;
        if (isBackingIndex && index.startsWith(DataStream.BACKING_INDEX_PREFIX)) {
            prefix = DataStream.BACKING_INDEX_PREFIX;
        }
        if (isFailureStore && index.startsWith(DataStream.FAILURE_STORE_PREFIX)) {
            prefix = DataStream.FAILURE_STORE_PREFIX;
        }
        String renamedIndex;
        if (prefix != null) {
            index = index.substring(prefix.length());
        }
        renamedIndex = safeRenameIndex(index, request.renamePattern(), request.renameReplacement());
        if (prefix != null) {
            renamedIndex = prefix + renamedIndex;
        }
        return renamedIndex;
    }

    private static Map<String, IndexId> renamedIndices(
        RestoreSnapshotRequest request,
        List<String> filteredIndices,
        Set<String> dataStreamBackingIndices,
        Set<String> dataStreamFailureIndices,
        Set<String> featureIndices,
        RepositoryData repositoryData
    ) {
        Map<String, IndexId> renamedIndices = new HashMap<>();
        for (String index : filteredIndices) {
            String renamedIndex;
            if (featureIndices.contains(index)) {
                // Don't rename system indices
                renamedIndex = index;
            } else {
                renamedIndex = renameIndex(
                    index,
                    request,
                    dataStreamBackingIndices.contains(index),
                    dataStreamFailureIndices.contains(index)
                );
            }
            IndexId previousIndex = renamedIndices.put(renamedIndex, repositoryData.resolveIndexId(index));
            if (previousIndex != null) {
                throw new SnapshotRestoreException(
                    request.repository(),
                    request.snapshot(),
                    "indices [" + index + "] and [" + previousIndex.getName() + "] are renamed into the same index [" + renamedIndex + "]"
                );
            }
        }
        return Collections.unmodifiableMap(renamedIndices);
    }

    /**
     * Checks that snapshots can be restored and have compatible version
     * @param repository      repository name
     * @param snapshotInfo    snapshot metadata
     * @param preRestoreVersionChecks
     */
    static void validateSnapshotRestorable(
        RestoreSnapshotRequest request,
        RepositoryMetadata repository,
        SnapshotInfo snapshotInfo,
        List<BiConsumer<Snapshot, IndexVersion>> preRestoreVersionChecks
    ) {
        if (snapshotInfo.state().restorable() == false) {
            throw new SnapshotRestoreException(
                new Snapshot(snapshotInfo.projectId(), repository.name(), snapshotInfo.snapshotId()),
                "unsupported snapshot state [" + snapshotInfo.state() + "]"
            );
        }
        if (IndexVersion.current().before(snapshotInfo.version())) {
            throw new SnapshotRestoreException(
                new Snapshot(snapshotInfo.projectId(), repository.name(), snapshotInfo.snapshotId()),
                "the snapshot was created with version ["
                    + snapshotInfo.version().toReleaseVersion()
                    + "] which is higher than the version of this node ["
                    + IndexVersion.current().toReleaseVersion()
                    + "]"
            );
        }
        Snapshot snapshot = new Snapshot(snapshotInfo.projectId(), repository.name(), snapshotInfo.snapshotId());
        preRestoreVersionChecks.forEach(c -> c.accept(snapshot, snapshotInfo.version()));
        if (request.includeGlobalState() && snapshotInfo.includeGlobalState() == Boolean.FALSE) {
            throw new SnapshotRestoreException(
                new Snapshot(snapshotInfo.projectId(), repository.name(), snapshotInfo.snapshotId()),
                "cannot restore global state since the snapshot was created without global state"
            );
        }
    }

    public static boolean failed(SnapshotInfo snapshot, String index) {
        for (SnapshotShardFailure failure : snapshot.shardFailures()) {
            if (index.equals(failure.index())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the indices that are currently being restored and that are contained in the indices-to-check set.
     */
    public static Set<Index> restoringIndices(final ProjectState currentState, final Set<Index> indicesToCheck) {
        final Set<Index> indices = new HashSet<>();
        for (RestoreInProgress.Entry entry : RestoreInProgress.get(currentState.cluster())) {
            for (Map.Entry<ShardId, RestoreInProgress.ShardRestoreStatus> shard : entry.shards().entrySet()) {
                Index index = shard.getKey().getIndex();
                if (indicesToCheck.contains(index)
                    && shard.getValue().state().completed() == false
                    && currentState.metadata().index(index) != null) {
                    indices.add(index);
                }
            }
        }
        return indices;
    }

    public static RestoreInProgress.Entry restoreInProgress(ClusterState state, String restoreUUID) {
        return RestoreInProgress.get(state).get(restoreUUID);
    }

    /**
     * Fails the restore unless every node in the cluster supports recreating an {@link org.elasticsearch.index.IndexService} in place for a
     * restore over an already-open index (the open-to-open history-UUID transition a node without this feature cannot apply). Checked
     * against {@code currentState} at publish time, so a node lacking the feature that joined after the request was submitted is still
     * caught.
     */
    static void ensureClusterSupportsRestoreOverOpenIndex(FeatureService featureService, ClusterState currentState, Snapshot snapshot) {
        if (featureService.clusterHasFeature(currentState, RecoveryFeatures.RESTORE_OVER_OPEN_INDEX_RECREATES_INDEX_SERVICE) == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot restore over an open index because not every node in the cluster supports it yet"
            );
        }
    }

    // Older nodes cannot safely handle callbacks and cleanup for shard IDs removed by a restore.
    static void ensureClusterSupportsRestoreWithDifferentShardCounts(FeatureService featureService, ClusterState state, Snapshot snapshot) {
        if (featureService.clusterHasFeature(state, RecoveryFeatures.RESTORE_WITH_DIFFERENT_SHARD_COUNTS) == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot restore with a different shard count because not every node supports it yet"
            );
        }
    }

    /**
     * Validates a restore over an already-open index: the caller has explicitly authorized restoring over {@code expectedIndex} while it
     * stays open, so this replaces the ordinary closed-index validation rather than extending it. Preserves the same close-index safety
     * rule that blocks closing an index being snapshotted or already restored, without cancelling the conflicting operation.
     *
     * @param expectedIndex the exact identity (name and index UUID) of the destination the caller resolved before submitting this
     *                      cluster-state update, so that an index deleted and recreated under the same name is never silently adopted
     */
    static void validateExistingOpenIndexForRestore(
        Snapshot snapshot,
        ClusterState currentState,
        ProjectId projectId,
        IndexMetadata currentIndexMetadata,
        Index expectedIndex,
        boolean partial
    ) {
        if (currentIndexMetadata.getIndex().equals(expectedIndex) == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot restore over index [" + expectedIndex + "] because it no longer exists in the cluster state"
            );
        }
        // The caller resolved this destination as open, but it could have been closed by a concurrent operation between then and now. The
        // open-index restore path assumes an open-to-open transition, so we reject rather than proceed if the index is no longer open.
        if (currentIndexMetadata.getState() != IndexMetadata.State.OPEN) {
            throw new SnapshotRestoreException(snapshot, "cannot restore over index [" + expectedIndex + "] because it is no longer open");
        }
        if (partial) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot restore partial index [" + expectedIndex.getName() + "] because such index already exists"
            );
        }

        final ProjectState projectState = currentState.projectState(projectId);
        final Set<Index> indexAsSet = Set.of(expectedIndex);
        // An index being resharded is not rejected here. Restoring over it discards its resharding metadata along with everything
        // else (see restoreOverExistingIndex), and IndicesClusterStateService#isRestoreHistoryUuidTransition already tears down and
        // recreates every shard of the index as part of any open-index restore, which safely unwinds the in-progress split too.
        // Preserve the existing close-index safety rule: an index being snapshotted cannot be restored over in place either, and this
        // restore must not cancel or otherwise interfere with that snapshot.
        final Map<Snapshot, Set<Index>> snapshottingIndices = SnapshotsServiceUtils.snapshottingIndicesBySnapshot(projectState, indexAsSet);
        if (snapshottingIndices.isEmpty() == false) {
            throw new SnapshotInProgressException(
                "Cannot restore over index that is being snapshotted: "
                    + SnapshotsServiceUtils.describeSnapshottingIndices(snapshottingIndices)
                    + ". Try again after these snapshots finish, or cancel them."
            );
        }
        // Any restore already targeting this index is a genuine conflict.
        final Set<Index> restoringIndices = restoringIndices(projectState, indexAsSet);
        if (restoringIndices.isEmpty() == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot restore index [" + expectedIndex + "] because it is already being restored"
            );
        }
    }

    /**
     * Returns {@code true} when the given primary shard routing is actively being restored from a snapshot and that restore is still
     * in progress according to the supplied {@link RestoreInProgress} custom.
     *
     * <p>All seven conditions below must hold simultaneously. The chain exists to distinguish a genuine mid-restore INITIALIZING primary
     * from other INITIALIZING causes (peer recovery, empty-store allocation, relocation target), which must not be affected:
     *
     * <ol>
     *   <li>The routing's {@link RecoverySource} is a {@link SnapshotRecoverySource}; without this the shard is not being restored
     *       from a snapshot at all.</li>
     *   <li>The restore UUID is not {@link SnapshotRecoverySource#NO_API_RESTORE_UUID}; that sentinel marks searchable-snapshot
     *       allocations, which are not API-level restores and must not be treated as such.</li>
     *   <li>The UUID resolves to a live {@link RestoreInProgress.Entry}; without an entry the restore either never started or its
     *       cluster-state record has already been cleaned up.</li>
     *   <li>The entry's source snapshot matches the routing's recovery source snapshot; a mismatch would indicate corrupt or
     *       inconsistent cluster state, where the UUID in the shard routing does not agree with the snapshot recorded in the
     *       corresponding {@link RestoreInProgress.Entry}.</li>
     *   <li>The entry's overall state is not {@link RestoreInProgress.State#completed() completed}; this is a cheap early-exit
     *       before the per-shard lookup, since a completed entry implies all shard statuses are also completed.</li>
     *   <li>The entry contains this exact {@link org.elasticsearch.index.shard.ShardId}; it is legitimate for an entry to cover
     *       only a subset of an index's shards.</li>
     *   <li>The shard's restore status is not completed; a {@link RestoreInProgress.State#completed() completed} status
     *       ({@link RestoreInProgress.State#SUCCESS} or {@link RestoreInProgress.State#FAILURE}) means the restore is already
     *       done for this shard even though the cluster-state entry may not yet have been cleaned up.</li>
     * </ol>
     *
     * <p>The caller is responsible for passing a {@link RestoreInProgress} resolved from the same {@link ClusterState} as the
     * routing table that produced {@code primary}, so that the two cannot disagree.
     *
     * @param restoreInProgress the restore custom from the current cluster state
     * @param primary           the primary shard routing being evaluated; must be in the UNASSIGNED or INITIALIZING state
     * @return {@code true} if the shard is demonstrably mid-restore, {@code false} if any condition is not met
     */
    public static boolean isRestoringShardFromSnapshot(RestoreInProgress restoreInProgress, ShardRouting primary) {
        if (!(primary.recoverySource() instanceof SnapshotRecoverySource source)) {
            return false;
        }
        if (SnapshotRecoverySource.NO_API_RESTORE_UUID.equals(source.restoreUUID())) {
            return false;
        }
        RestoreInProgress.Entry entry = restoreInProgress.get(source.restoreUUID());
        if (entry == null) {
            logger.debug(
                "shard [{}] has restore UUID [{}] but no matching RestoreInProgress entry exists; treating shard as not actively restoring",
                primary.shardId(),
                source.restoreUUID()
            );
            return false;
        }
        if (entry.snapshot().equals(source.snapshot()) == false) {
            assert false
                : "shard ["
                    + primary.shardId()
                    + "] has restore UUID ["
                    + source.restoreUUID()
                    + "] that resolves to snapshot ["
                    + entry.snapshot()
                    + "] but routing recovery source names snapshot ["
                    + source.snapshot()
                    + "]";
            logger.error(
                "shard [{}] has restore UUID [{}] that resolves to snapshot [{}] but routing recovery source names snapshot [{}]; "
                    + "treating shard as not actively restoring",
                primary.shardId(),
                source.restoreUUID(),
                entry.snapshot(),
                source.snapshot()
            );
            return false;
        }
        if (entry.state().completed()) {
            return false;
        }
        RestoreInProgress.ShardRestoreStatus shardStatus = entry.shards().get(primary.shardId());
        if (shardStatus == null) {
            return false;
        }
        return shardStatus.state().completed() == false;
    }

    /**
     * Returns the {@link ShardRestoringException} that requests hitting the given shard should fail with, or {@code null} if they should
     * fail with the generic shard-unavailable errors as they did before the exception existed. The exception is returned only if the
     * shard's primary is currently in the UNASSIGNED or INITIALIZING state and the caller that started that restore asked for the restore
     * exception to be reported (see {@link RestoreInProgress.Entry#reportShardRestoring()}).
     *
     * <p>Both the routing table and the {@link RestoreInProgress} are read from {@code state}, which guarantees they are consistent with
     * each other.
     *
     * <p>A shard can still be recovering from a snapshot after its restore entry is gone, for example when a restore finishes with a failed
     * shard and its entry is cleaned up while the shard stays unassigned, or when the entry is lost in a master failover while the shard is
     * really still being restored. There is then no entry to say the restore asked for its shards to be reported, so {@code null} is
     * returned.
     *
     * @param projectId the project that contains the shard's index. Only that project's routing table is read, and the lookup fails if the
     *                  cluster state has no routing table for it
     * @param shardId   the shard to query
     * @param state     the cluster state to read from
     * @return the exception to fail with, or {@code null} if the shard is not being restored by a restore that reports its shards
     */
    @Nullable
    public static ShardRestoringException reportableRestoreException(ProjectId projectId, ShardId shardId, ClusterState state) {
        IndexRoutingTable indexRouting = state.routingTable(projectId).index(shardId.getIndex());
        if (indexRouting == null) {
            return null;
        }
        var shardTable = indexRouting.shard(shardId.id());
        if (shardTable == null) {
            return null;
        }
        String restoreUuid = findRestoreUuidToReport(RestoreInProgress.get(state), shardTable.primaryShard());
        return restoreUuid == null ? null : new ShardRestoringException(shardId.getIndexName(), restoreUuid);
    }

    /**
     * As {@link #reportableRestoreException(ProjectId, ShardId, ClusterState)}, for index-level callers that do not have a concrete
     * {@link ShardId} available at the point of failure. The exception is returned if any primary of the index qualifies.
     *
     * @param projectId the project that contains the index
     * @param index     the index to query
     * @param state     the cluster state to read from
     * @return the exception to fail with, or {@code null} if no primary of the index is being restored by a restore that reports its shards
     */
    @Nullable
    public static ShardRestoringException reportableRestoreException(ProjectId projectId, Index index, ClusterState state) {
        IndexRoutingTable indexRouting = state.routingTable(projectId).index(index);
        if (indexRouting == null) {
            return null;
        }
        RestoreInProgress restoreInProgress = RestoreInProgress.get(state);
        for (int i = 0; i < indexRouting.size(); i++) {
            String restoreUuid = findRestoreUuidToReport(restoreInProgress, indexRouting.shard(i).primaryShard());
            if (restoreUuid != null) {
                return new ShardRestoringException(index.getName(), restoreUuid);
            }
        }
        return null;
    }

    /**
     * Returns the restore UUID of the API-level restore that the given primary is being recovered by, but only if that restore asked for
     * its shards to be reported as {@link ShardRestoringException} (see {@link RestoreInProgress.Entry#reportShardRestoring()}).
     * Returns {@code null} if the primary is missing or active, if the shard is not mid-restore, or if the restore asked for the generic
     * shard-unavailable errors, so callers fall back to those errors without needing to know why.
     */
    @Nullable
    private static String findRestoreUuidToReport(RestoreInProgress restoreInProgress, @Nullable ShardRouting primary) {
        if (primary == null || primary.active()) {
            // STARTED or RELOCATING — restore is complete or this is not a restore
            return null;
        }
        if (isRestoringShardFromSnapshot(restoreInProgress, primary) == false) {
            return null;
        }
        String restoreUuid = ((SnapshotRecoverySource) primary.recoverySource()).restoreUUID();
        RestoreInProgress.Entry entry = restoreInProgress.get(restoreUuid);
        assert entry != null : "isRestoringShardFromSnapshot returned true without a matching entry for [" + restoreUuid + "]";
        return entry != null && entry.reportShardRestoring() ? restoreUuid : null;
    }

    /**
     * Set to true if {@link #removeCompletedRestoresFromClusterState()} already has an in-flight state update running that will clean up
     * all completed restores from the cluster state.
     */
    private volatile boolean cleanupInProgress = false;

    /**
     * Has the {@link RestoreProjectCustomUpdater} record a newly installed restore entry in {@code project}, or does nothing when
     * {@code entry} is {@code null} or the updater maintains no custom. Package-private for unit tests.
     */
    void applyRestoreInitializedUpdater(@Nullable RestoreInProgress.Entry entry, ProjectMetadata.Builder project) {
        final String type = customUpdater.projectCustomType();
        if (entry == null || type == null) {
            return;
        }
        final Metadata.ProjectCustom updated = customUpdater.onRestoreInitialized(entry, project.getCustom(type));
        if (updated != null) {
            project.putCustom(type, updated);
        }
    }

    /**
     * Has the {@link RestoreProjectCustomUpdater} record the completion of {@code entry} in {@code updatedCustoms}, which holds the customs
     * changed so far by the same cleanup, keyed by project. Does nothing when {@code project} is {@code null}, because it is gone, or when
     * the updater maintains no custom. The updater is given the custom from {@code updatedCustoms} if an earlier entry of the cleanup
     * changed it, and the one in {@code project} otherwise. Package-private for unit tests.
     */
    void applyRestoreCompletedUpdater(
        RestoreInProgress.Entry entry,
        @Nullable ProjectMetadata project,
        Map<ProjectId, Metadata.ProjectCustom> updatedCustoms
    ) {
        final String type = customUpdater.projectCustomType();
        if (project == null || type == null) {
            return;
        }
        final Metadata.ProjectCustom current = updatedCustoms.containsKey(project.id())
            ? updatedCustoms.get(project.id())
            : project.custom(type);
        final Metadata.ProjectCustom updated = customUpdater.onRestoreCompleted(entry, project, current);
        if (updated != null) {
            updatedCustoms.put(project.id(), updated);
        }
    }

    /**
     * Has the {@link RestoreProjectCustomUpdater} record each completed {@link RestoreInProgress} entry in its project's custom, then
     * removes those entries. The updater runs before the entry is removed, and its result is published in the same update, so the two
     * appear atomically. Package-private for unit tests.
     */
    ClusterState executeRestoreCleanup(ClusterState currentState) {
        final String customType = customUpdater.projectCustomType();
        final Map<ProjectId, Metadata.ProjectCustom> updatedCustoms = new HashMap<>();
        RestoreInProgress.Builder restoreInProgressBuilder = new RestoreInProgress.Builder();
        boolean changed = false;
        for (RestoreInProgress.Entry entry : RestoreInProgress.get(currentState)) {
            if (entry.state().completed()) {
                logger.log(
                    entry.quiet() ? Level.DEBUG : Level.INFO,
                    "completed restore of snapshot [{}] with state [{}]",
                    entry.snapshot(),
                    entry.state()
                );
                // Record the completion before the entry disappears from cluster state.
                try {
                    applyRestoreCompletedUpdater(
                        entry,
                        currentState.metadata().projects().get(entry.snapshot().getProjectId()),
                        updatedCustoms
                    );
                    changed = true;
                } catch (Exception e) {
                    logger.warn(
                        () -> format(
                            "failed to record the completion of restore [%s] of snapshot [%s]; retaining the entry to retry",
                            entry.uuid(),
                            entry.snapshot()
                        ),
                        e
                    );
                    restoreInProgressBuilder.add(entry);
                }
            } else {
                restoreInProgressBuilder.add(entry);
            }
        }
        if (changed == false) {
            return currentState;
        }
        // Only the projects that an updater changed are replaced. Anything else, including every project when nothing is maintained, is
        // kept as it is rather than rebuilt.
        Metadata metadata = currentState.metadata();
        for (Map.Entry<ProjectId, Metadata.ProjectCustom> updated : updatedCustoms.entrySet()) {
            metadata = metadata.withUpdatedProject(
                ProjectMetadata.builder(metadata.getProject(updated.getKey())).putCustom(customType, updated.getValue()).build()
            );
        }
        final ClusterState.Builder builder = ClusterState.builder(currentState);
        if (metadata != currentState.metadata()) {
            builder.metadata(metadata);
        }
        return builder.putCustom(RestoreInProgress.TYPE, restoreInProgressBuilder.build()).build();
    }

    // run a cluster state update that removes all completed restores from the cluster state
    private void removeCompletedRestoresFromClusterState() {
        submitUnbatchedTask("clean up snapshot restore status", new ClusterStateUpdateTask(Priority.URGENT) {
            @Override
            public ClusterState execute(ClusterState currentState) {
                return executeRestoreCleanup(currentState);
            }

            @Override
            public void onFailure(final Exception e) {
                cleanupInProgress = false;
                logger.log(
                    MasterService.isPublishFailureException(e) ? Level.DEBUG : Level.WARN,
                    "failed to remove completed restores from cluster state",
                    e
                );
            }

            @Override
            public void clusterStateProcessed(ClusterState oldState, ClusterState newState) {
                cleanupInProgress = false;
                recordRemovedRestores(oldState, newState);
            }
        });
    }

    /**
     * Records each completed restore that the published cleanup removed from the cluster state. A restore whose completion the
     * {@link RestoreProjectCustomUpdater} failed to record is kept for the next cleanup, and only recorded once it is actually removed.
     * <p>
     * Recording only after publication means a restore is never counted twice, but it can be missed: if the master publishes the state
     * that removes the entry and then fails before this runs, no master records it, because the next master never sees the entry. The
     * completion counters can therefore undercount slightly across a change of master. Shard outcomes are also only counted here, when
     * the whole restore completes, so failures of a long-running restore are not visible in the counters until it finishes; the gauges
     * cover a restore while it runs.
     * <p>
     * Package-private for unit tests.
     */
    void recordRemovedRestores(ClusterState oldState, ClusterState newState) {
        final RestoreInProgress remaining = RestoreInProgress.get(newState);
        for (RestoreInProgress.Entry entry : RestoreInProgress.get(oldState)) {
            if (entry.state().completed() && remaining.get(entry.uuid()) == null) {
                restoreMetrics.restoreCompleted(entry);
            }
        }
    }

    @Override
    public void applyClusterState(ClusterChangedEvent event) {
        try {
            if (event.localNodeMaster() && cleanupInProgress == false) {
                for (RestoreInProgress.Entry entry : RestoreInProgress.get(event.state())) {
                    if (entry.state().completed()) {
                        assert completed(entry.shards()) : "state says completed but restore entries are not";
                        removeCompletedRestoresFromClusterState();
                        cleanupInProgress = true;
                        // the above method cleans up all completed restores, no need to keep looping
                        break;
                    }
                }
            }
        } catch (Exception t) {
            assert false : t;
            logger.warn("Failed to update restore state ", t);
        }
    }

    /**
     * Optionally updates index settings in indexMetadata by removing settings listed in ignoreSettings and
     * merging them with settings in changeSettings.
     */
    private static IndexMetadata updateIndexSettings(
        Snapshot snapshot,
        IndexMetadata indexMetadata,
        Settings changeSettings,
        String[] ignoreSettings
    ) {
        final Settings settings = indexMetadata.getSettings();
        Settings normalizedChangeSettings = Settings.builder()
            .put(changeSettings)
            .normalizePrefix(IndexMetadata.INDEX_SETTING_PREFIX)
            .build();
        if (IndexSettings.INDEX_SOFT_DELETES_SETTING.get(settings)
            && IndexSettings.INDEX_SOFT_DELETES_SETTING.exists(changeSettings)
            && IndexSettings.INDEX_SOFT_DELETES_SETTING.get(changeSettings) == false) {
            throw new SnapshotRestoreException(
                snapshot,
                "cannot disable setting [" + IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey() + "] on restore"
            );
        }
        if ("snapshot".equals(INDEX_STORE_TYPE_SETTING.get(settings))) {
            final Boolean changed = changeSettings.getAsBoolean(SEARCHABLE_SNAPSHOTS_DELETE_SNAPSHOT_ON_INDEX_DELETION, null);
            if (changed != null) {
                final Boolean previous = settings.getAsBoolean(SEARCHABLE_SNAPSHOTS_DELETE_SNAPSHOT_ON_INDEX_DELETION, null);
                if (Objects.equals(previous, changed) == false) {
                    throw new SnapshotRestoreException(
                        snapshot,
                        format(
                            "cannot change value of [%s] when restoring searchable snapshot [%s:%s] as index %s",
                            SEARCHABLE_SNAPSHOTS_DELETE_SNAPSHOT_ON_INDEX_DELETION,
                            projectRepoString(snapshot.getProjectId(), snapshot.getRepository()),
                            snapshot.getSnapshotId().getName(),
                            indexMetadata.getIndex()
                        )
                    );
                }
            }
        }
        IndexMetadata.Builder builder = IndexMetadata.builder(indexMetadata);
        Set<String> keyFilters = new HashSet<>();
        List<String> simpleMatchPatterns = new ArrayList<>();
        for (String ignoredSetting : ignoreSettings) {
            if (Regex.isSimpleMatchPattern(ignoredSetting) == false) {
                if (UNREMOVABLE_SETTINGS.contains(ignoredSetting)) {
                    throw new SnapshotRestoreException(snapshot, "cannot remove setting [" + ignoredSetting + "] on restore");
                } else {
                    keyFilters.add(ignoredSetting);
                }
            } else {
                simpleMatchPatterns.add(ignoredSetting);
            }
        }
        Settings.Builder settingsBuilder = Settings.builder().put(settings.filter(k -> {
            if (UNREMOVABLE_SETTINGS.contains(k) == false) {
                for (String filterKey : keyFilters) {
                    if (k.equals(filterKey)) {
                        return false;
                    }
                }
                for (String pattern : simpleMatchPatterns) {
                    if (Regex.simpleMatch(pattern, k)) {
                        return false;
                    }
                }
            }
            return true;
        })).put(normalizedChangeSettings.filter(k -> {
            if (UNMODIFIABLE_SETTINGS.contains(k)) {
                throw new SnapshotRestoreException(snapshot, "cannot modify setting [" + k + "] on restore");
            } else {
                return true;
            }
        }));
        if (indexMetadata.isSearchableSnapshot()) {
            // Preserve the backing snapshot identity, including missing UUIDs for old-format repositories.
            for (String key : List.of(
                SEARCHABLE_SNAPSHOTS_REPOSITORY_UUID_SETTING_KEY,
                SEARCHABLE_SNAPSHOTS_REPOSITORY_NAME_SETTING_KEY,
                SEARCHABLE_SNAPSHOTS_SNAPSHOT_UUID_SETTING_KEY,
                SEARCHABLE_SNAPSHOTS_SNAPSHOT_NAME_SETTING_KEY,
                SEARCHABLE_SNAPSHOT_INDEX_ID_SETTING_KEY,
                SEARCHABLE_SNAPSHOT_INDEX_NAME_SETTING_KEY
            )) {
                if (Objects.equals(settings.get(key), settingsBuilder.get(key)) == false) {
                    throw new SnapshotRestoreException(
                        snapshot,
                        format(
                            "cannot change or remove setting [%s] when restoring searchable snapshot index %s",
                            key,
                            indexMetadata.getIndex()
                        )
                    );
                }
            }
        }
        settingsBuilder.remove(MetadataIndexStateService.VERIFIED_BEFORE_CLOSE_SETTING.getKey());
        return builder.settings(settingsBuilder).build();
    }

    /**
     * Cluster state update task that is executed to start a restore operation.
     */
    private final class RestoreSnapshotStateTask extends ClusterStateUpdateTask {

        /**
         * UUID to use for this restore, as returned by {@link RestoreInProgress.Entry#uuid()}.
         */
        private final String restoreUUID;

        /**
         * Whether requests that hit a shard of this restore should fail with {@link ShardRestoringException} rather than the generic
         * shard-unavailable errors. Chosen by the caller that started the restore, defaulting to {@code false}, and recorded on the
         * {@link RestoreInProgress.Entry} this task creates (see {@link RestoreInProgress.Entry#reportShardRestoring()}).
         */
        private final boolean reportShardRestoring;

        /**
         * Whether the name that every data stream is restored to must have a matching index template with a data stream configuration.
         */
        private final boolean requireDataStreamTemplates;

        /**
         * The restore request that triggered this restore task.
         */
        private final RestoreSnapshotRequest request;

        /**
         * The {@link DataStreamRestoreTarget}s that the caller has explicitly authorized deleting and restoring over. Empty for an ordinary
         * restore, which only ever restores into a data stream that doesn't already exist.
         */
        private final Collection<DataStreamRestoreTarget> existingDataStreamTargets;

        /**
         * Renamed index name to the expected exact current {@link Index} identity (name and UUID) for indices that the caller has
         * explicitly authorized restoring over while still open. Empty unless the destination is allowed to be open, i.e. an ordinary
         * restore with {@link RestoreSnapshotRequest#restoreOverExisting()} set, resolved just before this task was submitted.
         */
        private final Map<String, Index> openIndexTargets;

        /**
         * Feature states to restore.
         */
        private final Set<String> featureStatesToRestore;

        /**
         * Map of index names to restore to the repository index id to restore them from.
         */
        private final Map<String, IndexId> indicesToRestore;

        private final Snapshot snapshot;

        /**
         * Snapshot info of the snapshot to restore
         */
        private final SnapshotInfo snapshotInfo;

        /**
         * Metadata loaded from the snapshot
         */
        private final Metadata metadata;

        private final Collection<DataStream> dataStreamsToRestore;

        private final BiConsumer<ClusterState, ProjectMetadata.Builder> updater;

        /**
         * Checks that {@link #metadata}, computed before this task was submitted, can still be applied to the current state.
         */
        private final Consumer<ClusterState> metadataValidator;

        private final AllocationActionListener<RestoreCompletionResponse> listener;
        private final Settings settings;

        @Nullable
        private RestoreInfo restoreInfo;

        RestoreSnapshotStateTask(
            ActionListener<RestoreCompletionResponse> listener,
            RestoreSnapshotRequest request,
            Snapshot snapshot,
            Set<String> featureStatesToRestore,
            Map<String, IndexId> indicesToRestore,
            SnapshotInfo snapshotInfo,
            Metadata metadata,
            Collection<DataStream> dataStreamsToRestore,
            BiConsumer<ClusterState, ProjectMetadata.Builder> updater,
            Settings settings,
            String restoreUUID,
            boolean reportShardRestoring,
            boolean requireDataStreamTemplates,
            Collection<DataStreamRestoreTarget> existingDataStreamTargets,
            Map<String, Index> openIndexTargets,
            Consumer<ClusterState> metadataValidator
        ) {
            super(request.masterNodeTimeout());
            this.metadataValidator = metadataValidator;
            this.request = request;
            this.snapshot = snapshot;
            this.featureStatesToRestore = featureStatesToRestore;
            this.indicesToRestore = indicesToRestore;
            this.snapshotInfo = snapshotInfo;
            this.metadata = metadata;
            this.dataStreamsToRestore = dataStreamsToRestore;
            this.updater = updater;
            this.settings = settings;
            this.listener = new AllocationActionListener<>(listener, threadPool.getThreadContext());
            this.restoreUUID = restoreUUID;
            this.reportShardRestoring = reportShardRestoring;
            this.requireDataStreamTemplates = requireDataStreamTemplates;
            this.existingDataStreamTargets = existingDataStreamTargets;
            this.openIndexTargets = openIndexTargets;
        }

        @Override
        public ClusterState execute(ClusterState currentState) {
            final ProjectId projectId = snapshot.getProjectId();

            if (currentState.metadata().hasProject(projectId) == false) {
                throw new SnapshotRestoreException(snapshot, "project [" + projectId + "] does not exist");
            }

            // A restore that supplies its own restore UUID (restoreOverExistingDataStreams) means an existing RestoreInProgress entry with
            // that UUID is a retry of an already-applied restore. We should treat it as a no-op rather than re-validating, re-deleting, or
            // re-mutating anything. An ordinary restore's restoreUUID is always freshly random, so this never matches for it.
            if (RestoreInProgress.get(currentState).get(restoreUUID) != null) {
                // execute() returns without ever calling allocationService.reroute(), so the reroute half of the
                // AllocationActionListener contract must be completed explicitly or the listener would never resolve.
                listener.reroute().onResponse(null);
                return currentState;
            }
            // A restore over an already-open index requires every node to support recreating the index service for the open-to-open
            // history-UUID transition; reject before publishing anything if any node does not.
            if (openIndexTargets.isEmpty() == false) {
                ensureClusterSupportsRestoreOverOpenIndex(featureService, currentState, snapshot);
            }

            // Check if the snapshot to restore is currently being deleted
            ensureSnapshotNotDeleted(currentState);

            metadataValidator.accept(currentState);

            // With the global state the templates of the snapshot replace the current state's,
            // and were checked before this task was submitted
            if (requireDataStreamTemplates && request.includeGlobalState() == false) {
                ensureDataStreamTemplatesExist(dataStreamsToRestore, request, currentState.metadata().getProject(projectId));
            }

            // Deleting a data stream removes it from its aliases, so the aliases that the data streams that are restored over are in have
            // to be taken from the project as it is before they are deleted.
            final ProjectMetadata projectBeforeDeletingDataStreams = currentState.metadata().getProject(projectId);
            if (existingDataStreamTargets.isEmpty() == false) {
                // Validate and delete the destination data streams and their backing/failure-store indices, in the same cluster-state
                // update, before the ordinary per-index restore loop below runs. Once deleted, the restored backing/failure indices no
                // longer exist from that loop's perspective, so they naturally take its "index doesn't exist yet" path and are created
                // fresh with new index UUIDs, exactly like an ordinary restore into a brand-new index.
                currentState = validateAndDeleteExistingDataStreams(currentState, projectId, existingDataStreamTargets);
            }

            // Clear out all existing indices which fall within a system index pattern being restored
            currentState = MetadataDeleteIndexService.deleteIndices(
                currentState.projectState(projectId),
                resolveSystemIndicesToDelete(currentState.metadata().getProject(projectId), featureStatesToRestore),
                settings
            );

            // Clear out all existing system data streams
            currentState = MetadataDataStreamsService.deleteDataStreams(
                currentState.projectState(projectId),
                resolveSystemDataStreamsToDelete(currentState.metadata().getProject(projectId), featureStatesToRestore),
                settings
            );

            // List of searchable snapshots indices to restore
            final Set<Index> searchableSnapshotsIndices = new HashSet<>();

            // Updating cluster state
            final Metadata.Builder mdBuilder = Metadata.builder(currentState.metadata());
            final ClusterBlocks.Builder blocks = ClusterBlocks.builder().blocks(currentState.blocks());
            final RoutingTable.Builder rtBuilder = RoutingTable.builder(
                allocationService.getShardRoutingRoleStrategy(),
                currentState.routingTable(projectId)
            );

            final Map<ShardId, ShardRestoreStatus> shards = new HashMap<>();
            final List<IndexMetadata> restoredIndices = new ArrayList<>();

            final IndexVersion minIndexCompatibilityVersion = currentState.getNodes().getMinSupportedIndexVersion();
            final IndexVersion minReadOnlyIndexCompatibilityVersion = currentState.getNodes().getMinReadOnlySupportedIndexVersion();
            final String localNodeId = clusterService.state().nodes().getLocalNodeId();
            for (Map.Entry<String, IndexId> indexEntry : indicesToRestore.entrySet()) {
                final IndexId index = indexEntry.getValue();
                final IndexMetadata originalIndexMetadata = metadata.getProject(projectId).index(index.getName());
                repositoriesService.getPreRestoreVersionChecks()
                    .forEach(check -> check.accept(snapshot, originalIndexMetadata.getCreationVersion()));
                IndexMetadata snapshotIndexMetadata = updateIndexSettings(
                    snapshot,
                    originalIndexMetadata,
                    request.indexSettings(),
                    request.ignoreIndexSettings()
                );
                if (snapshotIndexMetadata.getCompatibilityVersion().isLegacyIndexVersion()) {
                    // adapt index metadata so that it can be understood by current version
                    snapshotIndexMetadata = convertLegacyIndex(snapshotIndexMetadata, currentState, indicesService);
                }
                try {
                    snapshotIndexMetadata = indexMetadataVerifier.verifyIndexMetadata(
                        snapshotIndexMetadata,
                        minIndexCompatibilityVersion,
                        minReadOnlyIndexCompatibilityVersion
                    );
                } catch (Exception ex) {
                    throw new SnapshotRestoreException(snapshot, "cannot restore index [" + index + "] because it cannot be upgraded", ex);
                }
                final String renamedIndexName = indexEntry.getKey();
                final IndexMetadata currentIndexMetadata = currentState.metadata().getProject(projectId).index(renamedIndexName);
                final SnapshotRecoverySource recoverySource = new SnapshotRecoverySource(
                    restoreUUID,
                    snapshot,
                    snapshotInfo.version(),
                    index
                );
                final boolean partial = checkPartial(index.getName());
                final Set<Integer> ignoreShards = new HashSet<>();
                final IndexMetadata updatedIndexMetadata;

                // different paths depending on whether we are restoring to create a new index or restoring over an existing closed index
                // that will be opened by the restore
                if (currentIndexMetadata == null) {
                    if (openIndexTargets.containsKey(renamedIndexName)) {
                        // The caller resolved this destination as an existing open index to restore over, but it has since been deleted.
                        // Reject rather than silently creating a new index, which would break the exact-identity contract (and the "same
                        // index UUID" invariant) that restoring over an open index relies on. This mirrors the rejection
                        // validateExistingOpenIndexForRestore applies when the index was instead deleted and recreated under the same name.
                        throw new SnapshotRestoreException(
                            snapshot,
                            "cannot restore over index [" + renamedIndexName + "] because it no longer exists in the cluster state"
                        );
                    }
                    // Index doesn't exist - create it and start recovery
                    // Make sure that the index we are about to create has a valid name
                    ensureValidIndexName(
                        currentState.metadata().getProject(projectId),
                        currentState.routingTable(projectId),
                        snapshotIndexMetadata,
                        renamedIndexName
                    );

                    final IndexMetadata.Builder indexMdBuilder = restoreToCreateNewIndex(snapshotIndexMetadata, renamedIndexName);
                    if (request.includeAliases() == false
                        && snapshotIndexMetadata.getAliases().isEmpty() == false
                        && isSystemIndex(snapshotIndexMetadata) == false) {
                        // Remove all aliases - they shouldn't be restored
                        indexMdBuilder.removeAllAliases();
                    } else {
                        ensureNoAliasNameConflicts(snapshotIndexMetadata);
                    }
                    updatedIndexMetadata = indexMdBuilder.build();
                    if (partial) {
                        populateIgnoredShards(index.getName(), ignoreShards);
                    }
                    rtBuilder.addAsNewRestore(updatedIndexMetadata, recoverySource, ignoreShards);
                    blocks.addBlocks(projectId, updatedIndexMetadata);
                } else {
                    if (currentIndexMetadata.getNumberOfShards() != snapshotIndexMetadata.getNumberOfShards()) {
                        ensureClusterSupportsRestoreWithDifferentShardCounts(featureService, currentState, snapshot);
                    }
                    final Index openIndexTarget = openIndexTargets.get(renamedIndexName);
                    final IndexMetadata.Builder indexMdBuilder;
                    if (openIndexTarget != null) {
                        // Restore over an already-open index: the caller has explicitly
                        // authorized restoring over this exact open index, so use the open-index validation instead of requiring CLOSE.
                        validateExistingOpenIndexForRestore(
                            snapshot,
                            currentState,
                            projectId,
                            currentIndexMetadata,
                            openIndexTarget,
                            partial
                        );
                        indexMdBuilder = restoreOverExistingIndex(snapshotIndexMetadata, currentIndexMetadata);
                    } else {
                        // Index exists and it's closed - open it in metadata and start recovery
                        validateExistingClosedIndex(currentIndexMetadata, renamedIndexName, partial);
                        indexMdBuilder = restoreOverExistingIndex(snapshotIndexMetadata, currentIndexMetadata);
                    }

                    if (request.includeAliases() == false && isSystemIndex(snapshotIndexMetadata) == false) {
                        // Remove all snapshot aliases
                        if (snapshotIndexMetadata.getAliases().isEmpty() == false) {
                            indexMdBuilder.removeAllAliases();
                        }
                        // Add existing aliases
                        for (AliasMetadata alias : currentIndexMetadata.getAliases().values()) {
                            indexMdBuilder.putAlias(alias);
                        }
                    } else {
                        ensureNoAliasNameConflicts(snapshotIndexMetadata);
                    }
                    updatedIndexMetadata = indexMdBuilder.build();
                    rtBuilder.addAsRestore(updatedIndexMetadata, recoverySource);
                    blocks.updateBlocks(projectId, updatedIndexMetadata);
                }

                restoredIndices.add(updatedIndexMetadata);
                mdBuilder.getProject(projectId).put(updatedIndexMetadata, true);
                final Index renamedIndex = updatedIndexMetadata.getIndex();
                for (int shard = 0; shard < snapshotIndexMetadata.getNumberOfShards(); shard++) {
                    shards.put(
                        new ShardId(renamedIndex, shard),
                        ignoreShards.contains(shard)
                            ? ShardRestoreStatus.failed(localNodeId, RestoreInProgress.ShardRestoreFailureReason.FAILED_IN_SNAPSHOT, null)
                            : new ShardRestoreStatus(localNodeId)
                    );
                }

                if ("snapshot".equals(INDEX_STORE_TYPE_SETTING.get(updatedIndexMetadata.getSettings()))) {
                    searchableSnapshotsIndices.add(updatedIndexMetadata.getIndex());
                }
            }

            shardLimitValidator.validateShardLimitOnRestore(currentState.nodes(), currentState.metadata(), projectId, restoredIndices);
            final ClusterState.Builder builder = ClusterState.builder(currentState);
            final RestoreInProgress.Entry restoreEntry;
            if (shards.isEmpty() == false) {
                restoreEntry = new RestoreInProgress.Entry(
                    restoreUUID,
                    snapshot,
                    overallState(RestoreInProgress.State.INIT, shards),
                    request.quiet(),
                    List.copyOf(indicesToRestore.keySet()),
                    Map.copyOf(shards),
                    reportShardRestoring
                );
                builder.putCustom(
                    RestoreInProgress.TYPE,
                    new RestoreInProgress.Builder(RestoreInProgress.get(currentState)).add(restoreEntry).build()
                );
            } else {
                restoreEntry = null;
            }

            applyDataStreamRestores(currentState, mdBuilder, projectId);
            if (request.includeAliases() == false) {
                keepAliasesOfReplacedDataStreams(
                    projectBeforeDeletingDataStreams,
                    existingDataStreamTargets,
                    mdBuilder.getProject(projectId)
                );
            }

            // Restore global state if needed
            if (request.includeGlobalState()) {
                applyGlobalStateRestore(currentState, mdBuilder, projectId);
                fileSettingsService.handleSnapshotRestore(currentState, builder, mdBuilder, projectId);
            }

            if (completed(shards)) {
                // We don't have any indices to restore - we are done
                restoreInfo = new RestoreInfo(
                    snapshot.getSnapshotId().getName(),
                    List.copyOf(indicesToRestore.keySet()),
                    shards.size(),
                    shards.size() - failedShards(shards)
                );
            }

            updater.accept(currentState, mdBuilder.getProject(projectId));
            applyRestoreInitializedUpdater(restoreEntry, mdBuilder.getProject(projectId));
            ClusterState updatedClusterState = builder.metadata(mdBuilder)
                .blocks(blocks)
                .putRoutingTable(projectId, rtBuilder.build())
                .build();
            if (searchableSnapshotsIndices.isEmpty() == false) {
                ensureSearchableSnapshotsRestorable(updatedClusterState, snapshotInfo, searchableSnapshotsIndices);
            }

            return allocationService.reroute(updatedClusterState, "restored snapshot [" + snapshot + "]", listener.reroute());
        }

        private void applyDataStreamRestores(ClusterState currentState, Metadata.Builder mdBuilder, ProjectId projectId) {
            final Map<String, DataStream> updatedDataStreams = new HashMap<>(currentState.metadata().getProject(projectId).dataStreams());
            updatedDataStreams.putAll(
                dataStreamsToRestore.stream()
                    .map(ds -> updateDataStream(ds, mdBuilder.getProject(projectId), request))
                    .collect(Collectors.toMap(DataStream::getName, Function.identity()))
            );
            final Map<String, DataStreamAlias> updatedDataStreamAliases = new HashMap<>(
                currentState.metadata().getProject(projectId).dataStreamAliases()
            );
            for (DataStreamAlias alias : metadata.getProject(projectId).dataStreamAliases().values()) {
                // Merge data stream alias from snapshot with an existing data stream aliases in target cluster:
                updatedDataStreamAliases.compute(
                    alias.getName(),
                    (key, previous) -> alias.restore(previous, request.renamePattern(), request.renameReplacement())
                );
            }
            mdBuilder.getProject(projectId).dataStreams(updatedDataStreams, updatedDataStreamAliases);
        }

        private void ensureSnapshotNotDeleted(ClusterState currentState) {
            SnapshotDeletionsInProgress deletionsInProgress = SnapshotDeletionsInProgress.get(currentState);
            if (deletionsInProgress.getEntries()
                .stream()
                .anyMatch(
                    entry -> entry.projectId().equals(snapshot.getProjectId()) && entry.snapshots().contains(snapshot.getSnapshotId())
                )) {
                throw new ConcurrentSnapshotExecutionException(
                    snapshot,
                    "cannot restore a snapshot while a snapshot deletion is in-progress [" + deletionsInProgress.getEntries().get(0) + "]"
                );
            }
        }

        /**
         * Validates a restore over one or more existing data streams and, if every target passes, deletes them and their
         * backing/failure-store indices in the returned cluster state. The caller has explicitly
         * authorized deleting and restoring over each target, but this method still re-verifies the exact identity it resolved before
         * submitting hasn't changed, so a data stream deleted and recreated under the same name since then is never silently adopted.
         * <p>
         * Because every target is validated before any of them are deleted, a failure on any one target leaves every destination
         * unchanged: the thrown exception discards the whole (never-returned) {@link ClusterState}, matching the {@link
         * ClusterStateUpdateTask} contract that already gives the rest of this task's per-index loop its all-or-nothing guarantee.
         *
         * @param existingDataStreamTargets the targets the caller resolved for this restore
         */
        private ClusterState validateAndDeleteExistingDataStreams(
            ClusterState currentState,
            ProjectId projectId,
            Collection<DataStreamRestoreTarget> existingDataStreamTargets
        ) {
            final ProjectState projectState = currentState.projectState(projectId);
            final ProjectMetadata projectMetadata = projectState.metadata();
            for (DataStreamRestoreTarget target : existingDataStreamTargets) {
                final DataStream expected = target.destinationDataStream();
                final DataStream current = projectMetadata.dataStreams().get(expected.getName());
                if (current == null) {
                    throw new SnapshotRestoreException(
                        snapshot,
                        "cannot restore over data stream [" + expected.getName() + "] because it no longer exists in the cluster state"
                    );
                }
                if (sameBackingAndFailureIndices(current, expected) == false) {
                    throw new SnapshotRestoreException(
                        snapshot,
                        "cannot restore over data stream ["
                            + expected.getName()
                            + "] because its backing or failure-store indices have changed (for example by a rollover) since being"
                            + " resolved for this restore"
                    );
                }

                // fail if there's no winning template, or the winning template no longer defines a data stream
                MetadataCreateDataStreamService.lookupTemplateForDataStream(expected.getName(), projectMetadata);

                final Set<Index> backingAndFailureIndices = Sets.union(
                    Set.copyOf(expected.getIndices()),
                    Set.copyOf(expected.getFailureIndices())
                );
                // Preserve the existing close/delete safety rule: a data stream already being restored cannot be restored over again in
                // place either. This is the one conflict we have to reject explicitly, because of an asymmetry in the delete path called
                // below: MetadataDataStreamsService.deleteDataStreams rejects a destination that's being snapshotted, both by data-stream
                // name (snapshottingDataStreams) and, via its MetadataDeleteIndexService.deleteIndices call, by exact backing/failure index
                // (snapshottingIndicesBySnapshot). But deleteIndices does not reject an index that's being restored. It silently aborts
                // that in-flight restore instead (updateRestoreStateWithDeletedIndices). There is no data-stream-name equivalent to check
                // for restore, since RestoreInProgress is keyed by shard/index rather than by data-stream name, so this index-level check
                // is the complete one.
                if (restoringIndices(projectState, backingAndFailureIndices).isEmpty() == false) {
                    throw new SnapshotRestoreException(
                        snapshot,
                        "cannot restore data stream [" + expected.getName() + "] because it is already being restored"
                    );
                }
            }
            final Set<DataStream> destinationsToDelete = existingDataStreamTargets.stream()
                .map(DataStreamRestoreTarget::destinationDataStream)
                .collect(Collectors.toSet());
            return MetadataDataStreamsService.deleteDataStreams(projectState, destinationsToDelete, settings);
        }

        private static boolean sameBackingAndFailureIndices(DataStream a, DataStream b) {
            return a.getIndices().equals(b.getIndices()) && a.getFailureIndices().equals(b.getFailureIndices());
        }

        private void applyGlobalStateRestore(ClusterState currentState, Metadata.Builder mdBuilder, ProjectId projectId) {
            final var projectBuilder = mdBuilder.getProject(projectId);
            if (metadata.persistentSettings() != null) {
                assert (deserializeProjectMetadata == false && ProjectId.DEFAULT.equals(projectId))
                    || metadata.persistentSettings().isEmpty()
                    : "Inconsistent deserializeProjectMetadata ["
                        + deserializeProjectMetadata
                        + "], project ["
                        + projectId
                        + "], and cluster level persistent settings "
                        + metadata.persistentSettings();
                Settings settings = metadata.persistentSettings();
                if (request.skipOperatorOnlyState()) {
                    // Skip any operator-only settings from the snapshot. This happens when operator privileges are enabled
                    final Set<String> operatorSettingKeys = Stream.concat(
                        settings.keySet().stream(),
                        currentState.metadata().persistentSettings().keySet().stream()
                    ).filter(k -> {
                        final Setting<?> setting = clusterSettings.get(k);
                        return setting != null && setting.isOperatorOnly();
                    }).collect(Collectors.toSet());
                    if (false == operatorSettingKeys.isEmpty()) {
                        settings = Settings.builder()
                            .put(settings.filter(k -> false == operatorSettingKeys.contains(k)))
                            .put(currentState.metadata().persistentSettings().filter(operatorSettingKeys::contains))
                            .build();
                    }
                }
                clusterSettings.validateUpdate(settings);
                mdBuilder.persistentSettings(settings);
            }
            if (metadata.getProject(projectId).templates() != null) {
                // TODO: Should all existing templates be deleted first?
                for (IndexTemplateMetadata cursor : metadata.getProject(projectId).templates().values()) {
                    projectBuilder.put(cursor);
                }
            }

            // override existing restorable customs (as there might be nothing in snapshot to override them)
            mdBuilder.removeCustomIf((key, value) -> value.isRestorable());
            projectBuilder.removeCustomIf((key, value) -> value.isRestorable());

            // restore customs from the snapshot
            if (metadata.customs() != null) {
                assert deserializeProjectMetadata == false || metadata.persistentSettings().isEmpty()
                    : "Inconsistent deserializeProjectMetadata ["
                        + deserializeProjectMetadata
                        + "] and cluster level customs "
                        + metadata.customs();
                for (var entry : metadata.customs().entrySet()) {
                    if (entry.getValue().isRestorable()) {
                        // TODO: Check request.skipOperatorOnly for Autoscaling policies (NonRestorableCustom)
                        // Don't restore repositories while we are working with them
                        // TODO: Should we restore them at the end?
                        mdBuilder.putCustom(entry.getKey(), entry.getValue());
                    }
                }
            }
            if (metadata.getProject(projectId).customs() != null) {
                for (var entry : metadata.getProject(projectId).customs().entrySet()) {
                    if (entry.getValue().isRestorable()) {
                        // Also, don't restore data streams here, we already added them to the metadata builder above
                        projectBuilder.putCustom(entry.getKey(), entry.getValue());
                    }
                }
            }
        }

        private void ensureNoAliasNameConflicts(IndexMetadata snapshotIndexMetadata) {
            for (String aliasName : snapshotIndexMetadata.getAliases().keySet()) {
                final IndexId indexId = indicesToRestore.get(aliasName);
                if (indexId != null) {
                    throw new SnapshotRestoreException(
                        snapshot,
                        "cannot rename index ["
                            + indexId
                            + "] into ["
                            + aliasName
                            + "] because of conflict with an alias with the same name"
                    );
                }
            }
        }

        private void populateIgnoredShards(String index, Set<Integer> ignoreShards) {
            for (SnapshotShardFailure failure : snapshotInfo.shardFailures()) {
                if (index.equals(failure.index())) {
                    ignoreShards.add(failure.shardId());
                }
            }
        }

        private boolean checkPartial(String index) {
            // Make sure that index was fully snapshotted
            if (failed(snapshotInfo, index)) {
                if (request.partial()) {
                    return true;
                } else {
                    throw new SnapshotRestoreException(snapshot, "index [" + index + "] wasn't fully snapshotted - cannot restore");
                }
            } else {
                return false;
            }
        }

        private void validateExistingClosedIndex(IndexMetadata currentIndexMetadata, String renamedIndex, boolean partial) {
            // Index exist - checking that it's closed. An open destination is only reached when the caller opted into restoring over it
            // (validateExistingOpenIndexForRestore handles that case), so it never reaches this method.
            if (currentIndexMetadata.getState() != IndexMetadata.State.CLOSE) {
                throw new SnapshotRestoreException(
                    snapshot,
                    "cannot restore index ["
                        + renamedIndex
                        + "] because an open index "
                        + "with same name already exists in the cluster. Either close or delete the existing index or restore the "
                        + "index under a different name by providing a rename pattern and replacement name"
                );
            }
            // Index exist - checking if it's partial restore
            if (partial) {
                throw new SnapshotRestoreException(
                    snapshot,
                    "cannot restore partial index [" + renamedIndex + "] because such index already exists"
                );
            }
        }

        @Override
        public void onFailure(Exception e) {
            logger.warn(() -> "[" + snapshot + "] failed to restore snapshot", e);
            listener.clusterStateUpdate().onFailure(e);
        }

        @Override
        public void clusterStateProcessed(ClusterState oldState, ClusterState newState) {
            logger.log(
                request.quiet() ? Level.DEBUG : Level.INFO,
                "started restore of snapshot [{}] for indices {}",
                snapshot,
                snapshotInfo.indices()
            );
            // a restore with no shards to restore, such as one of only the global state, has no entry and is not counted
            final RestoreInProgress.Entry entry = RestoreInProgress.get(newState).get(restoreUUID);
            if (entry != null && RestoreInProgress.get(oldState).get(restoreUUID) == null) {
                restoreMetrics.restoreStarted(entry);
            }
            listener.clusterStateUpdate().onResponse(new RestoreCompletionResponse(restoreUUID, snapshot, restoreInfo));
        }
    }

    /// Converts a legacy index (created before [org.elasticsearch.index.IndexVersions#MINIMUM_READONLY_COMPATIBLE])
    /// into a degraded read-only archive so it can be opened on the current version.
    ///
    /// The conversion sets `index.version.compatibility` to the minimum index version supported by the cluster's
    /// nodes, adds a write block, and rewrites the index mappings with a best-effort approach.
    /// The original field mappings are stored under `_meta/legacy_mappings` and replaced with a minimal schema
    /// that the current version can parse.
    private static IndexMetadata convertLegacyIndex(
        IndexMetadata snapshotIndexMetadata,
        ClusterState clusterState,
        IndicesService indicesService
    ) {
        if (snapshotIndexMetadata.getCreationVersion().before(IndexVersion.fromId(5000099))) {
            throw new IllegalArgumentException("can't restore an index created before version 5.0.0");
        }
        IndexMetadata.Builder convertedIndexMetadataBuilder = IndexMetadata.builder(snapshotIndexMetadata);
        convertedIndexMetadataBuilder.settings(
            Settings.builder()
                .put(snapshotIndexMetadata.getSettings())
                .put(IndexMetadata.SETTING_INDEX_VERSION_COMPATIBILITY.getKey(), clusterState.getNodes().getMinSupportedIndexVersion())
                .put(IndexMetadata.SETTING_BLOCKS_WRITE, true)
        );
        snapshotIndexMetadata = convertedIndexMetadataBuilder.build();

        convertedIndexMetadataBuilder = IndexMetadata.builder(snapshotIndexMetadata);

        MappingMetadata mappingMetadata = snapshotIndexMetadata.mapping();
        if (mappingMetadata != null) {
            Map<String, Object> loadedMappingSource = mappingMetadata.rawSourceAsMap();

            // store old mapping under _meta/legacy_mappings
            Map<String, Object> legacyMapping = new LinkedHashMap<>();
            boolean sourceOnlySnapshot = snapshotIndexMetadata.getSettings().getAsBoolean("index.source_only", false);
            if (sourceOnlySnapshot) {
                // actual mapping is under "_meta" (but strip type first)
                Object sourceOnlyMeta = mappingMetadata.sourceAsMap().get("_meta");
                if (sourceOnlyMeta instanceof Map<?, ?> sourceOnlyMetaMap) {
                    legacyMapping.put("legacy_mappings", sourceOnlyMetaMap);
                }
            } else {
                legacyMapping.put("legacy_mappings", loadedMappingSource);
            }

            Map<String, Object> newMappingSource = new LinkedHashMap<>();

            // mappings keyed by type
            Map<String, Object> mergedMapping = new LinkedHashMap<>();
            // bring to single type by merging maps
            for (Map.Entry<String, Object> typeMapping : loadedMappingSource.entrySet()) {
                if (typeMapping.getValue() instanceof Map<?, ?>) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> mapping = ((Map<String, Object>) typeMapping.getValue());
                    if (mergedMapping.isEmpty()) {
                        mergedMapping.putAll(mapping);
                    } else {
                        XContentHelper.mergeDefaults(mergedMapping, mapping);
                    }
                }
            }

            // reorder top-level map so that _meta appears in right place
            // the order is type, dynamic, enabled, _meta, and then the rest
            if (mergedMapping.containsKey("type")) {
                newMappingSource.put("type", mergedMapping.remove("type"));
            }
            if (mergedMapping.containsKey("dynamic")) {
                newMappingSource.put("dynamic", mergedMapping.remove("dynamic"));
            }
            if (mergedMapping.containsKey("enabled")) {
                newMappingSource.put("enabled", mergedMapping.remove("enabled"));
            }

            // if existing mapping already has a _meta section, merge it with new _meta/legacy_mappings
            if (sourceOnlySnapshot == false && mergedMapping.containsKey("_meta") && mergedMapping.get("_meta") instanceof Map<?, ?>) {
                @SuppressWarnings("unchecked")
                Map<String, Object> oldMeta = (Map<String, Object>) mergedMapping.remove("_meta");
                Map<String, Object> newMeta = new LinkedHashMap<>();
                newMeta.putAll(oldMeta);
                newMeta.putAll(legacyMapping);
                newMappingSource.put("_meta", newMeta);
            } else {
                newMappingSource.put("_meta", legacyMapping);
            }

            // now add the actual mapping
            if (sourceOnlySnapshot == false) {
                newMappingSource.putAll(mergedMapping);
            } else {
                // TODO: automatically add runtime field definitions for source-only snapshots
            }

            Map<String, Object> newMapping = new LinkedHashMap<>();
            newMapping.put(mappingMetadata.type(), newMappingSource);

            MappingMetadata updatedMappingMetadata = new MappingMetadata(mappingMetadata.type(), newMapping);
            convertedIndexMetadataBuilder.putMapping(updatedMappingMetadata);
            IndexMetadata convertedIndexMetadata = convertedIndexMetadataBuilder.build();

            try {
                CompressedXContent mappingSource;
                try (MapperService mapperService = indicesService.createIndexMapperServiceForValidation(convertedIndexMetadata)) {
                    // create and validate in-memory mapping
                    mapperService.merge(convertedIndexMetadata, MapperService.MergeReason.MAPPING_RECOVERY);
                    mappingSource = mapperService.documentMapper().mappingSource();
                }
                if (mappingSource != null) {
                    convertedIndexMetadataBuilder = IndexMetadata.builder(convertedIndexMetadata);
                    // using the recomputed mapping allows stripping some fields that we no longer support (e.g. include_in_all)
                    convertedIndexMetadataBuilder.putMapping(new MappingMetadata(mappingSource));
                    return convertedIndexMetadataBuilder.build();
                }
            } catch (Exception e) {
                final var metadata = snapshotIndexMetadata;
                logger.warn(() -> "could not import mappings for legacy index " + metadata.getIndex().getName(), e);
                // put mapping into _meta/legacy_mappings instead without adding anything else
                convertedIndexMetadataBuilder = IndexMetadata.builder(snapshotIndexMetadata);

                newMappingSource.clear();
                newMappingSource.put("_meta", legacyMapping);

                newMapping = new LinkedHashMap<>();
                newMapping.put(mappingMetadata.type(), newMappingSource);

                updatedMappingMetadata = new MappingMetadata(mappingMetadata.type(), newMapping);
                convertedIndexMetadataBuilder.putMapping(updatedMappingMetadata);
                throw new IllegalArgumentException(e);
            }
        }

        // TODO: _routing? Perhaps we don't need to obey any routing here as stuff is read-only anyway and get API will be disabled
        return convertedIndexMetadataBuilder.build();
    }

    private static IndexMetadata.Builder restoreToCreateNewIndex(IndexMetadata snapshotIndexMetadata, String renamedIndexName) {
        return IndexMetadata.builder(snapshotIndexMetadata)
            .state(IndexMetadata.State.OPEN)
            .index(renamedIndexName)
            .settings(
                Settings.builder().put(snapshotIndexMetadata.getSettings()).put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            )
            .timestampRange(IndexLongFieldRange.NO_SHARDS)
            .eventIngestedRange(IndexLongFieldRange.NO_SHARDS);
    }

    // Package-private for testing the primary-term floor across successive restores.
    static IndexMetadata.Builder restoreOverExistingIndex(IndexMetadata snapshotIndexMetadata, IndexMetadata currentIndexMetadata) {
        final IndexMetadata.Builder indexMdBuilder = IndexMetadata.builder(snapshotIndexMetadata)
            .state(IndexMetadata.State.OPEN)
            .version(Math.max(snapshotIndexMetadata.getVersion(), 1 + currentIndexMetadata.getVersion()))
            .mappingVersion(Math.max(snapshotIndexMetadata.getMappingVersion(), 1 + currentIndexMetadata.getMappingVersion()))
            .mappingsUpdatedVersion(snapshotIndexMetadata.getMappingsUpdatedVersion())
            .settingsVersion(Math.max(snapshotIndexMetadata.getSettingsVersion(), 1 + currentIndexMetadata.getSettingsVersion()))
            .aliasesVersion(Math.max(snapshotIndexMetadata.getAliasesVersion(), 1 + currentIndexMetadata.getAliasesVersion()))
            .timestampRange(IndexLongFieldRange.NO_SHARDS)
            .eventIngestedRange(IndexLongFieldRange.NO_SHARDS)
            .index(currentIndexMetadata.getIndex().getName())
            .settings(
                Settings.builder()
                    .put(snapshotIndexMetadata.getSettings())
                    .put(IndexMetadata.SETTING_INDEX_UUID, currentIndexMetadata.getIndexUUID())
                    .put(IndexMetadata.SETTING_HISTORY_UUID, UUIDs.randomBase64UUID())
            );
        // Carry the terms of removed shards forward too. A later restore or reshard can reuse their IDs under the same index UUID,
        // and must not reuse a primary term (and therefore an object-store namespace) from before this restore.
        long maxCurrentPrimaryTerm = 0;
        for (int shard = 0; shard < currentIndexMetadata.getNumberOfShards(); shard++) {
            maxCurrentPrimaryTerm = Math.max(maxCurrentPrimaryTerm, currentIndexMetadata.primaryTerm(shard));
        }
        for (int shard = 0; shard < snapshotIndexMetadata.getNumberOfShards(); shard++) {
            indexMdBuilder.primaryTerm(shard, Math.max(snapshotIndexMetadata.primaryTerm(shard), maxCurrentPrimaryTerm));
        }
        return indexMdBuilder;
    }

    private void ensureValidIndexName(
        ProjectMetadata projectMetadata,
        RoutingTable routingTable,
        IndexMetadata snapshotIndexMetadata,
        String renamedIndexName
    ) {
        final boolean isHidden = snapshotIndexMetadata.isHidden();
        MetadataCreateIndexService.validateIndexName(renamedIndexName, projectMetadata, routingTable);
        createIndexService.validateDotIndex(renamedIndexName, isHidden);
        createIndexService.validateIndexSettings(renamedIndexName, snapshotIndexMetadata.getSettings(), false);
    }

    // package-private for unit testing
    static String safeRenameIndex(String index, String renamePattern, String renameReplacement) {
        final var matcher = Pattern.compile(renamePattern).matcher(index);
        var found = matcher.find();
        if (found) {
            final var sb = new StringBuilder();
            do {
                matcher.appendReplacement(sb, renameReplacement);
                found = matcher.find();
            } while (found && sb.length() <= MAX_INDEX_NAME_BYTES);

            if (sb.length() > MAX_INDEX_NAME_BYTES) {
                throw new IllegalArgumentException("index name would exceed " + MAX_INDEX_NAME_BYTES + " bytes after rename");
            }
            matcher.appendTail(sb);
            return sb.toString();
        } else {
            return index;
        }
    }

    private static void ensureSearchableSnapshotsRestorable(
        final ClusterState currentState,
        final SnapshotInfo snapshotInfo,
        final Set<Index> indices
    ) {
        final ProjectMetadata projectMetadata = currentState.metadata().getProject(snapshotInfo.projectId());
        for (Index index : indices) {
            final Settings indexSettings = projectMetadata.getIndexSafe(index).getSettings();
            assert "snapshot".equals(INDEX_STORE_TYPE_SETTING.get(indexSettings)) : "not a snapshot backed index: " + index;

            final String repositoryUuid = indexSettings.get(SEARCHABLE_SNAPSHOTS_REPOSITORY_UUID_SETTING_KEY);
            final String repositoryName = indexSettings.get(SEARCHABLE_SNAPSHOTS_REPOSITORY_NAME_SETTING_KEY);
            final String snapshotUuid = indexSettings.get(SEARCHABLE_SNAPSHOTS_SNAPSHOT_UUID_SETTING_KEY);

            final boolean deleteSnapshot = indexSettings.getAsBoolean(SEARCHABLE_SNAPSHOTS_DELETE_SNAPSHOT_ON_INDEX_DELETION, false);
            if (deleteSnapshot && snapshotInfo.indices().size() != 1 && Objects.equals(snapshotUuid, snapshotInfo.snapshotId().getUUID())) {
                throw new SnapshotRestoreException(
                    snapshotInfo.snapshot(),
                    format(
                        "cannot mount snapshot [%s/%s:%s] as index [%s] with the deletion of snapshot on index removal enabled "
                            + "[index.store.snapshot.delete_searchable_snapshot: true]; snapshot contains [%d] indices instead of 1.",
                        repositoryName,
                        repositoryUuid,
                        snapshotInfo.snapshotId().getName(),
                        index.getName(),
                        snapshotInfo.indices().size()
                    )
                );
            }

            for (IndexMetadata other : projectMetadata) {
                if (other.getIndex().equals(index)) {
                    continue; // do not check the searchable snapshot index against itself
                }
                final Settings otherSettings = other.getSettings();
                if ("snapshot".equals(INDEX_STORE_TYPE_SETTING.get(otherSettings)) == false) {
                    continue; // other index is not a searchable snapshot index, skip
                }
                final String otherSnapshotUuid = otherSettings.get(SEARCHABLE_SNAPSHOTS_SNAPSHOT_UUID_SETTING_KEY);
                if (Objects.equals(snapshotUuid, otherSnapshotUuid) == false) {
                    continue; // other index is backed by a different snapshot, skip
                }
                final String otherRepositoryUuid = otherSettings.get(SEARCHABLE_SNAPSHOTS_REPOSITORY_UUID_SETTING_KEY);
                final String otherRepositoryName = otherSettings.get(SEARCHABLE_SNAPSHOTS_REPOSITORY_NAME_SETTING_KEY);
                if (matchRepository(repositoryUuid, repositoryName, otherRepositoryUuid, otherRepositoryName) == false) {
                    continue; // other index is backed by a snapshot from a different repository, skip
                }
                final boolean otherDeleteSnap = otherSettings.getAsBoolean(SEARCHABLE_SNAPSHOTS_DELETE_SNAPSHOT_ON_INDEX_DELETION, false);
                if (deleteSnapshot != otherDeleteSnap) {
                    throw new SnapshotRestoreException(
                        repositoryName,
                        snapshotInfo.snapshotId().getName(),
                        format(
                            "cannot mount snapshot [%s/%s:%s] as index [%s] with [index.store.snapshot.delete_searchable_snapshot: %b]; "
                                + "another index %s is mounted with [index.store.snapshot.delete_searchable_snapshot: %b].",
                            repositoryName,
                            repositoryUuid,
                            snapshotInfo.snapshotId().getName(),
                            index.getName(),
                            deleteSnapshot,
                            other.getIndex(),
                            otherDeleteSnap
                        )
                    );
                }
            }
        }
    }

    private static boolean matchRepository(
        String repositoryUuid,
        String repositoryName,
        String otherRepositoryUuid,
        String otherRepositoryName
    ) {
        if (Strings.hasLength(repositoryUuid) && Strings.hasLength(otherRepositoryUuid)) {
            return Objects.equals(repositoryUuid, otherRepositoryUuid);
        } else {
            return Objects.equals(repositoryName, otherRepositoryName);
        }
    }
}
