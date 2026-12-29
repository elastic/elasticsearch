/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.metadata;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.admin.indices.create.CreateIndexClusterStateUpdateRequest;
import org.elasticsearch.action.admin.indices.shrink.ResizeType;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.ActiveShardsObserver;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.ShardsAcknowledgedResponse;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateAckListener;
import org.elasticsearch.cluster.ClusterStateTaskExecutor;
import org.elasticsearch.cluster.ClusterStateTaskListener;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingRoleStrategy;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.cluster.routing.allocation.allocator.AllocationActionMultiListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.cluster.service.MasterServiceTaskQueue;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.FixForMultiProject;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettingProvider;
import org.elasticsearch.index.IndexSettingProviders;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperService.MergeReason;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.IndexCreationException;
import org.elasticsearch.indices.IndexLimitExceededException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.InvalidIndexNameException;
import org.elasticsearch.indices.ShardLimitValidator;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.Collections.emptyMap;
import static java.util.stream.Collectors.toList;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_SHRINK_INITIAL_RECOVERY_KEY;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_CREATION_DATE;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_INDEX_UUID;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_REPLICAS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.elasticsearch.cluster.metadata.MetadataIndexTemplateService.resolveSettings;
import static org.elasticsearch.cluster.routing.allocation.allocator.AllocationActionListener.rerouteCompletionIsNotRequired;
import static org.elasticsearch.index.IndexModule.INDEX_RECOVERY_TYPE_SETTING;
import static org.elasticsearch.index.IndexModule.INDEX_STORE_TYPE_SETTING;

/**
 * Service responsible for submitting create index requests
 */
public class MetadataCreateIndexService {

    public static TransportVersion INDEX_LIMIT_EXCEEDED_EXCEPTION_VERSION = TransportVersion.fromName("index_limit_exceeded_exception");

    // Deliberately not registered so it can only be set in tests/plugins.
    public static final Setting<Priority> CREATE_INDEX_PRIORITY_SETTING = Setting.enumSetting(
        Priority.class,
        "cluster.service.create_index.priority",
        Priority.URGENT,
        Setting.Property.NodeScope
    );

    // Deliberately not registered so it can only be set in tests/plugins.
    public static final Setting<TimeValue> CREATE_INDEX_MAX_TIMEOUT_SETTING = Setting.timeSetting(
        "cluster.service.create_index.max_timeout",
        TimeValue.MINUS_ONE,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Boolean> CLUSTER_MAX_INDICES_PER_PROJECT_ENABLED_SETTING = Setting.boolSetting(
        "cluster.max_indices_per_project.enabled",
        false,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    // High default value so that is disabled by default.
    public static final Setting<Integer> CLUSTER_MAX_INDICES_PER_PROJECT_SETTING = Setting.intSetting(
        "cluster.max_indices_per_project",
        Integer.MAX_VALUE,
        0,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private static final Logger logger = LogManager.getLogger(MetadataCreateIndexService.class);
    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(MetadataCreateIndexService.class);

    public static final int MAX_INDEX_NAME_BYTES = 255;

    @FunctionalInterface
    interface ClusterBlocksTransformer {
        void apply(ClusterBlocks.Builder clusterBlocks, ProjectId projectId, IndexMetadata indexMetadata);
    }

    private final Settings settings;
    private final ClusterService clusterService;
    private final IndicesService indicesService;
    private final AllocationService allocationService;
    private final Environment env;
    private final IndexScopedSettings indexScopedSettings;
    private final NamedXContentRegistry xContentRegistry;
    private final SystemIndices systemIndices;
    private final ShardLimitValidator shardLimitValidator;
    private final boolean forbidPrivateIndexSettings;
    private final Set<IndexSettingProvider> indexSettingProviders;
    private final ThreadPool threadPool;
    private final ClusterBlocksTransformer blocksTransformerUponIndexCreation;

    // package private for tests
    final CreateIndexClusterStateUpdateTaskExecutor createIndexTaskExecutor;
    private final MasterServiceTaskQueue<CreateIndexClusterStateUpdateTask> createIndexTaskQueue;

    private volatile TimeValue maxMasterNodeTimeout;
    private volatile int maxIndicesPerProject;
    private volatile boolean maxIndicesPerProjectEnabled;

    public MetadataCreateIndexService(
        final Settings settings,
        final ClusterService clusterService,
        final IndicesService indicesService,
        final AllocationService allocationService,
        final ShardLimitValidator shardLimitValidator,
        final Environment env,
        final IndexScopedSettings indexScopedSettings,
        final ThreadPool threadPool,
        final NamedXContentRegistry xContentRegistry,
        final SystemIndices systemIndices,
        final boolean forbidPrivateIndexSettings,
        final IndexSettingProviders indexSettingProviders
    ) {
        this.settings = settings;
        this.clusterService = clusterService;
        this.indicesService = indicesService;
        this.allocationService = allocationService;
        this.env = env;
        this.indexScopedSettings = indexScopedSettings;
        this.xContentRegistry = xContentRegistry;
        this.systemIndices = systemIndices;
        this.forbidPrivateIndexSettings = forbidPrivateIndexSettings;
        this.shardLimitValidator = shardLimitValidator;
        this.indexSettingProviders = indexSettingProviders.getIndexSettingProviders();
        this.threadPool = threadPool;
        this.blocksTransformerUponIndexCreation = createClusterBlocksTransformerForIndexCreation(settings);
        this.createIndexTaskExecutor = new CreateIndexClusterStateUpdateTaskExecutor();
        this.createIndexTaskQueue = clusterService.createTaskQueue(
            "create-index",
            CREATE_INDEX_PRIORITY_SETTING.get(settings),
            createIndexTaskExecutor
        );

        // setting only registered in some tests today
        clusterService.getClusterSettings().initializeAndWatchIfRegistered(CREATE_INDEX_MAX_TIMEOUT_SETTING, v -> maxMasterNodeTimeout = v);

        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(CLUSTER_MAX_INDICES_PER_PROJECT_ENABLED_SETTING, v -> maxIndicesPerProjectEnabled = v);

        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(CLUSTER_MAX_INDICES_PER_PROJECT_SETTING, v -> maxIndicesPerProject = v);
    }

    public static long getTotalUserIndices(SystemIndices systemIndices, ProjectMetadata projectMetadata) {
        return projectMetadata.stream()
            .filter(
                indexMetadata -> indexMetadata.isSystem() == false
                    && systemIndices.isFeatureAssociatedIndex(indexMetadata.getIndex().getName()) == false
            )
            .count();
    }

    public void validateIndexLimit(ProjectMetadata projectMetadata, CreateIndexClusterStateUpdateRequest request) {
        if (maxIndicesPerProjectEnabled == false) {
            return;
        }
        if (request.isSystem()) {
            return;
        }
        if (systemIndices.isFeatureAssociatedIndex(request.index())) {
            return;
        }

        var totalUserIndices = getTotalUserIndices(systemIndices, projectMetadata);
        if (totalUserIndices >= maxIndicesPerProject) {
            throw new IndexLimitExceededException(
                "This action would add an index, but this project currently has ["
                    + totalUserIndices
                    + "]/["
                    + maxIndicesPerProject
                    + "] maximum indices; for more information, see "
                    + ReferenceDocs.MAX_INDICES_PER_PROJECT
            );
        }
    }

    /**
     * Validate the name for an index against some static rules and a cluster state.
     */
    public static void validateIndexName(String index, ProjectMetadata projectMetadata, RoutingTable routingTable) {
        validateIndexOrAliasName(index, InvalidIndexNameException::new);
        if (index.toLowerCase(Locale.ROOT).equals(index) == false) {
            throw new InvalidIndexNameException(index, "must be lowercase");
        }

        // NOTE: dot-prefixed index names are validated after template application, not here

        if (routingTable.hasIndex(index)) {
            throw new ResourceAlreadyExistsException(routingTable.index(index).getIndex());
        }
        if (projectMetadata.hasIndex(index)) {
            throw new ResourceAlreadyExistsException(projectMetadata.index(index).getIndex());
        }
        if (projectMetadata.hasAlias(index)) {
            throw new InvalidIndexNameException(index, "already exists as alias");
        }
        if (projectMetadata.hasView(index)) {
            throw new InvalidIndexNameException(index, "already exists as an ESQL view");
        }
        if (projectMetadata.hasDataset(index)) {
            throw new InvalidIndexNameException(index, "already exists as an ESQL dataset");
        }
    }

    /**
     * Validates (if this index has a dot-prefixed name) whether it follows the rules for dot-prefixed indices.
     * @param index The name of the index in question
     * @param isHidden Whether or not this is a hidden index
     */
    public boolean validateDotIndex(String index, @Nullable Boolean isHidden) {
        boolean isSystem = false;
        if (index.charAt(0) == '.') {
            isSystem = systemIndices.isSystemName(index);
            if (isSystem) {
                logger.trace("index [{}] is a system index", index);
            } else if (isHidden) {
                logger.trace("index [{}] is a hidden index", index);
            } else {
                deprecationLogger.warn(
                    DeprecationCategory.INDICES,
                    "index_name_starts_with_dot",
                    "index name [{}] starts with a dot '.', in the next major version, index names "
                        + "starting with a dot are reserved for hidden indices and system indices",
                    index
                );
            }
        }

        return isSystem;
    }

    public SystemIndices getSystemIndices() {
        return systemIndices;
    }

    /**
     * Validate the name for an index or alias against some static rules.
     */
    public static void validateIndexOrAliasName(String index, BiFunction<String, String, ? extends RuntimeException> exceptionCtor) {
        if (index == null || index.isEmpty()) {
            throw exceptionCtor.apply(index, "must not be empty");
        }
        if (Strings.validFileName(index) == false) {
            throw exceptionCtor.apply(index, "must not contain the following characters " + Strings.INVALID_FILENAME_CHARS);
        }
        if (index.contains("#")) {
            throw exceptionCtor.apply(index, "must not contain '#'");
        }
        if (index.contains(":")) {
            throw exceptionCtor.apply(index, "must not contain ':'");
        }
        if (index.charAt(0) == '_' || index.charAt(0) == '-' || index.charAt(0) == '+') {
            throw exceptionCtor.apply(index, "must not start with '_', '-', or '+'");
        }
        int byteCount = index.getBytes(StandardCharsets.UTF_8).length;
        if (byteCount > MAX_INDEX_NAME_BYTES) {
            throw exceptionCtor.apply(index, "index name is too long, (" + byteCount + " > " + MAX_INDEX_NAME_BYTES + ")");
        }
        if (index.equals(".") || index.equals("..")) {
            throw exceptionCtor.apply(index, "must not be '.' or '..'");
        }
    }

    /**
     * Creates an index in the cluster state and waits for the specified number of shard copies to
     * become active (as specified in {@link CreateIndexClusterStateUpdateRequest#waitForActiveShards()})
     * before sending the response on the listener. If the index creation was successfully applied on
     * the cluster state, then {@link ShardsAcknowledgedResponse#isAcknowledged()} will return
     * true, otherwise it will return false and no waiting will occur for started shards
     * ({@link ShardsAcknowledgedResponse#isShardsAcknowledged()} will also be false).  If the index
     * creation in the cluster state was successful and the requisite shard copies were started before
     * the timeout, then {@link ShardsAcknowledgedResponse#isShardsAcknowledged()} will
     * return true, otherwise if the operation timed out, then it will return false.
     *
     * @param masterNodeTimeout timeout on cluster state update in pending task queue
     * @param ackTimeout        timeout on waiting for all nodes to ack the cluster state update
     * @param waitForActiveShardsTimeout timeout for waiting for the {@link ActiveShardCount} specified in
     *                                   {@link CreateIndexClusterStateUpdateRequest#waitForActiveShards()} to be satisfied.
     *                                   May also be {@code null}, in which case it waits forever.
     * @param request the index creation cluster state update request
     * @param listener the listener on which to send the index creation cluster state update response
     */
    public void createIndex(
        final TimeValue masterNodeTimeout,
        final TimeValue ackTimeout,
        @Nullable final TimeValue waitForActiveShardsTimeout,
        final CreateIndexClusterStateUpdateRequest request,
        final ActionListener<ShardsAcknowledgedResponse> listener
    ) {
        assert descriptorForRequestIndexAndMappingVersion(request) == request.systemIndexDescriptor()
            : "Expected system index descriptor "
                + descriptorForRequestIndexAndMappingVersion(request)
                + " but got "
                + request.systemIndexDescriptor();
        assert request.dataStreamName() == null
            || systemIndices.findMatchingDataStreamDescriptor(request.dataStreamName()) == request.systemDataStreamDescriptor();

        logger.trace("createIndex[{}]", request);
        onlyCreateIndex(
            MasterService.maybeLimitMasterNodeTimeout(masterNodeTimeout, maxMasterNodeTimeout),
            ackTimeout,
            request,
            listener.delegateFailureAndWrap((delegate, response) -> {
                if (response.isAcknowledged()) {
                    logger.trace(
                        "[{}] index creation in project [{}] acknowledged, waiting for active shards [{}]",
                        request.index(),
                        request.projectId(),
                        request.waitForActiveShards()
                    );
                    ActiveShardsObserver.waitForActiveShards(
                        clusterService,
                        request.projectId(),
                        new String[] { request.index() },
                        request.waitForActiveShards(),
                        waitForActiveShardsTimeout,
                        delegate.map(shardsAcknowledged -> {
                            if (shardsAcknowledged == false) {
                                logger.debug(
                                    "[{}] index created, but the operation timed out while waiting for enough shards to be started.",
                                    request.index()
                                );
                            } else {
                                logger.trace("[{}] index created and shards acknowledged", request.index());
                            }
                            return ShardsAcknowledgedResponse.of(true, shardsAcknowledged);
                        })
                    );
                } else {
                    logger.trace("index creation not acknowledged for [{}]", request);
                    delegate.onResponse(ShardsAcknowledgedResponse.NOT_ACKNOWLEDGED);
                }
            })
        );
    }

    /**
     * Get the expected system index descriptor for the index name and mapping version on the request
     */
    private SystemIndexDescriptor descriptorForRequestIndexAndMappingVersion(CreateIndexClusterStateUpdateRequest request) {
        final var descriptorForIndex = systemIndices.findMatchingDescriptor(request.index());
        if (descriptorForIndex == null) {
            return null;
        }
        // If the expected descriptor is automatically managed, try and adjust it to the mapping version on the request descriptor
        final var requestDescriptor = request.systemIndexDescriptor();
        return requestDescriptor != null && descriptorForIndex.isAutomaticallyManaged() && requestDescriptor.isAutomaticallyManaged()
            ? descriptorForIndex.getDescriptorCompatibleWith(requestDescriptor.getMappingsVersion())
            : descriptorForIndex;
    }

    private void onlyCreateIndex(
        final TimeValue masterNodeTimeout,
        final TimeValue ackTimeout,
        final CreateIndexClusterStateUpdateRequest request,
        final ActionListener<AcknowledgedResponse> listener
    ) {
        ActionListener.run(listener, l -> {
            normalizeRequestSetting(request);
            final var task = new CreateIndexClusterStateUpdateTask(request, ackTimeout, l);
            createIndexTaskQueue.submitTask(task.toString(), task, masterNodeTimeout);
        });
    }

    static class CreateIndexClusterStateUpdateTask implements ClusterStateTaskListener {
        private final CreateIndexClusterStateUpdateRequest request;
        private final TimeValue ackTimeout;
        private final ActionListener<AcknowledgedResponse> listener;

        CreateIndexClusterStateUpdateTask(
            CreateIndexClusterStateUpdateRequest request,
            TimeValue ackTimeout,
            ActionListener<AcknowledgedResponse> listener
        ) {
            this.request = request;
            this.ackTimeout = ackTimeout;
            this.listener = listener;
        }

        @Override
        public void onFailure(Exception e) {
            logger.log(
                e instanceof ResourceAlreadyExistsException
                    || e instanceof ProcessClusterEventTimeoutException
                    || MasterService.isPublishFailureException(e) ? Level.TRACE : Level.DEBUG,
                () -> Strings.format("[%s] failed to create, in project [%s]", request.index(), request.projectId()),
                e
            );
            listener.onFailure(e);
        }

        private ClusterStateAckListener getAckListener(ActionListener<AcknowledgedResponse> responseListener) {
            return new ClusterStateAckListener() {
                @Override
                public boolean mustAck(DiscoveryNode discoveryNode) {
                    return true;
                }

                @Override
                public void onAllNodesAcked() {
                    responseListener.onResponse(AcknowledgedResponse.TRUE);
                }

                @Override
                public void onAckFailure(Exception e) {
                    responseListener.onResponse(AcknowledgedResponse.FALSE);
                }

                @Override
                public void onAckTimeout() {
                    responseListener.onResponse(AcknowledgedResponse.FALSE);
                }

                @Override
                public TimeValue ackTimeout() {
                    return ackTimeout;
                }
            };
        }

        @Override
        public String toString() {
            return Strings.format("create-index [%s], in project [%s], cause [%s]", request.index(), request.projectId(), request.cause());
        }
    }

    /**
     * Executes a batch of {@link CreateIndexClusterStateUpdateTask}s in a single cluster state update,
     * deferring allocation reroute() until all indices in the batch have been processed.
     */
    private class CreateIndexClusterStateUpdateTaskExecutor implements ClusterStateTaskExecutor<CreateIndexClusterStateUpdateTask> {
        @Override
        public ClusterState execute(BatchExecutionContext<CreateIndexClusterStateUpdateTask> batchExecutionContext) {
            final var allocationActionMultiListener = new AllocationActionMultiListener<AcknowledgedResponse>(
                threadPool.getThreadContext()
            );
            var state = batchExecutionContext.initialState();
            for (final var taskContext : batchExecutionContext.taskContexts()) {
                final var task = taskContext.getTask();
                try (var ignored = taskContext.captureResponseHeaders()) {
                    state = applyCreateIndexRequest(
                        state,
                        task.request,
                        false,
                        // Wait until all indices in the batch have been processed before doing a reroute
                        RerouteBehavior.SKIP_REROUTE,
                        rerouteCompletionIsNotRequired()
                    );
                    taskContext.success(task.getAckListener(allocationActionMultiListener.delay(task.listener)));
                } catch (Exception e) {
                    taskContext.onFailure(e);
                }
            }
            if (state != batchExecutionContext.initialState()) {
                try (var ignored = batchExecutionContext.dropHeadersContext()) {
                    state = allocationService.reroute(state, "create-index", allocationActionMultiListener.reroute());
                }
            } else {
                allocationActionMultiListener.noRerouteNeeded();
            }
            return state;
        }
    }

    private void normalizeRequestSetting(CreateIndexClusterStateUpdateRequest createIndexClusterStateRequest) {
        final var settings = Settings.builder()
            .put(createIndexClusterStateRequest.settings())
            .normalizePrefix(IndexMetadata.INDEX_SETTING_PREFIX)
            .build();
        indexScopedSettings.validate(settings, true);
        createIndexClusterStateRequest.settings(settings);
    }

    /**
     * Handles the cluster state transition to a version that reflects the {@link CreateIndexClusterStateUpdateRequest}.
     * All the requested changes are firstly validated before mutating the {@link ClusterState}.
     */
    public ClusterState applyCreateIndexRequest(
        ClusterState currentState,
        CreateIndexClusterStateUpdateRequest request,
        boolean silent,
        BiConsumer<ProjectMetadata.Builder, IndexMetadata> metadataTransformer,
        RerouteBehavior rerouteBehavior,
        ActionListener<Void> rerouteListener
    ) throws Exception {

        normalizeRequestSetting(request);
        logger.trace("executing IndexCreationTask for [{}] against cluster state version [{}]", request, currentState.version());

        final ProjectMetadata projectMetadata = currentState.getMetadata().projects().get(request.projectId());
        final RoutingTable routingTable = currentState.globalRoutingTable().routingTables().get(request.projectId());
        if (projectMetadata == null || routingTable == null) {
            throw new IndexCreationException(
                request.index(),
                new IllegalArgumentException("no such project [" + request.projectId() + "]")
            );
        }
        currentState.projectState(request.projectId()).ensureProjectNotUnderDeletion();

        validate(request, projectMetadata, routingTable);

        final Index recoverFromIndex = request.recoverFrom();
        final IndexMetadata sourceMetadata = recoverFromIndex == null ? null : projectMetadata.getIndexSafe(recoverFromIndex);

        if (sourceMetadata != null) {
            // If source metadata was provided, it means we're recovering from an existing index,
            // in which case templates don't apply, so create the index from the source metadata
            return applyCreateIndexRequestWithExistingMetadata(
                currentState,
                request,
                silent,
                sourceMetadata,
                metadataTransformer,
                rerouteBehavior,
                rerouteListener
            );
        } else {
            // The backing index may have a different name or prefix than the data stream name.
            final String name = request.dataStreamName() != null ? request.dataStreamName() : request.index();

            // The index being created is for a system data stream, so the backing index will also be a system index
            if (request.systemDataStreamDescriptor() != null) {
                return applyCreateIndexRequestForSystemDataStream(
                    currentState,
                    request,
                    silent,
                    metadataTransformer,
                    rerouteBehavior,
                    rerouteListener
                );
            }

            SystemIndexDescriptor descriptor = request.systemIndexDescriptor();
            // ignore all templates for all system indices that do not allow templates.
            // Essentially, all but .kibana indices, see KibanaPlugin.java.
            if (Objects.nonNull(descriptor) && descriptor.allowsTemplates() == false) {
                return applyCreateIndexRequestForSystemIndex(
                    currentState,
                    request,
                    silent,
                    descriptor.getIndexPattern(),
                    rerouteBehavior,
                    rerouteListener
                );
            }

            // Hidden indices apply templates slightly differently (ignoring wildcard '*'
            // templates), so we need to check to see if the request is creating a hidden index
            // prior to resolving which templates it matches
            final Boolean isHiddenFromRequest = IndexMetadata.INDEX_HIDDEN_SETTING.exists(request.settings())
                ? IndexMetadata.INDEX_HIDDEN_SETTING.get(request.settings())
                : null;

            ComposableIndexTemplate templateFromRequest = request.matchingTemplate();
            if (templateFromRequest != null) {
                return applyCreateIndexRequestWithV2Template(
                    currentState,
                    request,
                    silent,
                    templateFromRequest,
                    metadataTransformer,
                    rerouteBehavior,
                    rerouteListener
                );
            }

            // Check to see if a v2 template matched
            final String v2Template = MetadataIndexTemplateService.findV2Template(
                projectMetadata,
                name,
                isHiddenFromRequest != null && isHiddenFromRequest
            );

            if (v2Template != null) {
                // If a v2 template was found, it takes precedence over all v1 templates, so create
                // the index using that template and the request's specified settings
                return applyCreateIndexRequestWithV2Template(
                    currentState,
                    request,
                    silent,
                    v2Template,
                    metadataTransformer,
                    rerouteBehavior,
                    rerouteListener
                );
            } else {
                // A v2 template wasn't found, check the v1 templates, in the event no templates are
                // found creation still works using the request's specified index settings
                final List<IndexTemplateMetadata> v1Templates = MetadataIndexTemplateService.findV1Templates(
                    projectMetadata,
                    request.index(),
                    isHiddenFromRequest
                );

                if (v1Templates.size() > 1) {
                    deprecationLogger.warn(
                        DeprecationCategory.TEMPLATES,
                        "index_template_multiple_match",
                        "index [{}] matches multiple legacy templates [{}], composable templates will only match a single template",
                        request.index(),
                        v1Templates.stream().map(IndexTemplateMetadata::name).sorted().collect(Collectors.joining(", "))
                    );
                }

                return applyCreateIndexRequestWithV1Templates(
                    currentState,
                    request,
                    silent,
                    v1Templates,
                    metadataTransformer,
                    rerouteBehavior,
                    rerouteListener
                );
            }
        }
    }

    public ClusterState applyCreateIndexRequest(
        ClusterState currentState,
        CreateIndexClusterStateUpdateRequest request,
        boolean silent,
        RerouteBehavior rerouteBehavior,
        ActionListener<Void> rerouteListener
    ) throws Exception {
        return applyCreateIndexRequest(currentState, request, silent, null, rerouteBehavior, rerouteListener);
    }

    /**
     * Given the state and a request as well as the metadata necessary to build a new index,
     * validate the configuration with an actual index service as return a new cluster state with
     * the index added (and rerouted)
     * @param currentState the current state to base the new state off of
     * @param request the create index request
     * @param silent a boolean for whether logging should be at a lower or higher level
     * @param sourceMetadata when recovering from an existing index, metadata that should be copied to the new index
     * @param temporaryIndexMeta metadata for the new index built from templates, source metadata, and request settings
     * @param mappings a list of all mapping definitions to apply, in order
     * @param aliasSupplier a function that takes the real {@link IndexService} and returns a list of {@link AliasMetadata} aliases
     * @param templatesApplied a list of the names of the templates applied, for logging
     * @param metadataTransformer if provided, a function that may alter cluster metadata in the same cluster state update that
     *                            creates the index
     * @param rerouteBehavior controls whether allocation reroute() is triggered after index creation
     * @param rerouteListener listener called when reroute completes, or immediately if rerouting is skipped
     * @return a new cluster state with the index added
     */
    private ClusterState applyCreateIndexWithTemporaryService(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final IndexMetadata sourceMetadata,
        final IndexMetadata temporaryIndexMeta,
        final List<CompressedXContent> mappings,
        final Function<IndexService, List<AliasMetadata>> aliasSupplier,
        final List<String> templatesApplied,
        final BiConsumer<ProjectMetadata.Builder, IndexMetadata> metadataTransformer,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {
        // create the index here (on the master) to validate it can be created, as well as adding the mapping
        assert indicesService.hasIndex(temporaryIndexMeta.getIndex()) == false
            : Strings.format("Index [%s] already exists", temporaryIndexMeta.getIndex().getName());
        return indicesService.<ClusterState, Exception>withTempIndexService(temporaryIndexMeta, indexService -> {
            // If we're creating the index from an existing index, we should not provide any mappings, as the new index shards will take
            // care of copying the mappings from the source index during recovery. Providing mappings here would cause conflicts.
            if (sourceMetadata == null) {
                try {
                    updateIndexMappingsAndBuildSortOrder(indexService, request, mappings);
                } catch (Exception e) {
                    logger.log(silent ? Level.DEBUG : Level.INFO, "failed on parsing mappings on index creation [{}]", request.index(), e);
                    throw e;
                }
            }

            final List<AliasMetadata> aliases = aliasSupplier.apply(indexService);

            final IndexMetadata indexMetadata;
            try {
                indexMetadata = buildIndexMetadata(
                    request.index(),
                    aliases,
                    indexService.mapperService()::documentMapper,
                    temporaryIndexMeta.getSettings(),
                    temporaryIndexMeta.getRoutingNumShards(),
                    sourceMetadata,
                    temporaryIndexMeta.isSystem(),
                    temporaryIndexMeta.getCustomData(),
                    currentState.getMinTransportVersion()
                );
            } catch (Exception e) {
                logger.info("failed to build index metadata [{}]", request.index());
                throw e;
            }

            logger.log(
                silent ? Level.DEBUG : Level.INFO,
                "creating index [{}] in project [{}], cause [{}], templates {}, shards [{}]/[{}]",
                request.index(),
                request.projectId(),
                request.cause(),
                templatesApplied,
                indexMetadata.getNumberOfShards(),
                indexMetadata.getNumberOfReplicas()
            );

            indexService.getIndexEventListener().beforeIndexAddedToCluster(indexMetadata.getIndex(), indexMetadata.getSettings());

            ClusterState updated = clusterStateCreateIndex(
                currentState,
                request.projectId(),
                indexMetadata,
                metadataTransformer,
                blocksTransformerUponIndexCreation,
                allocationService.getShardRoutingRoleStrategy()
            );
            assert assertHasRefreshBlock(indexMetadata, updated.projectState(request.projectId()));
            if (rerouteBehavior == RerouteBehavior.SKIP_REROUTE) {
                if (rerouteListener != null) {
                    rerouteListener.onResponse(null);
                }
            } else {
                updated = allocationService.reroute(
                    updated,
                    "index [" + indexMetadata.getIndex().getName() + "] created in project [" + request.projectId() + "]",
                    rerouteListener
                );
            }
            return updated;
        });
    }

    /**
     * Given a state and index settings calculated after applying templates, validate metadata for
     * the new index, returning an {@link IndexMetadata} for the new index
     */
    private IndexMetadata buildAndValidateTemporaryIndexMetadata(
        final Settings aggregatedIndexSettings,
        final CreateIndexClusterStateUpdateRequest request,
        final int routingNumShards
    ) {

        final boolean isHiddenAfterTemplates = IndexMetadata.INDEX_HIDDEN_SETTING.get(aggregatedIndexSettings);
        validateDotIndex(request.index(), isHiddenAfterTemplates);

        // remove the setting it's temporary and is only relevant once we create the index
        final Settings indexSettings = Settings.builder()
            .put(aggregatedIndexSettings)
            .remove(IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.getKey())
            .build();

        final IndexMetadata.Builder tmpImdBuilder = IndexMetadata.builder(request.index());
        tmpImdBuilder.setRoutingNumShards(routingNumShards);
        tmpImdBuilder.settings(indexSettings);
        tmpImdBuilder.system(request.isSystem());

        // Set up everything, now locally create the index to see that things are ok, and apply
        IndexMetadata tempMetadata = tmpImdBuilder.build();
        validateActiveShardCount(request.waitForActiveShards(), tempMetadata);

        return tempMetadata;
    }

    // TODO: this method can be removed in 9.0 because we will no longer use v1 templates to create indices (only v2 templates)
    private ClusterState applyCreateIndexRequestWithV1Templates(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final List<IndexTemplateMetadata> templates,
        final BiConsumer<ProjectMetadata.Builder, IndexMetadata> projectMetadataTransformer,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {
        logger.debug(
            "applying create index request using legacy templates {}",
            templates.stream().map(IndexTemplateMetadata::name).toList()
        );

        final Map<String, Object> mappingsMap = parseV1Mappings(
            request.mappings(),
            templates.stream().map(IndexTemplateMetadata::getMappings).collect(toList()),
            xContentRegistry
        );

        final CompressedXContent mappings;
        if (mappingsMap.isEmpty()) {
            mappings = null;
        } else {
            mappings = new CompressedXContent(mappingsMap);
        }

        final Metadata metadata = currentState.getMetadata();
        final ProjectMetadata projectMetadata = metadata.getProject(request.projectId());
        final RoutingTable routingTable = currentState.routingTable(request.projectId());

        final Settings aggregatedIndexSettings = aggregateIndexSettings(
            metadata,
            projectMetadata,
            currentState.nodes(),
            currentState.blocks(),
            routingTable,
            request,
            resolveSettings(templates),
            mappings == null ? List.of() : List.of(mappings),
            null,
            settings,
            indexScopedSettings,
            shardLimitValidator,
            indexSettingProviders
        );
        int routingNumShards = getIndexNumberOfRoutingShards(aggregatedIndexSettings, null);
        IndexMetadata tmpImd = buildAndValidateTemporaryIndexMetadata(aggregatedIndexSettings, request, routingNumShards);

        return applyCreateIndexWithTemporaryService(
            currentState,
            request,
            silent,
            null,
            tmpImd,
            mappings == null ? List.of() : List.of(mappings),
            indexService -> resolveAndValidateAliases(
                request.index(),
                request.aliases(),
                MetadataIndexTemplateService.resolveAliases(templates),
                projectMetadata,
                // the context is only used for validation so it's fine to pass fake values for the
                // shard id and the current timestamp
                xContentRegistry,
                indexService.newSearchExecutionContext(0, 0, null, () -> 0L, null, emptyMap(), null, null),
                IndexService.dateMathExpressionResolverAt(request.getNameResolvedAt()),
                systemIndices::isSystemName
            ),
            templates.stream().map(IndexTemplateMetadata::getName).collect(toList()),
            projectMetadataTransformer,
            rerouteBehavior,
            rerouteListener
        );
    }

    private ClusterState applyCreateIndexRequestWithV2Template(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final String templateName,
        final BiConsumer<ProjectMetadata.Builder, IndexMetadata> projectMetadataTransformer,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {
        logger.debug("applying create index request using composable template [{}]", templateName);

        final Metadata metadata = currentState.getMetadata();
        final ProjectMetadata projectMetadata = metadata.getProject(request.projectId());

        ComposableIndexTemplate template = projectMetadata.templatesV2().get(templateName);
        final boolean isDataStream = template.getDataStreamTemplate() != null;
        if (isDataStream && request.dataStreamName() == null) {
            throw new IllegalArgumentException(
                "cannot create index with name ["
                    + request.index()
                    + "], because it matches with template ["
                    + templateName
                    + "] that creates data streams only, "
                    + "use create data stream api instead"
            );
        }
        return applyCreateIndexRequestWithV2Template(
            currentState,
            request,
            silent,
            template,
            projectMetadataTransformer,
            rerouteBehavior,
            rerouteListener
        );
    }

    private ClusterState applyCreateIndexRequestWithV2Template(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final ComposableIndexTemplate template,
        final BiConsumer<ProjectMetadata.Builder, IndexMetadata> projectMetadataTransformer,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {

        final Metadata metadata = currentState.getMetadata();
        final ProjectMetadata projectMetadata = metadata.getProject(request.projectId());
        final RoutingTable routingTable = currentState.routingTable(request.projectId());

        final boolean isDataStream = template.getDataStreamTemplate() != null;

        final List<CompressedXContent> mappings = collectV2Mappings(
            request.mappings(),
            projectMetadata,
            template,
            xContentRegistry,
            request.index()
        );
        request.setMatchingTemplate(template);
        final Settings aggregatedIndexSettings = aggregateIndexSettings(
            metadata,
            projectMetadata,
            currentState.nodes(),
            currentState.blocks(),
            routingTable,
            request,
            resolveSettings(template, projectMetadata.componentTemplates()),
            mappings,
            null,
            settings,
            indexScopedSettings,
            shardLimitValidator,
            indexSettingProviders
        );
        int routingNumShards = getIndexNumberOfRoutingShards(aggregatedIndexSettings, null);
        IndexMetadata tmpImd = buildAndValidateTemporaryIndexMetadata(aggregatedIndexSettings, request, routingNumShards);

        return applyCreateIndexWithTemporaryService(
            currentState,
            request,
            silent,
            null,
            tmpImd,
            mappings,
            indexService -> resolveAndValidateAliases(
                request.index(),
                // data stream aliases are created separately in MetadataCreateDataStreamService::createDataStream
                isDataStream ? Set.of() : request.aliases(),
                isDataStream ? List.of() : MetadataIndexTemplateService.resolveAliases(projectMetadata, template),
                projectMetadata,
                xContentRegistry,
                // the context is used ony for validation so it's fine to pass fake values for the shard id and the current timestamp
                indexService.newSearchExecutionContext(0, 0, null, () -> 0L, null, emptyMap(), null, null),
                IndexService.dateMathExpressionResolverAt(request.getNameResolvedAt()),
                systemIndices::isSystemName
            ),
            Collections.singletonList("provided in request"),
            projectMetadataTransformer,
            rerouteBehavior,
            rerouteListener
        );
    }

    private ClusterState applyCreateIndexRequestForSystemIndex(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final String indexPattern,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {
        logger.debug("applying create index request for system index [{}] matching pattern [{}]", request.index(), indexPattern);
        final Metadata metadata = currentState.getMetadata();
        final ProjectMetadata projectMetadata = metadata.getProject(request.projectId());
        final RoutingTable routingTable = currentState.routingTable(request.projectId());

        final Settings aggregatedIndexSettings = aggregateIndexSettings(
            metadata,
            projectMetadata,
            currentState.nodes(),
            currentState.blocks(),
            routingTable,
            request,
            Settings.EMPTY,
            null,
            null,
            settings,
            indexScopedSettings,
            shardLimitValidator,
            indexSettingProviders
        );
        final int routingNumShards = getIndexNumberOfRoutingShards(aggregatedIndexSettings, null);
        final IndexMetadata tmpImd = buildAndValidateTemporaryIndexMetadata(aggregatedIndexSettings, request, routingNumShards);

        return applyCreateIndexWithTemporaryService(
            currentState,
            request,
            silent,
            null,
            tmpImd,
            List.of(new CompressedXContent(MapperService.parseMapping(xContentRegistry, request.mappings()))),
            indexService -> resolveAndValidateAliases(
                request.index(),
                request.aliases(),
                List.of(),
                projectMetadata,
                // the context is only used for validation so it's fine to pass fake values for the
                // shard id and the current timestamp
                xContentRegistry,
                indexService.newSearchExecutionContext(0, 0, null, () -> 0L, null, emptyMap(), null, null),
                IndexService.dateMathExpressionResolverAt(request.getNameResolvedAt()),
                systemIndices::isSystemName
            ),
            List.of(),
            null,
            rerouteBehavior,
            rerouteListener
        );
    }

    private ClusterState applyCreateIndexRequestForSystemDataStream(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final BiConsumer<ProjectMetadata.Builder, IndexMetadata> projectMetadataTransformer,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {
        Objects.requireNonNull(request.systemDataStreamDescriptor());
        logger.debug("applying create index request for system data stream [{}]", request.systemDataStreamDescriptor());

        ComposableIndexTemplate template = request.systemDataStreamDescriptor().getComposableIndexTemplate();
        if (request.dataStreamName() == null && template.getDataStreamTemplate() != null) {
            throw new IllegalArgumentException(
                "cannot create index with name [" + request.index() + "], because it matches with a system data stream"
            );
        }

        final Map<String, ComponentTemplate> componentTemplates = request.systemDataStreamDescriptor().getComponentTemplates();
        final List<CompressedXContent> mappings = collectSystemV2Mappings(template, componentTemplates, xContentRegistry, request.index());

        final Metadata metadata = currentState.getMetadata();
        final ProjectMetadata projectMetadata = metadata.getProject(request.projectId());
        final RoutingTable routingTable = currentState.routingTable(request.projectId());

        final Settings aggregatedIndexSettings = aggregateIndexSettings(
            metadata,
            projectMetadata,
            currentState.nodes(),
            currentState.blocks(),
            routingTable,
            request,
            resolveSettings(template, componentTemplates),
            mappings,
            null,
            settings,
            indexScopedSettings,
            shardLimitValidator,
            indexSettingProviders
        );
        final int routingNumShards = getIndexNumberOfRoutingShards(aggregatedIndexSettings, null);
        final IndexMetadata tmpImd = buildAndValidateTemporaryIndexMetadata(aggregatedIndexSettings, request, routingNumShards);

        return applyCreateIndexWithTemporaryService(
            currentState,
            request,
            silent,
            null,
            tmpImd,
            mappings,
            indexService -> resolveAndValidateAliases(
                request.index(),
                request.aliases(),
                MetadataIndexTemplateService.resolveAliases(template, componentTemplates),
                projectMetadata,
                // the context is only used for validation so it's fine to pass fake values for the
                // shard id and the current timestamp
                xContentRegistry,
                indexService.newSearchExecutionContext(0, 0, null, () -> 0L, null, emptyMap(), null, null),
                IndexService.dateMathExpressionResolverAt(request.getNameResolvedAt()),
                systemIndices::isSystemName
            ),
            List.of(),
            projectMetadataTransformer,
            rerouteBehavior,
            rerouteListener
        );
    }

    private static List<CompressedXContent> collectSystemV2Mappings(
        final ComposableIndexTemplate composableIndexTemplate,
        final Map<String, ComponentTemplate> componentTemplates,
        final NamedXContentRegistry xContentRegistry,
        final String indexName
    ) throws Exception {
        List<CompressedXContent> templateMappings = MetadataIndexTemplateService.collectMappings(
            composableIndexTemplate,
            componentTemplates,
            indexName
        );
        return collectV2Mappings(null, templateMappings, xContentRegistry);
    }

    private static List<CompressedXContent> collectV2Mappings(
        @Nullable final String requestMappings,
        final List<CompressedXContent> templateMappings,
        final NamedXContentRegistry xContentRegistry
    ) throws IOException {
        List<CompressedXContent> result = new ArrayList<>(templateMappings.size() + 1);
        result.addAll(templateMappings);
        if (requestMappings != null) {
            Map<String, Object> parsedRequestMappings = MapperService.parseMapping(xContentRegistry, requestMappings);
            if (parsedRequestMappings.isEmpty() == false) {
                result.add(new CompressedXContent(parsedRequestMappings));
            }
        }
        return result;
    }

    public static List<CompressedXContent> collectV2Mappings(
        @Nullable final String requestMappings,
        final ProjectMetadata projectMetadata,
        final ComposableIndexTemplate template,
        final NamedXContentRegistry xContentRegistry,
        final String indexName
    ) throws IOException {
        List<CompressedXContent> templateMappings = MetadataIndexTemplateService.collectMappings(
            template,
            projectMetadata.componentTemplates(),
            indexName
        );
        return collectV2Mappings(requestMappings, templateMappings, xContentRegistry);
    }

    private ClusterState applyCreateIndexRequestWithExistingMetadata(
        final ClusterState currentState,
        final CreateIndexClusterStateUpdateRequest request,
        final boolean silent,
        final IndexMetadata sourceMetadata,
        final BiConsumer<ProjectMetadata.Builder, IndexMetadata> projectMetadataTransformer,
        final RerouteBehavior rerouteBehavior,
        final ActionListener<Void> rerouteListener
    ) throws Exception {
        logger.info("applying create index request using existing index [{}] metadata", sourceMetadata.getIndex().getName());

        final Map<String, Object> mappings = MapperService.parseMapping(xContentRegistry, request.mappings());
        if (mappings.isEmpty() == false) {
            throw new IllegalArgumentException(
                "mappings are not allowed when creating an index from a source index, " + "all mappings are copied from the source index"
            );
        }

        final Metadata metadata = currentState.getMetadata();
        final ProjectMetadata projectMetadata = metadata.getProject(request.projectId());
        final RoutingTable routingTable = currentState.routingTable(request.projectId());

        final Settings aggregatedIndexSettings = aggregateIndexSettings(
            metadata,
            projectMetadata,
            currentState.nodes(),
            currentState.blocks(),
            routingTable,
            request,
            Settings.EMPTY,
            null,
            sourceMetadata,
            settings,
            indexScopedSettings,
            shardLimitValidator,
            indexSettingProviders
        );
        final int routingNumShards = getIndexNumberOfRoutingShards(aggregatedIndexSettings, sourceMetadata);
        IndexMetadata tmpImd = buildAndValidateTemporaryIndexMetadata(aggregatedIndexSettings, request, routingNumShards);

        return applyCreateIndexWithTemporaryService(
            currentState,
            request,
            silent,
            sourceMetadata,
            tmpImd,
            List.of(),
            indexService -> resolveAndValidateAliases(
                request.index(),
                request.aliases(),
                Collections.emptyList(),
                projectMetadata,
                xContentRegistry,
                // the context is only used for validation so it's fine to pass fake values for the
                // shard id and the current timestamp
                indexService.newSearchExecutionContext(0, 0, null, () -> 0L, null, emptyMap(), null, null),
                IndexService.dateMathExpressionResolverAt(request.getNameResolvedAt()),
                systemIndices::isSystemName
            ),
            List.of(),
            projectMetadataTransformer,
            rerouteBehavior,
            rerouteListener
        );
    }

    /**
     * Parses the provided mappings json and the inheritable mappings from the templates (if any)
     * into a map.
     *
     * The template mappings are applied in the order they are encountered in the list (clients
     * should make sure the lower index, closer to the head of the list, templates have the highest
     * {@link IndexTemplateMetadata#order()}). This merging makes no distinction between field
     * definitions, as may result in an invalid field definition
     */
    public static Map<String, Object> parseV1Mappings(
        String mappingsJson,
        List<CompressedXContent> templateMappings,
        NamedXContentRegistry xContentRegistry
    ) throws IOException {
        Map<String, Object> mappings = MapperService.parseMapping(xContentRegistry, mappingsJson);
        // apply templates, merging the mappings into the request mapping if exists
        for (CompressedXContent mapping : templateMappings) {
            if (mapping != null) {
                Map<String, Object> templateMapping = MapperService.parseMapping(xContentRegistry, mapping);
                if (templateMapping.isEmpty()) {
                    // Someone provided an empty '{}' for mappings, which is okay, but to avoid
                    // tripping the below assertion, we can safely ignore it
                    continue;
                }
                assert templateMapping.size() == 1 : "expected exactly one mapping value, got: " + templateMapping;
                // pre-8x templates may have a wrapper type other than _doc, so we re-wrap things here
                templateMapping = Collections.singletonMap(MapperService.SINGLE_MAPPING_NAME, templateMapping.values().iterator().next());
                if (mappings.isEmpty()) {
                    mappings = templateMapping;
                } else {
                    XContentHelper.mergeDefaults(mappings, templateMapping);
                }
            }
        }
        return mappings;
    }

    /**
     * Validates and creates the settings for the new index based on the explicitly configured settings via the
     * {@link CreateIndexClusterStateUpdateRequest}, inherited from templates and, if recovering from another index (ie. split, shrink,
     * clone), the resize settings, system indices default settings.
     *
     * The template mappings are applied in the order they are encountered in the list (clients should make sure the lower index, closer
     * to the head of the list, templates have the highest {@link IndexTemplateMetadata#order()})
     *
     * @return the aggregated settings for the new index
     */
    static Settings aggregateIndexSettings(
        Metadata metadata,
        ProjectMetadata projectMetadata,
        DiscoveryNodes nodes,
        ClusterBlocks clusterBlocks,
        RoutingTable routingTable,
        CreateIndexClusterStateUpdateRequest request,
        Settings combinedTemplateSettings,
        List<CompressedXContent> combinedTemplateMappings,
        @Nullable IndexMetadata sourceMetadata,
        Settings nodeSettings,
        IndexScopedSettings indexScopedSettings,
        ShardLimitValidator shardLimitValidator,
        Set<IndexSettingProvider> indexSettingProviders
    ) {
        final boolean isDataStreamIndex = request.dataStreamName() != null;

        // Create a builder for the request settings. We transform these into a builder
        // because we may want settings to be "removed" from these prior to being set on the new
        // index (see more comments below)
        final Settings.Builder requestSettings = Settings.builder().put(request.settings());

        // Create a combined builder that serves two purposes:
        // 1) It is used to pass to the IndexSettingProviders so they can see the combined settings
        // that will be applied to the new index
        // 2) It is used to create the IndexVersion for the new index which will be passed in to the IndexSettingProviders.
        // IndexSettingProviders are not allowed to set the index version.
        // Otherwise, they wouldn't be able to rely on the version they receive because another provider would be able to change it.
        Settings.Builder templateAndRequestSettingsBuilder = Settings.builder().put(combinedTemplateSettings).put(request.settings());
        if (request.isFailureIndex()) {
            DataStreamFailureStoreDefinition.filterUserDefinedSettings(templateAndRequestSettingsBuilder);
        }
        final Settings templateAndRequestSettings = templateAndRequestSettingsBuilder.build();
        final IndexVersion createdVersion;
        if (IndexMetadata.SETTING_INDEX_VERSION_CREATED.exists(templateAndRequestSettings)) {
            createdVersion = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(templateAndRequestSettings);
        } else {
            createdVersion = IndexVersion.min(IndexVersion.current(), nodes.getMaxDataNodeCompatibleIndexVersion());
        }

        final Settings.Builder indexSettingsBuilder = Settings.builder();
        if (sourceMetadata == null) {
            final ComposableIndexTemplate matchingTemplate = request.matchingTemplate();
            final IndexMode templateIndexMode = request.isFailureIndex() || matchingTemplate == null
                ? null
                : projectMetadata.retrieveIndexModeFromTemplate(matchingTemplate);
            final boolean registryInstalledTemplate = matchingTemplate != null && matchingTemplate.isRegistryInstalled();

            // Loop through all the explicit index setting providers, adding them to the
            // additionalIndexSettings map
            final IndexSettingProviders.AdditionalSettings providedSettings = IndexSettingProviders.collectAdditionalSettings(
                indexSettingProviders,
                request.index(),
                request.dataStreamName(),
                templateIndexMode,
                registryInstalledTemplate,
                projectMetadata,
                Instant.ofEpochMilli(request.getNameResolvedAt()),
                templateAndRequestSettings,
                combinedTemplateMappings,
                createdVersion
            );

            // Resolve the provided settings against the template and request settings. A setting set to null in the template or the
            // request cancels the provided value, and settings of overruling providers replace the template and request values.
            // The precedence is: Provided Settings -> Template -> Request
            providedSettings.applyTo(templateAndRequestSettings, indexSettingsBuilder, requestSettings);
        }
        if (request.isFailureIndex()) {
            DataStreamFailureStoreDefinition.filterUserDefinedSettings(indexSettingsBuilder);
        }
        // now, put the request settings, so they override templates
        indexSettingsBuilder.put(requestSettings.build());

        if (sourceMetadata == null) { // not for shrink/split/clone
            // regardless of any previous logic, we're going to force there
            // to be an appropriate non-empty value for the tier preference
            String currentTierPreference = indexSettingsBuilder.get(DataTier.TIER_PREFERENCE);
            if (DataTier.parseTierList(currentTierPreference).isEmpty()) {
                String newTierPreference = isDataStreamIndex ? DataTier.DATA_HOT : DataTier.DATA_CONTENT;
                logger.debug(
                    "enforcing default [{}] setting for [{}] creation, replacing [{}] with [{}]",
                    DataTier.TIER_PREFERENCE,
                    request.index(),
                    currentTierPreference,
                    newTierPreference
                );
                indexSettingsBuilder.put(DataTier.TIER_PREFERENCE, newTierPreference);
            }
        }

        boolean systemIndex = request.isSystem();
        Settings clusterSettings = metadata.settings();

        indexSettingsBuilder.put(IndexMetadata.SETTING_VERSION_CREATED, createdVersion);
        if (INDEX_NUMBER_OF_SHARDS_SETTING.exists(indexSettingsBuilder) == false) {
            indexSettingsBuilder.put(SETTING_NUMBER_OF_SHARDS, INDEX_NUMBER_OF_SHARDS_SETTING.get(nodeSettings));
        }
        // When the system-index replica settings are explicitly configured (via cluster API or node settings),
        // they take priority over whatever the descriptor or a matching template put in the builder.
        // This ensures a newly created managed system index — whose descriptor may pre-fill auto_expand_replicas —
        // picks up the operator's configured value immediately, without waiting for a subsequent settings change.
        boolean systemReplicasExplicitlySet = systemIndex
            && (SystemIndices.NUMBER_OF_REPLICAS_SETTING.exists(clusterSettings)
                || SystemIndices.NUMBER_OF_REPLICAS_SETTING.exists(nodeSettings));
        if (INDEX_NUMBER_OF_REPLICAS_SETTING.exists(indexSettingsBuilder) == false || systemReplicasExplicitlySet) {
            indexSettingsBuilder.put(
                SETTING_NUMBER_OF_REPLICAS,
                systemIndex
                    ? SystemIndices.NUMBER_OF_REPLICAS_SETTING.get(clusterSettings, nodeSettings)
                    : INDEX_NUMBER_OF_REPLICAS_SETTING.get(nodeSettings)
            );
        }
        boolean systemAutoExpandExplicitlySet = systemIndex
            && (SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.exists(clusterSettings)
                || SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.exists(nodeSettings));
        if (indexSettingsBuilder.get(SETTING_AUTO_EXPAND_REPLICAS) == null || systemAutoExpandExplicitlySet) {
            AutoExpandReplicas settingValue;
            if (systemAutoExpandExplicitlySet) {
                settingValue = SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.get(clusterSettings, nodeSettings);
            } else if (IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING.exists(nodeSettings)) {
                settingValue = IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING.get(nodeSettings);
            } else {
                settingValue = null;
            }
            if (settingValue != null) {
                indexSettingsBuilder.put(SETTING_AUTO_EXPAND_REPLICAS, settingValue.toString());
            }
        }

        if (indexSettingsBuilder.get(SETTING_CREATION_DATE) == null) {
            indexSettingsBuilder.put(SETTING_CREATION_DATE, Instant.now().toEpochMilli());
        }
        indexSettingsBuilder.put(IndexMetadata.SETTING_INDEX_PROVIDED_NAME, request.getProvidedName());
        indexSettingsBuilder.put(SETTING_INDEX_UUID, UUIDs.randomBase64UUID());

        if (sourceMetadata != null) {
            assert request.resizeType() != null;
            prepareResizeIndexSettings(
                projectMetadata,
                clusterBlocks,
                routingTable,
                indexSettingsBuilder,
                request.recoverFrom(),
                request.index(),
                request.resizeType(),
                request.copySettings(),
                indexScopedSettings
            );
        }

        trimIgnoreDynamicBeyondLimit(indexSettingsBuilder, request.settings());
        Settings indexSettings = indexSettingsBuilder.build();
        /*
         * We can not validate settings until we have applied templates, otherwise we do not know the actual settings
         * that will be used to create this index.
         */
        shardLimitValidator.validateShardLimit(indexSettings, nodes, metadata);
        validateSoftDeleteSettings(indexSettings);
        validateTranslogRetentionSettings(indexSettings);
        validateStoreTypeSetting(indexSettings);
        validateSliceRoutingPartitionSize(indexSettings, sourceMetadata == null ? null : sourceMetadata.getSettings());
        return indexSettings;
    }

    /**
     * Removes {@code index.mapping.total_fields.ignore_dynamic_beyond_limit: true} from the settings of a strictly columnar index, see
     * {@link MapperService#isIgnoreDynamicBeyondLimitIgnored}. Warns only if the request set it, because templates, including built-in
     * ones like {@code logs@settings}, set it too and users can't act on those. Reads the creation version from the builder, because a
     * resize target takes the one of its source index.
     */
    private static void trimIgnoreDynamicBeyondLimit(Settings.Builder indexSettingsBuilder, Settings requestSettings) {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        String value = indexSettingsBuilder.get(key);
        if (value == null || Booleans.parseBoolean(value) == false) {
            return;
        }
        Settings resolvedSettings = indexSettingsBuilder.build();
        IndexMode mode = IndexMode.fromIndexSettingsWithoutValidation(resolvedSettings);
        IndexVersion createdVersion = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(resolvedSettings);
        if (MapperService.isIgnoreDynamicBeyondLimitIgnored(mode, createdVersion) == false) {
            return;
        }
        indexSettingsBuilder.remove(key);
        if (requestSettings.getAsBoolean(key, false)) {
            deprecationLogger.warn(
                DeprecationCategory.SETTINGS,
                "ignore_dynamic_beyond_limit_ignored_in_columnar",
                "[{}: true] is ignored in columnar index modes, because fields beyond the limit can't be kept in _source. "
                    + "Documents that exceed the limit are rejected instead.",
                key
            );
        }
    }

    /**
     * Validates that additional settings don't have keys that are already defined in all additional settings
     * and that they don't try to set {@link IndexMetadata#SETTING_VERSION_CREATED}.
     *
     * @param provider                  The {@link IndexSettingProvider} that produced <code>additionalSettings</code>
     * @param additionalSettings        The settings produced by the specified <code>provider</code>
     * @param allAdditionalSettings     A settings builder containing all additional settings produced by any {@link IndexSettingProvider}
     *                                  that already executed
     * @throws IllegalArgumentException If any of the validations fail
     */
    public static void validateAdditionalSettings(
        IndexSettingProvider provider,
        Settings additionalSettings,
        Settings.Builder allAdditionalSettings
    ) throws IllegalArgumentException {
        for (String settingName : additionalSettings.keySet()) {
            if (allAdditionalSettings.keys().contains(settingName)) {
                var name = provider.getClass().getSimpleName();
                var message = Strings.format("additional index setting [%s] added by [%s] is already present", settingName, name);
                throw new IllegalArgumentException(message);
            }
            if (IndexMetadata.SETTING_VERSION_CREATED.equals(settingName)) {
                var name = provider.getClass().getSimpleName();
                var message = Strings.format(
                    "setting [%s] added by [%s] is not allowed to be set via an IndexSettingProvider",
                    settingName,
                    name
                );
                throw new IllegalArgumentException(message);
            }
        }
    }

    private static void validateSoftDeleteSettings(Settings indexSettings) {
        if (IndexSettings.INDEX_SOFT_DELETES_SETTING.get(indexSettings) == false
            && IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(indexSettings).onOrAfter(IndexVersions.V_8_0_0)) {
            throw new IllegalArgumentException(
                "Creating indices with soft-deletes disabled is no longer supported. "
                    + "Please do not specify a value for setting [index.soft_deletes.enabled]."
            );
        }
    }

    /**
     * Calculates the number of routing shards based on the configured value in indexSettings or if recovering from another index
     * it will return the value configured for that index.
     */
    static int getIndexNumberOfRoutingShards(Settings indexSettings, @Nullable IndexMetadata sourceMetadata) {
        final int routingNumShards = getIndexNumberOfRoutingShards(
            indexSettings,
            sourceMetadata == null ? 1 : sourceMetadata.getNumberOfShards(),
            sourceMetadata == null ? 0 : sourceMetadata.getRoutingNumShards()
        );
        return routingNumShards;
    }

    /**
     * Calculates the number of routing shards based on the configured value in indexSettings or if recovering from another index
     * it will return the value configured for that index.
     */
    static int getIndexNumberOfRoutingShards(Settings indexSettings, final int sourceNumShards, final int sourceRoutingNumShards) {
        final int numTargetShards = INDEX_NUMBER_OF_SHARDS_SETTING.get(indexSettings);
        final IndexVersion indexVersionCreated = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(indexSettings);
        final int routingNumShards;
        if (sourceNumShards == 1) {
            // in this case we either have no index to recover from or
            // we have a source index with 1 shard and without an explicit split factor
            // or one that is valid in that case we can split into whatever and auto-generate a new factor.
            // (Don't use IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(indexSettings) here, otherwise
            // we get the default value when `null` has been provided as value)
            if (indexSettings.get(IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.getKey()) != null) {
                routingNumShards = IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(indexSettings);
            } else {
                routingNumShards = calculateNumRoutingShards(numTargetShards, indexVersionCreated);
            }
        } else {
            assert IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.exists(indexSettings) == false
                : "index.number_of_routing_shards should not be present on the target index on resize";
            routingNumShards = sourceRoutingNumShards;
        }
        return routingNumShards;
    }

    /**
     * Validate and resolve the aliases explicitly set for the index, together with the ones inherited from the specified
     * templates.
     *
     * The template mappings are applied in the order they are encountered in the list (clients should make sure the lower index, closer
     * to the head of the list, templates have the highest {@link IndexTemplateMetadata#order()})
     *
     * @return the list of resolved aliases, with the explicitly provided aliases occurring first (having a higher priority) followed by
     * the ones inherited from the templates
     */
    public static List<AliasMetadata> resolveAndValidateAliases(
        String index,
        Set<Alias> aliases,
        List<Map<String, AliasMetadata>> templateAliases,
        ProjectMetadata projectMetadata,
        NamedXContentRegistry xContentRegistry,
        SearchExecutionContext searchExecutionContext,
        Function<String, String> indexNameExpressionResolver,
        Predicate<String> systemNamePredicate
    ) {

        // Keep a separate set to facilitate searches when processing aliases from the template
        Set<Alias> resolvedExpressions = new HashSet<>();
        List<AliasMetadata> resolvedAliases = new ArrayList<>();
        for (Alias alias : aliases) {
            final String resolvedExpression = indexNameExpressionResolver.apply(alias.name());
            alias = alias.name(resolvedExpression);
            AliasValidator.validateAlias(alias, index, projectMetadata);
            if (Strings.hasLength(alias.filter())) {
                AliasValidator.validateAliasFilter(alias.name(), alias.filter(), searchExecutionContext, xContentRegistry);
            }

            AliasMetadata aliasMetadata = AliasMetadata.builder(alias.name())
                .filter(alias.filter())
                .indexRouting(alias.indexRouting())
                .searchRouting(alias.searchRouting())
                .writeIndex(alias.writeIndex())
                .isHidden(systemNamePredicate.test(alias.name()) ? Boolean.TRUE : alias.isHidden())
                .build();
            resolvedAliases.add(aliasMetadata);
            resolvedExpressions.add(new Alias(resolvedExpression));
        }

        Map<String, AliasMetadata> templatesAliases = new HashMap<>();
        for (Map<String, AliasMetadata> templateAliasConfig : templateAliases) {
            // handle aliases
            for (Map.Entry<String, AliasMetadata> entry : templateAliasConfig.entrySet()) {
                String resolvedTemplateExpression = indexNameExpressionResolver.apply(entry.getValue().alias());
                AliasMetadata aliasMetadata = AliasMetadata.newAliasMetadata(entry.getValue(), resolvedTemplateExpression);

                // if an alias with same name came with the create index request itself,
                // ignore this one taken from the index template
                if (resolvedExpressions.contains(new Alias(aliasMetadata.alias()))) {
                    continue;
                }
                // if an alias with same name was already processed, ignore this one
                if (templatesAliases.containsKey(entry.getKey())) {
                    continue;
                }

                // Allow templatesAliases to be templated by replacing a token with the
                // name of the index that we are applying it to
                if (aliasMetadata.alias().contains("{index}")) {
                    String templatedAlias = aliasMetadata.alias().replace("{index}", index);
                    aliasMetadata = AliasMetadata.newAliasMetadata(aliasMetadata, templatedAlias);
                }

                // set system aliases from templates to hidden
                if (systemNamePredicate.test(aliasMetadata.alias())) {
                    aliasMetadata = AliasMetadata.builder(aliasMetadata.alias())
                        .filter(aliasMetadata.filter())
                        .indexRouting(aliasMetadata.indexRouting())
                        .searchRouting(aliasMetadata.searchRouting())
                        .writeIndex(aliasMetadata.writeIndex())
                        .isHidden(true)
                        .build();
                }

                AliasValidator.validateAliasMetadata(aliasMetadata, index, projectMetadata);
                if (aliasMetadata.filter() != null) {
                    AliasValidator.validateAliasFilter(
                        aliasMetadata.alias(),
                        aliasMetadata.filter().uncompressed(),
                        searchExecutionContext,
                        xContentRegistry
                    );
                }
                templatesAliases.put(aliasMetadata.alias(), aliasMetadata);
                resolvedAliases.add((aliasMetadata));
            }
        }
        return resolvedAliases;

    }

    /**
     * Creates the index into the cluster state applying the provided blocks. The final cluster state will contain an updated routing
     * table based on the live nodes.
     */
    @FixForMultiProject
    static ClusterState clusterStateCreateIndex(
        ClusterState currentState,
        ProjectId projectId,
        IndexMetadata indexMetadata,
        BiConsumer<ProjectMetadata.Builder, IndexMetadata> projectMetadataTransformer,
        ClusterBlocksTransformer blocksTransformer,
        ShardRoutingRoleStrategy shardRoutingRoleStrategy
    ) {
        ProjectMetadata currentProjectMetadata = currentState.metadata().getProject(projectId);
        final ProjectMetadata newProjectMetadata;
        if (projectMetadataTransformer != null) {
            ProjectMetadata.Builder projectMetadataBuilder = ProjectMetadata.builder(currentProjectMetadata);
            projectMetadataBuilder.put(indexMetadata, false);
            projectMetadataTransformer.accept(projectMetadataBuilder, indexMetadata);
            newProjectMetadata = projectMetadataBuilder.build();
        } else {
            newProjectMetadata = currentProjectMetadata.withAddedIndex(indexMetadata);
        }

        var blocksBuilder = ClusterBlocks.builder().blocks(currentState.blocks());
        blocksBuilder.updateBlocks(projectId, indexMetadata);
        if (blocksTransformer != null) {
            blocksTransformer.apply(blocksBuilder, projectId, indexMetadata);
        }

        var routingTableBuilder = RoutingTable.builder(shardRoutingRoleStrategy, currentState.routingTable(projectId))
            .addAsNew(newProjectMetadata.index(indexMetadata.getIndex().getName()));

        return ClusterState.builder(currentState)
            .blocks(blocksBuilder)
            .putProjectMetadata(newProjectMetadata)
            .routingTable(GlobalRoutingTable.builder(currentState.globalRoutingTable()).put(projectId, routingTableBuilder).build())
            .build();
    }

    /**
     * Whether a new index starts with {@link IndexSettings#RETAINS_UNMAPPED_FIELDS_SETTING} set: its mapping can keep a field it
     * does not declare, or the index it is a copy of has that setting.
     */
    private static boolean retainsUnmappedFields(
        Settings indexSettings,
        @Nullable IndexMetadata sourceMetadata,
        @Nullable DocumentMapper docMapper
    ) {
        if (IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(indexSettings).before(IndexVersions.TRACKS_UNMAPPED_FIELD_RETENTION)) {
            return false;
        }
        if (sourceMetadata != null
            && IndexSettings.retainsUnmappedFields(sourceMetadata.getCreationVersion(), sourceMetadata.getSettings())) {
            return true;
        }
        return docMapper != null && docMapper.mapping().getRoot().canRetainUnmappedFields();
    }

    static IndexMetadata buildIndexMetadata(
        String indexName,
        List<AliasMetadata> aliases,
        Supplier<DocumentMapper> documentMapperSupplier,
        Settings indexSettings,
        int routingNumShards,
        @Nullable IndexMetadata sourceMetadata,
        boolean isSystem,
        Map<String, DiffableStringMap> customData,
        TransportVersion minClusterTransportVersion
    ) {
        DocumentMapper docMapper = documentMapperSupplier.get();
        if (retainsUnmappedFields(indexSettings, sourceMetadata, docMapper)) {
            indexSettings = Settings.builder().put(indexSettings).put(IndexSettings.RETAINS_UNMAPPED_FIELDS_SETTING.getKey(), true).build();
        }
        IndexMetadata.Builder indexMetadataBuilder = createIndexMetadataBuilder(indexName, sourceMetadata, indexSettings, routingNumShards);
        indexMetadataBuilder.system(isSystem);
        indexMetadataBuilder.transportVersion(minClusterTransportVersion);
        // now, update the mappings with the actual source
        Map<String, MappingMetadata> mappingsMetadata = new HashMap<>();
        if (docMapper != null) {
            MappingMetadata mappingMd = new MappingMetadata(docMapper);
            mappingsMetadata.put(docMapper.type(), mappingMd);
            indexMetadataBuilder.putInferenceFields(docMapper.mappers().inferenceFields());
        }

        for (MappingMetadata mappingMd : mappingsMetadata.values()) {
            indexMetadataBuilder.putMapping(mappingMd);
        }

        // apply the aliases in reverse order as the lower index ones have higher order
        for (int i = aliases.size() - 1; i >= 0; i--) {
            indexMetadataBuilder.putAlias(aliases.get(i));
        }

        indexMetadataBuilder.state(IndexMetadata.State.OPEN);
        indexMetadataBuilder.putCustom(customData);
        return indexMetadataBuilder.build();
    }

    /**
     * Creates an {@link IndexMetadata.Builder} for the provided index and sets a valid primary term for all the shards if a source
     * index meta data is provided (this represents the case where we're shrinking/splitting an index and the primary term for the newly
     * created index needs to be gte than the maximum term in the source index).
     */
    private static IndexMetadata.Builder createIndexMetadataBuilder(
        String indexName,
        @Nullable IndexMetadata sourceMetadata,
        Settings indexSettings,
        int routingNumShards
    ) {
        final IndexMetadata.Builder builder = IndexMetadata.builder(indexName);
        builder.setRoutingNumShards(routingNumShards);
        builder.settings(indexSettings);

        if (sourceMetadata != null) {
            /*
             * We need to arrange that the primary term on all the shards in the shrunken index is at least as large as
             * the maximum primary term on all the shards in the source index. This ensures that we have correct
             * document-level semantics regarding sequence numbers in the shrunken index.
             */
            final long primaryTerm = IntStream.range(0, sourceMetadata.getNumberOfShards())
                .mapToLong(sourceMetadata::primaryTerm)
                .max()
                .getAsLong();
            for (int shardId = 0; shardId < builder.numberOfShards(); shardId++) {
                builder.primaryTerm(shardId, primaryTerm);
            }
        }
        return builder;
    }

    private static void updateIndexMappingsAndBuildSortOrder(
        IndexService indexService,
        CreateIndexClusterStateUpdateRequest request,
        List<CompressedXContent> mappings
    ) throws IOException {
        MapperService mapperService = indexService.mapperService();
        IndexMode indexMode = indexService.getIndexSettings() != null ? indexService.getIndexSettings().getMode() : IndexMode.STANDARD;
        List<CompressedXContent> allMappings = new ArrayList<>();
        final CompressedXContent defaultMapping = indexMode.getDefaultMapping(indexService.getIndexSettings());
        if (defaultMapping != null) {
            allMappings.add(defaultMapping);
        }
        allMappings.addAll(mappings);
        mapperService.merge(MapperService.SINGLE_MAPPING_NAME, allMappings, MergeReason.INDEX_TEMPLATE);

        indexMode.validateTimestampFieldMapping(request.dataStreamName() != null, mapperService.mappingLookup());

        // now that the mapping is merged we can validate the index sort.
        // we cannot validate for index shrinking since the mapping is empty
        // at this point. The validation will take place later in the process
        // (when all shards are copied in a single place).
        indexService.getIndexSortSupplier().get();
    }

    private static void validateActiveShardCount(ActiveShardCount waitForActiveShards, IndexMetadata indexMetadata) {
        if (waitForActiveShards == ActiveShardCount.DEFAULT) {
            waitForActiveShards = indexMetadata.getWaitForActiveShards();
        }
        if (waitForActiveShards.validate(indexMetadata.getNumberOfReplicas()) == false) {
            throw new IllegalArgumentException(
                "invalid wait_for_active_shards["
                    + waitForActiveShards
                    + "]: cannot be greater than number of shard copies ["
                    + (indexMetadata.getNumberOfReplicas() + 1)
                    + "]"
            );
        }
    }

    private void validate(CreateIndexClusterStateUpdateRequest request, ProjectMetadata projectMetadata, RoutingTable routingTable) {
        validateIndexLimit(projectMetadata, request);
        validateIndexName(request.index(), projectMetadata, routingTable);
        validateIndexSettings(request.index(), request.settings(), forbidPrivateIndexSettings && request.settingsSystemProvided() == false);
    }

    public void validateIndexSettings(String indexName, final Settings settings, final boolean forbidPrivateIndexSettings)
        throws IndexCreationException {
        List<String> validationErrors = getIndexSettingsValidationErrors(settings, null, forbidPrivateIndexSettings);

        if (validationErrors.isEmpty() == false) {
            ValidationException validationException = new ValidationException();
            validationException.addValidationErrors(validationErrors);
            throw new IndexCreationException(indexName, validationException);
        }
    }

    List<String> getIndexSettingsValidationErrors(
        final Settings settings,
        @Nullable Settings systemProvided,
        final boolean forbidPrivateIndexSettings
    ) {
        List<String> validationErrors = validateIndexCustomPath(settings, env.sharedDataDir());
        if (forbidPrivateIndexSettings) {
            validationErrors.addAll(validatePrivateSettingsNotExplicitlySet(settings, systemProvided, indexScopedSettings));
        }
        return validationErrors;
    }

    private static List<String> validatePrivateSettingsNotExplicitlySet(
        Settings settings,
        @Nullable Settings systemProvided,
        IndexScopedSettings indexScopedSettings
    ) {
        List<String> validationErrors = new ArrayList<>();
        for (final String key : settings.keySet()) {
            final Setting<?> setting = indexScopedSettings.get(key);
            if (setting == null) {
                assert indexScopedSettings.isPrivateSetting(key) : "expected [" + key + "] to be private but it was not";
            } else if (setting.isPrivateIndex() && isSystemProvided(key, settings, systemProvided) == false) {
                validationErrors.add("private index setting [" + key + "] can not be set explicitly");
            }
        }
        return validationErrors;
    }

    /*
     * System-provided settings are always allowed to configure private settings.
     * These are typically coming from an IndexSettingProvider.
     */
    private static boolean isSystemProvided(String key, Settings settings, @Nullable Settings systemProvided) {
        return systemProvided != null && settings.get(key).equals(systemProvided.get(key));
    }

    /**
     * Validates that the configured index data path (if any) is a sub-path of the configured shared data path (if any)
     *
     * @param settings the index configured settings
     * @param sharedDataPath the configured `path.shared_data` (if any)
     * @return a list containing validaton errors or an empty list if there aren't any errors
     */
    private static List<String> validateIndexCustomPath(Settings settings, @Nullable Path sharedDataPath) {
        String customPath = IndexMetadata.INDEX_DATA_PATH_SETTING.get(settings);
        List<String> validationErrors = new ArrayList<>();
        if (Strings.isEmpty(customPath) == false) {
            if (sharedDataPath == null) {
                validationErrors.add("path.shared_data must be set in order to use custom data paths");
            } else {
                Path resolvedPath = PathUtils.get(new Path[] { sharedDataPath }, customPath);
                if (resolvedPath == null) {
                    validationErrors.add("custom path [" + customPath + "] is not a sub-path of path.shared_data [" + sharedDataPath + "]");
                }
            }
        }
        return validationErrors;
    }

    /**
     * Validates the settings and mappings for shrinking an index.
     *
     * @return the list of nodes at least one instance of the source index shards are allocated
     */
    static List<String> validateShrinkIndex(
        ProjectMetadata projectMetadata,
        ClusterBlocks clusterBlocks,
        RoutingTable routingTable,
        String sourceIndex,
        String targetIndexName,
        Settings targetIndexSettings
    ) {
        IndexMetadata sourceMetadata = validateResize(projectMetadata, clusterBlocks, sourceIndex, targetIndexName, targetIndexSettings);
        if (sourceMetadata.isSearchableSnapshot()) {
            throw new IllegalArgumentException("can't shrink searchable snapshot index [" + sourceIndex + ']');
        }
        assert INDEX_NUMBER_OF_SHARDS_SETTING.exists(targetIndexSettings);
        IndexMetadata.selectShrinkShards(0, sourceMetadata, INDEX_NUMBER_OF_SHARDS_SETTING.get(targetIndexSettings));

        if (sourceMetadata.getNumberOfShards() == 1) {
            throw new IllegalArgumentException("can't shrink an index with only one shard");
        }

        // now check that index is all on one node
        final IndexRoutingTable table = routingTable.index(sourceIndex);
        Map<String, AtomicInteger> nodesToNumRouting = new HashMap<>();
        int numShards = sourceMetadata.getNumberOfShards();
        for (ShardRouting routing : table.shardsWithState(ShardRoutingState.STARTED)) {
            nodesToNumRouting.computeIfAbsent(routing.currentNodeId(), (s) -> new AtomicInteger(0)).incrementAndGet();
        }
        List<String> nodesToAllocateOn = new ArrayList<>();
        for (Map.Entry<String, AtomicInteger> entries : nodesToNumRouting.entrySet()) {
            int numAllocations = entries.getValue().get();
            assert numAllocations <= numShards : "wait what? " + numAllocations + " is > than num shards " + numShards;
            if (numAllocations == numShards) {
                nodesToAllocateOn.add(entries.getKey());
            }
        }
        if (nodesToAllocateOn.isEmpty()) {
            throw new IllegalStateException("index " + sourceIndex + " must have all shards allocated on the same node to shrink index");
        }
        return nodesToAllocateOn;
    }

    static void validateSplitIndex(
        ProjectMetadata projectMetadata,
        ClusterBlocks clusterBlocks,
        String sourceIndex,
        String targetIndexName,
        Settings targetIndexSettings
    ) {
        IndexMetadata sourceMetadata = validateResize(projectMetadata, clusterBlocks, sourceIndex, targetIndexName, targetIndexSettings);
        if (sourceMetadata.isSearchableSnapshot()) {
            throw new IllegalArgumentException("can't split searchable snapshot index [" + sourceIndex + ']');
        }
        IndexMetadata.selectSplitShard(0, sourceMetadata, INDEX_NUMBER_OF_SHARDS_SETTING.get(targetIndexSettings));
    }

    static void validateCloneIndex(
        ProjectMetadata projectMetadata,
        ClusterBlocks clusterBlocks,
        String sourceIndex,
        String targetIndexName,
        Settings targetIndexSettings
    ) {
        IndexMetadata sourceMetadata = validateResize(projectMetadata, clusterBlocks, sourceIndex, targetIndexName, targetIndexSettings);
        if (sourceMetadata.isSearchableSnapshot()) {
            for (Setting<?> nonCloneableSetting : Arrays.asList(INDEX_STORE_TYPE_SETTING, INDEX_RECOVERY_TYPE_SETTING)) {
                if (nonCloneableSetting.exists(targetIndexSettings) == false) {
                    throw new IllegalArgumentException(
                        "can't clone searchable snapshot index ["
                            + sourceIndex
                            + "]; setting ["
                            + nonCloneableSetting.getKey()
                            + "] should be overridden"
                    );
                }
            }
        }
        IndexMetadata.selectCloneShard(0, sourceMetadata, INDEX_NUMBER_OF_SHARDS_SETTING.get(targetIndexSettings));
    }

    private static final Set<String> UNMODIFIABLE_SETTINGS_DURING_RESIZE = Set.of(
        IndexSettings.MODE.getKey(),
        IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(),
        IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_ORDER_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_MODE_SETTING.getKey(),
        IndexSortConfig.INDEX_SORT_MISSING_SETTING.getKey()
    );

    static IndexMetadata validateResize(
        ProjectMetadata projectMetadata,
        ClusterBlocks clusterBlocks,
        String sourceIndex,
        String targetIndexName,
        Settings targetIndexSettings
    ) {
        if (projectMetadata.hasIndex(targetIndexName)) {
            throw new ResourceAlreadyExistsException(projectMetadata.index(targetIndexName).getIndex());
        }
        if (projectMetadata.hasView(targetIndexName)) {
            throw new ResourceAlreadyExistsException(
                "cannot resize to [{}], as an ESQL view already exists with that name",
                targetIndexName
            );
        }
        if (projectMetadata.hasDataset(targetIndexName)) {
            throw new ResourceAlreadyExistsException(
                "cannot resize to [{}], as an ESQL dataset already exists with that name",
                targetIndexName
            );
        }
        final IndexMetadata sourceMetadata = projectMetadata.index(sourceIndex);
        if (sourceMetadata == null) {
            throw new IndexNotFoundException(sourceIndex);
        }

        IndexAbstraction source = projectMetadata.getIndicesLookup().get(sourceIndex);
        assert source != null;
        if (source.getParentDataStream() != null && source.getParentDataStream().getWriteIndex().equals(sourceMetadata.getIndex())) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "cannot resize the write index [%s] for data stream [%s]",
                    sourceIndex,
                    source.getParentDataStream().getName()
                )
            );
        }
        // ensure index is read-only
        if (clusterBlocks.indexBlocked(projectMetadata.id(), ClusterBlockLevel.WRITE, sourceIndex) == false) {
            throw new IllegalStateException("index " + sourceIndex + " must be read-only to resize index. use \"index.blocks.write=true\"");
        }
        // ensure no resharding operation is in progress
        if (sourceMetadata.getReshardingMetadata() != null) {
            throw new IllegalStateException("index " + sourceIndex + " cannot be resized while a resharding operation is in progress");
        }

        if (INDEX_NUMBER_OF_SHARDS_SETTING.exists(targetIndexSettings)) {
            // this method applies all necessary checks ie. if the target shards are less than the source shards
            // of if the source shards are divisible by the number of target shards
            IndexMetadata.getRoutingFactor(sourceMetadata.getNumberOfShards(), INDEX_NUMBER_OF_SHARDS_SETTING.get(targetIndexSettings));
        }
        for (String setting : UNMODIFIABLE_SETTINGS_DURING_RESIZE) {
            if (targetIndexSettings.hasValue(setting)) {
                throw new IllegalArgumentException("can't change setting [" + setting + "] during resize");
            }
        }
        return sourceMetadata;
    }

    static void prepareResizeIndexSettings(
        final ProjectMetadata projectMetadata,
        final ClusterBlocks clusterBlocks,
        final RoutingTable routingTable,
        final Settings.Builder indexSettingsBuilder,
        final Index resizeSourceIndex,
        final String resizeIntoName,
        final ResizeType type,
        final boolean copySettings,
        final IndexScopedSettings indexScopedSettings
    ) {
        final IndexMetadata sourceMetadata = projectMetadata.index(resizeSourceIndex.getName());
        if (type == ResizeType.SHRINK) {
            final List<String> nodesToAllocateOn = validateShrinkIndex(
                projectMetadata,
                clusterBlocks,
                routingTable,
                resizeSourceIndex.getName(),
                resizeIntoName,
                indexSettingsBuilder.build()
            );
            indexSettingsBuilder.put(INDEX_SHRINK_INITIAL_RECOVERY_KEY, Strings.arrayToCommaDelimitedString(nodesToAllocateOn.toArray()));
        } else if (type == ResizeType.SPLIT) {
            validateSplitIndex(projectMetadata, clusterBlocks, resizeSourceIndex.getName(), resizeIntoName, indexSettingsBuilder.build());
            indexSettingsBuilder.putNull(INDEX_SHRINK_INITIAL_RECOVERY_KEY);
        } else if (type == ResizeType.CLONE) {
            validateCloneIndex(projectMetadata, clusterBlocks, resizeSourceIndex.getName(), resizeIntoName, indexSettingsBuilder.build());
            indexSettingsBuilder.putNull(INDEX_SHRINK_INITIAL_RECOVERY_KEY);
        } else {
            throw new IllegalStateException("unknown resize type is " + type);
        }

        final Settings.Builder builder = Settings.builder();
        if (copySettings) {
            // copy all settings and non-copyable settings and settings that have already been set (e.g., from the request)
            for (final String key : sourceMetadata.getSettings().keySet()) {
                final Setting<?> setting = indexScopedSettings.get(key);
                if (setting == null) {
                    assert indexScopedSettings.isPrivateSetting(key) : key;
                } else if (setting.getProperties().contains(Setting.Property.NotCopyableOnResize)) {
                    continue;
                }
                // do not override settings that have already been set (for example, from the request)
                if (indexSettingsBuilder.keys().contains(key)) {
                    continue;
                }
                builder.copy(key, sourceMetadata.getSettings());
            }
        } else {
            final Predicate<String> sourceSettingsPredicate = (s) -> (s.startsWith("index.similarity.")
                || s.startsWith("index.analysis.")
                || s.startsWith("index.sort.")
                || s.equals(IndexSortConfig.INDEX_SORT_SETTING.getKey())
                || s.equals("index.soft_deletes.enabled")) && indexSettingsBuilder.keys().contains(s) == false;
            builder.put(sourceMetadata.getSettings().filter(sourceSettingsPredicate));
        }

        indexSettingsBuilder.put(IndexMetadata.SETTING_VERSION_CREATED, sourceMetadata.getCreationVersion())
            .put(builder.build())
            .put(IndexMetadata.SETTING_ROUTING_PARTITION_SIZE, sourceMetadata.getRoutingPartitionSize())
            .put(IndexMetadata.INDEX_RESIZE_SOURCE_NAME.getKey(), resizeSourceIndex.getName())
            .put(IndexMetadata.INDEX_RESIZE_SOURCE_UUID.getKey(), resizeSourceIndex.getUUID());
        if (sourceMetadata.getSettings().hasValue(IndexMetadata.SETTING_VERSION_COMPATIBILITY)) {
            indexSettingsBuilder.put(IndexMetadata.SETTING_VERSION_COMPATIBILITY, sourceMetadata.getCompatibilityVersion());
        }
    }

    /**
     * Returns a default number of routing shards based on the number of shards of the index. The default number of routing shards will
     * allow any index to be split at least once and at most 10 times by a factor of two. The closer the number or shards gets to 1024
     * the less default split operations are supported
     */
    public static int calculateNumRoutingShards(int numShards, IndexVersion indexVersionCreated) {
        if (indexVersionCreated.onOrAfter(IndexVersions.V_7_0_0)) {
            // only select this automatically for indices that are created on or after 7.0 this will prevent this new behaviour
            // until we have a fully upgraded cluster. Additionally it will make integrating testing easier since mixed clusters
            // will always have the behavior of the min node in the cluster.
            //
            // We use as a default number of routing shards the higher number that can be expressed
            // as {@code numShards * 2^x`} that is less than or equal to the maximum number of shards: 1024.
            int log2MaxNumShards = 10; // logBase2(1024)
            int log2NumShards = 32 - Integer.numberOfLeadingZeros(numShards - 1); // ceil(logBase2(numShards))
            int numSplits = log2MaxNumShards - log2NumShards;
            numSplits = Math.max(1, numSplits); // Ensure the index can be split at least once
            return numShards * 1 << numSplits;
        } else {
            return numShards;
        }
    }

    public static void validateTranslogRetentionSettings(Settings indexSettings) {
        if (IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(indexSettings).onOrAfter(IndexVersions.V_8_0_0)
            && (IndexSettings.INDEX_TRANSLOG_RETENTION_AGE_SETTING.exists(indexSettings)
                || IndexSettings.INDEX_TRANSLOG_RETENTION_SIZE_SETTING.exists(indexSettings))) {
            throw new IllegalArgumentException(
                "Translog retention settings [index.translog.retention.age] "
                    + "and [index.translog.retention.size] are no longer supported. Please do not specify values for these settings"
            );
        }
        if (IndexSettings.INDEX_SOFT_DELETES_SETTING.get(indexSettings)
            && (IndexSettings.INDEX_TRANSLOG_RETENTION_AGE_SETTING.exists(indexSettings)
                || IndexSettings.INDEX_TRANSLOG_RETENTION_SIZE_SETTING.exists(indexSettings))) {
            deprecationLogger.warn(
                DeprecationCategory.SETTINGS,
                "translog_retention",
                "Translog retention settings [index.translog.retention.age] and [index.translog.retention.size] are deprecated and "
                    + "effectively ignored. They will be removed in a future version."
            );
        }
    }

    /**
     * Rejects {@code index.slice.enabled} together with an {@code index.routing_partition_size} above 1: a partitioned index spreads
     * one routing value over several shards, but a slice must live on a single shard.
     * <p>
     * This runs where the settings of a new index or a template are chosen, not in the setting's validator, because that validator
     * also runs on every read of the setting and when existing index metadata is loaded. Indices created before this check may have
     * both settings; an index created from such an index (resize, restore) keeps them, so they are not rejected when
     * {@code existingIndexSettings} has them too, with the same routing partition size.
     *
     * @param indexSettings         the settings of the new index or of the template
     * @param existingIndexSettings the settings of the index the new one is created from (resize source or snapshot), or
     *                              {@code null} if there is none
     */
    public static void validateSliceRoutingPartitionSize(Settings indexSettings, @Nullable Settings existingIndexSettings) {
        if (hasSliceRoutingPartition(indexSettings)
            && (existingIndexSettings == null
                || hasSliceRoutingPartition(existingIndexSettings) == false
                || IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(
                    existingIndexSettings
                ) != IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(indexSettings))) {
            throw new IllegalArgumentException(
                Strings.format(
                    "The setting [%s] is not supported together with [%s=%d].",
                    IndexSettings.SLICE_ENABLED.getKey(),
                    IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.getKey(),
                    IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(indexSettings)
                )
            );
        }
    }

    private static boolean hasSliceRoutingPartition(Settings settings) {
        return IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(settings) > 1 && IndexSettings.SLICE_ENABLED.get(settings);
    }

    public static void validateStoreTypeSetting(Settings indexSettings) {
        final String storeType = IndexModule.INDEX_STORE_TYPE_SETTING.get(indexSettings);
        if (IndexModule.Type.SIMPLEFS.match(storeType)) {
            deprecationLogger.warn(
                DeprecationCategory.SETTINGS,
                "store_type_setting",
                "[simplefs] is deprecated and will be removed in 8.0. Use [niofs] or other file systems instead. "
                    + "Elasticsearch 7.15 or later uses [niofs] for the [simplefs] store type as it offers superior "
                    + "or equivalent performance to [simplefs]."
            );
        }
    }

    static ClusterBlocksTransformer createClusterBlocksTransformerForIndexCreation(Settings settings) {
        if (DiscoveryNode.isStateless(settings) == false) {
            return (clusterBlocks, projectId, indexMetadata) -> {};
        }
        logger.debug("applying refresh block on index creation");
        return (clusterBlocks, projectId, indexMetadata) -> {
            if (applyRefreshBlock(indexMetadata)) {
                // Applies the INDEX_REFRESH_BLOCK to the index. This block will remain in cluster state until an unpromotable shard is
                // started or a configurable delay is elapsed.
                logger.debug("applying refresh block to {}", indexMetadata.getIndex().getName());
                clusterBlocks.addIndexBlock(projectId, indexMetadata.getIndex().getName(), IndexMetadata.INDEX_REFRESH_BLOCK);
            }
        };
    }

    private static boolean applyRefreshBlock(IndexMetadata indexMetadata) {
        return (0 < indexMetadata.getNumberOfReplicas() // index has replicas or auto-expand replicas
            || indexMetadata.getAutoExpandReplicas().enabled() && indexMetadata.getAutoExpandReplicas().maxReplicas() > 0)
            && indexMetadata.getResizeSourceIndex() == null // index is not a split/shrink index
            && indexMetadata.getInSyncAllocationIds().values().stream().allMatch(Set::isEmpty); // index is a new index
    }

    private boolean assertHasRefreshBlock(IndexMetadata indexMetadata, ProjectState state) {
        var hasRefreshBlock = state.blocks()
            .hasIndexBlock(state.projectId(), indexMetadata.getIndex().getName(), IndexMetadata.INDEX_REFRESH_BLOCK);
        if (DiscoveryNode.isStateless(settings) == false || applyRefreshBlock(indexMetadata) == false) {
            assert hasRefreshBlock == false : indexMetadata.getIndex();
        } else {
            assert hasRefreshBlock : indexMetadata.getIndex();
        }
        return true;
    }
}
