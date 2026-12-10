/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.downsample;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.admin.indices.create.CreateIndexClusterStateUpdateRequest;
import org.elasticsearch.action.admin.indices.flush.FlushRequest;
import org.elasticsearch.action.admin.indices.mapping.get.GetMappingsRequest;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.master.AcknowledgedTransportMasterNodeAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateTaskListener;
import org.elasticsearch.cluster.SimpleBatchedExecutor;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata.DownsampleTaskStatus;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.RerouteBehavior;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.cluster.routing.allocation.allocator.AllocationActionListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterServiceTaskQueue;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.persistent.PersistentTaskParams;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.persistent.PersistentTasksService;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.aggregatemetric.mapper.AggregateMetricDoubleFieldMapper;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.XPackFeatures;
import org.elasticsearch.xpack.core.downsample.DownsampleShardPersistentTaskState;
import org.elasticsearch.xpack.core.downsample.DownsampleShardTask;
import org.elasticsearch.xpack.core.ilm.LifecycleSettings;
import org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl;

import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.action.admin.cluster.stats.MappingVisitor.FIELD_TYPE;
import static org.elasticsearch.action.admin.cluster.stats.MappingVisitor.PROPERTIES;
import static org.elasticsearch.action.admin.cluster.stats.MappingVisitor.visitPropertiesAndCopyMapping;
import static org.elasticsearch.index.mapper.TimeSeriesParams.TIME_SERIES_METRIC_PARAM;
import static org.elasticsearch.xpack.core.ilm.DownsampleAction.DOWNSAMPLED_INDEX_PREFIX;

/**
 * The master downsample action that coordinates
 *  -  creating the downsample index
 *  -  instantiating {@link org.elasticsearch.persistent.PersistentTasksExecutor} to start a persistent downsample task
 *  -  cleaning up state
 */
public class TransportDownsampleAction extends AcknowledgedTransportMasterNodeAction<DownsampleAction.Request> {

    private static final Logger logger = LogManager.getLogger(TransportDownsampleAction.class);

    private final Client client;
    private final IndicesService indicesService;
    private final MasterServiceTaskQueue<DownsampleClusterStateUpdateTask> taskQueue;
    private final MetadataCreateIndexService metadataCreateIndexService;
    private final FeatureService featureService;
    private final IndexScopedSettings indexScopedSettings;
    private final PersistentTasksService persistentTasksService;
    private final DownsampleMetrics downsampleMetrics;
    private final ProjectResolver projectResolver;
    private final SystemIndices systemIndices;
    private final Supplier<Long> nowSupplier;

    private static final Set<String> FORBIDDEN_SETTINGS = Set.of(
        IndexSettings.DEFAULT_PIPELINE.getKey(),
        IndexSettings.FINAL_PIPELINE.getKey(),
        IndexMetadata.INDEX_BLOCKS_WRITE_SETTING.getKey(),
        LifecycleSettings.LIFECYCLE_NAME_SETTING.getKey()
    );

    private static final Set<String> OVERRIDE_SETTINGS = Set.of(DataTier.TIER_PREFERENCE_SETTING.getKey());

    /**
     * This is the cluster state task executor for cluster state update actions.
     * Visible for testing
     */
    static final SimpleBatchedExecutor<DownsampleClusterStateUpdateTask, Void> STATE_UPDATE_TASK_EXECUTOR = new SimpleBatchedExecutor<>() {
        @Override
        public Tuple<ClusterState, Void> executeTask(DownsampleClusterStateUpdateTask task, ClusterState clusterState) throws Exception {
            return Tuple.tuple(task.execute(clusterState), null);
        }

        @Override
        public void taskSucceeded(DownsampleClusterStateUpdateTask task, Void unused) {
            task.listener.onResponse(AcknowledgedResponse.TRUE);
        }
    };

    @Inject
    public TransportDownsampleAction(
        Client client,
        IndicesService indicesService,
        ClusterService clusterService,
        TransportService transportService,
        FeatureService featureService,
        ThreadPool threadPool,
        MetadataCreateIndexService metadataCreateIndexService,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        IndexScopedSettings indexScopedSettings,
        PersistentTasksService persistentTasksService,
        DownsampleMetrics downsampleMetrics,
        SystemIndices systemIndices
    ) {
        this(
            new OriginSettingClient(client, ClientHelper.ROLLUP_ORIGIN),
            indicesService,
            clusterService,
            transportService,
            featureService,
            threadPool,
            metadataCreateIndexService,
            actionFilters,
            projectResolver,
            indexScopedSettings,
            persistentTasksService,
            downsampleMetrics,
            systemIndices,
            clusterService.createTaskQueue("downsample", Priority.URGENT, STATE_UPDATE_TASK_EXECUTOR),
            () -> client.threadPool().relativeTimeInMillis()
        );
    }

    // For testing
    TransportDownsampleAction(
        Client client,
        IndicesService indicesService,
        ClusterService clusterService,
        TransportService transportService,
        FeatureService featureService,
        ThreadPool threadPool,
        MetadataCreateIndexService metadataCreateIndexService,
        ActionFilters actionFilters,
        ProjectResolver projectResolver,
        IndexScopedSettings indexScopedSettings,
        PersistentTasksService persistentTasksService,
        DownsampleMetrics downsampleMetrics,
        SystemIndices systemIndices,
        MasterServiceTaskQueue<DownsampleClusterStateUpdateTask> taskQueue,
        Supplier<Long> nowSupplier
    ) {
        super(
            DownsampleAction.NAME,
            transportService,
            clusterService,
            threadPool,
            actionFilters,
            DownsampleAction.Request::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.client = client;
        this.indicesService = indicesService;
        this.metadataCreateIndexService = metadataCreateIndexService;
        this.featureService = featureService;
        this.projectResolver = projectResolver;
        this.indexScopedSettings = indexScopedSettings;
        this.taskQueue = taskQueue;
        this.persistentTasksService = persistentTasksService;
        this.downsampleMetrics = downsampleMetrics;
        this.systemIndices = systemIndices;
        this.nowSupplier = nowSupplier;
    }

    private void recordSuccessMetrics(long startTime) {
        recordOperation(startTime, DownsampleMetrics.ActionStatus.SUCCESS);
    }

    private void recordFailureMetrics(long startTime) {
        recordOperation(startTime, DownsampleMetrics.ActionStatus.FAILED);
    }

    private void recordInvalidConfigurationMetrics(long startTime) {
        recordOperation(startTime, DownsampleMetrics.ActionStatus.INVALID_CONFIGURATION);
    }

    private void recordOperation(long startTime, DownsampleMetrics.ActionStatus status) {
        downsampleMetrics.recordOperation(TimeValue.timeValueMillis(nowSupplier.get() - startTime).getMillis(), status);
    }

    @Override
    protected void masterOperation(
        Task task,
        DownsampleAction.Request request,
        ClusterState state,
        ActionListener<AcknowledgedResponse> listener
    ) {
        logger.debug(
            "Starting downsampling [{}] with [{}] interval",
            request.getSourceIndex(),
            request.getDownsampleConfig().getFixedInterval()
        );
        long startTime = nowSupplier.get();
        String sourceIndexName = request.getSourceIndex();
        IndexNameExpressionResolver.assertExpressionHasNullOrDataSelector(sourceIndexName);
        IndexNameExpressionResolver.assertExpressionHasNullOrDataSelector(request.getTargetIndex());
        // The target index is created without going through the create index API, which is what protects the names of system indices
        // and system data streams. So we validate it here.
        if (systemIndices.isSystemName(request.getTargetIndex())) {
            recordInvalidConfigurationMetrics(startTime);
            listener.onFailure(
                new IllegalArgumentException(
                    "Downsampling into ["
                        + request.getTargetIndex()
                        + "] is not allowed, because the name is reserved for system indices and system data streams."
                        + " Choose a different target name."
                )
            );
            return;
        }
        final IndicesAccessControl indicesAccessControl = AuthorizationServiceField.INDICES_PERMISSIONS_VALUE.get(
            threadPool.getThreadContext()
        );
        if (indicesAccessControl != null) {
            final IndicesAccessControl.IndexAccessControl indexPermissions = indicesAccessControl.getIndexPermissions(sourceIndexName);
            if (indexPermissions != null) {
                boolean hasDocumentLevelPermissions = indexPermissions.getDocumentPermissions().hasDocumentLevelPermissions();
                boolean hasFieldLevelSecurity = indexPermissions.getFieldPermissions().hasFieldLevelSecurity();
                if (hasDocumentLevelPermissions || hasFieldLevelSecurity) {
                    recordInvalidConfigurationMetrics(startTime);
                    listener.onFailure(
                        new ElasticsearchException(
                            "Rollup forbidden for index [" + sourceIndexName + "] with document level or field level security settings."
                        )
                    );
                    return;
                }
            }
        }
        final ProjectMetadata projectMetadata = projectResolver.getProjectMetadata(state);
        // Assert source index exists
        IndexMetadata sourceIndexMetadata = projectMetadata.index(sourceIndexName);
        if (sourceIndexMetadata == null) {
            recordInvalidConfigurationMetrics(startTime);
            listener.onFailure(new IndexNotFoundException(sourceIndexName));
            return;
        }

        // Assert source index is a time_series index
        if (IndexSettings.MODE.get(sourceIndexMetadata.getSettings()).isTsdb() == false) {
            recordInvalidConfigurationMetrics(startTime);
            listener.onFailure(
                new ElasticsearchException(
                    "Rollup requires setting ["
                        + IndexSettings.MODE.getKey()
                        + "="
                        + IndexMode.TIME_SERIES
                        + "] for index ["
                        + sourceIndexName
                        + "]"
                )
            );
            return;
        }

        // Assert source index is read-only
        if (state.blocks().indexBlocked(projectMetadata.id(), ClusterBlockLevel.WRITE, sourceIndexName) == false) {
            recordInvalidConfigurationMetrics(startTime);
            listener.onFailure(
                new ElasticsearchException(
                    "Downsample requires setting [" + IndexMetadata.SETTING_BLOCKS_WRITE + " = true] for index [" + sourceIndexName + "]"
                )
            );
            return;
        }

        final TaskId parentTask = new TaskId(clusterService.localNode().getId(), task.getId());
        // Short circuit if target index has been downsampled:
        final String downsampleIndexName = request.getTargetIndex();
        if (canShortCircuit(
            sourceIndexMetadata.getIndex(),
            request.getDownsampleConfig(),
            downsampleIndexName,
            parentTask,
            request.getWaitTimeout(),
            startTime,
            projectMetadata,
            listener
        )) {
            logger.info("Skipping downsampling, because a previous execution already completed downsampling or it cannot be resumed");
            return;
        }
        try {
            MetadataCreateIndexService.validateIndexName(downsampleIndexName, projectMetadata, state.routingTable(projectMetadata.id()));
        } catch (ResourceAlreadyExistsException e) {
            // ignore index already exists
        }

        // Downsample will perform the following tasks:
        // 1. Extract source index mappings
        // 2. Extract downsample config from index mappings
        // 3. Create the downsample index
        // 4. Run downsample indexer
        // 5. Make downsample index read-only and set replicas
        // 6. Refresh downsample index
        // 7. Mark downsample index as "completed successfully"
        // 8. Flush the downsample index to disk
        // At any point if there is an issue, delete the downsample index

        // 1. Extract source index mappings
        final GetMappingsRequest getMappingsRequest = new GetMappingsRequest(request.masterNodeTimeout()).indices(sourceIndexName);
        getMappingsRequest.setParentTask(parentTask);
        client.admin().indices().getMappings(getMappingsRequest, listener.delegateFailureAndWrap((delegate, getMappingsResponse) -> {
            final Map<String, Object> sourceIndexMappings = getMappingsResponse.mappings()
                .entrySet()
                .stream()
                .filter(entry -> sourceIndexName.equals(entry.getKey()))
                .findFirst()
                .map(mappingMetadata -> mappingMetadata.getValue().sourceAsMap())
                .orElseThrow(() -> new IllegalArgumentException("No mapping found for downsample source index [" + sourceIndexName + "]"));

            // 2. Extract downsample config from index mappings
            final TimeSeriesFields timeSeriesFields;
            try (MapperService mapperService = indicesService.createIndexMapperServiceForValidation(sourceIndexMetadata)) {
                final CompressedXContent sourceIndexCompressedXContent = new CompressedXContent(sourceIndexMappings);
                mapperService.merge(
                    MapperService.SINGLE_MAPPING_NAME,
                    sourceIndexCompressedXContent,
                    MapperService.MergeReason.INDEX_TEMPLATE
                );

                // Validate downsampling interval
                validateDownsamplingConfiguration(mapperService, request.getDownsampleConfig(), sourceIndexMetadata);

                timeSeriesFields = new TimeSeriesFields.Collector(mapperService, request.getDownsampleConfig().getTimestampField()).collect(
                    sourceIndexMappings
                );
            }

            ActionRequestValidationException validationException = new ActionRequestValidationException();
            if (timeSeriesFields.dimensionFields().length == 0) {
                validationException.addValidationError("Index [" + sourceIndexName + "] does not contain any dimension fields");
            }

            if (validationException.validationErrors().isEmpty() == false) {
                recordInvalidConfigurationMetrics(startTime);
                delegate.onFailure(validationException);
                return;
            }

            final String mapping;
            try {
                boolean isDefaultMetricDeprecated = featureService.clusterHasFeature(
                    state,
                    XPackFeatures.AGGREGATE_METRIC_DOUBLE_DEPRECATED_DEFAULT_METRIC
                );
                mapping = createDownsampleIndexMapping(request.getDownsampleConfig(), sourceIndexMappings, isDefaultMetricDeprecated);
            } catch (IOException e) {
                recordFailureMetrics(startTime);
                delegate.onFailure(e);
                return;
            }

            /*
             * When creating the downsample index, we copy the index.number_of_shards from source index.
             * We set minNumReplicas to 0 if running in stateful mode, to avoid replicating the index being built.
             * If running in stateless mode, we set minNumReplicas to 1. This is because in stateless deployments, indices without replicas
             * are not readable, and that would break our persistent task recovery mechanism which relies on reading the latest written
             * tsid into the downsampling target index. Not having replicas in stateless would result in downsampling persistent tasks to
             * always start from scratch.
             * Also, we set the index.refresh_interval to -1.
             * We will set the correct number of replicas and refresh the index later.
             *
             * We should note that there is a risk of losing a node during the downsample process. In this
             * case downsample will fail.
             */
            int minNumReplicas = DiscoveryNode.isStateless(clusterService.getSettings()) ? 1 : 0;

            // 3. Create downsample index
            createDownsampleIndex(
                projectMetadata.id(),
                downsampleIndexName,
                minNumReplicas,
                sourceIndexMetadata,
                mapping,
                request,
                ActionListener.wrap(createIndexResp -> {
                    if (createIndexResp.isAcknowledged()) {
                        performShardDownsampling(
                            projectMetadata.id(),
                            request,
                            delegate,
                            minNumReplicas,
                            sourceIndexMetadata,
                            downsampleIndexName,
                            parentTask,
                            startTime,
                            timeSeriesFields.metricFields(),
                            timeSeriesFields.labelFields(),
                            timeSeriesFields.dimensionFields(),
                            timeSeriesFields.multiFieldSources()
                        );
                    } else {
                        recordFailureMetrics(startTime);
                        delegate.onFailure(new ElasticsearchException("Failed to create downsample index [" + downsampleIndexName + "]"));
                    }
                }, e -> {
                    if (e instanceof ResourceAlreadyExistsException) {
                        if (canShortCircuit(
                            sourceIndexMetadata.getIndex(),
                            request.getDownsampleConfig(),
                            request.getTargetIndex(),
                            parentTask,
                            request.getWaitTimeout(),
                            startTime,
                            clusterService.state().metadata().getProject(projectMetadata.id()),
                            listener
                        )) {
                            logger.info(
                                "Downsample tasks are not created, because a previous execution already completed or cannot be resumed"
                            );
                            return;
                        }
                        performShardDownsampling(
                            projectMetadata.id(),
                            request,
                            delegate,
                            minNumReplicas,
                            sourceIndexMetadata,
                            downsampleIndexName,
                            parentTask,
                            startTime,
                            timeSeriesFields.metricFields(),
                            timeSeriesFields.labelFields(),
                            timeSeriesFields.dimensionFields(),
                            timeSeriesFields.multiFieldSources()
                        );
                    } else {
                        recordFailureMetrics(startTime);
                        delegate.onFailure(e);
                    }
                })
            );
        }));
    }

    /**
     * Short-circuit when another downsample api invocation already completed successfully or cannot be resumed.
     */
    private boolean canShortCircuit(
        Index sourceIndex,
        DownsampleConfig config,
        String targetIndexName,
        TaskId parentTask,
        TimeValue waitTimeout,
        long startTime,
        ProjectMetadata projectMetadata,
        ActionListener<AcknowledgedResponse> listener
    ) {
        IndexMetadata targetIndexMetadata = projectMetadata.index(targetIndexName);
        if (targetIndexMetadata == null) {
            return false;
        }

        var downsampleStatus = IndexMetadata.INDEX_DOWNSAMPLE_STATUS.get(targetIndexMetadata.getSettings());
        if (downsampleStatus == DownsampleTaskStatus.UNKNOWN) {
            // This isn't a downsample index, so fail:
            listener.onFailure(new ResourceAlreadyExistsException(targetIndexMetadata.getIndex()));
            return true;
        }
        final String recordedSourceName = targetIndexMetadata.getSettings().get(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY);
        final String recordedSourceUuid = targetIndexMetadata.getSettings().get(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY);
        final Index recordedSourceIndex = recordedSourceName == null || recordedSourceUuid == null
            ? null
            : new Index(recordedSourceName, recordedSourceUuid);
        if (recordedSourceIndex != null && sourceIndex.equals(recordedSourceIndex) == false) {
            listener.onFailure(
                new ResourceAlreadyExistsException(
                    "The target index [{}] belongs to a different source {}. Choose a different target name, if this is not triggered by"
                        + " a lifecycle, or delete the existing target index before retrying downsampling {}.",
                    targetIndexName,
                    recordedSourceIndex,
                    sourceIndex
                )
            );
            return true;
        }
        // A target can only be reused by a request that has the same configuration it was created with.
        final String recordedInterval = targetIndexMetadata.getSettings().get(IndexMetadata.INDEX_DOWNSAMPLE_INTERVAL_KEY);
        final DownsampleConfig.SamplingMethod recordedMethod = DownsampleConfig.SamplingMethod.fromIndexMetadata(targetIndexMetadata);
        if ((recordedInterval != null && recordedInterval.equals(config.getInterval().toString()) == false)
            || (recordedMethod != null && recordedMethod != config.getSamplingMethodOrDefault())) {
            listener.onFailure(
                new ResourceAlreadyExistsException(
                    "The target index [{}] was created with interval and sampling method [{}, {}], which differs from the current request"
                        + " [{}, {}]. Retry with the original configuration, or delete the existing target"
                        + " index before retrying downsampling.",
                    targetIndexName,
                    recordedInterval,
                    recordedMethod,
                    config.getInterval(),
                    config.getSamplingMethodOrDefault()
                )
            );
            return true;
        }
        if (downsampleStatus == DownsampleTaskStatus.SUCCESS) {
            listener.onResponse(AcknowledgedResponse.TRUE);
            return true;
        }
        // In case the write block has been set on the target index means that the shard level downsampling itself was successful,
        // but the previous invocation failed later performing settings update, refresh or force merge.
        // The write block is used a signal to resume from the refresh part of the downsample api invocation.
        if (targetIndexMetadata.getSettings().get(IndexMetadata.SETTING_BLOCKS_WRITE) != null) {
            var refreshRequest = new RefreshRequest(targetIndexMetadata.getIndex().getName());
            refreshRequest.setParentTask(parentTask);
            client.admin()
                .indices()
                .refresh(
                    refreshRequest,
                    new RefreshDownsampleIndexActionListener(
                        projectMetadata.id(),
                        listener,
                        parentTask,
                        targetIndexMetadata.getIndex().getName(),
                        waitTimeout,
                        startTime
                    )
                );
            return true;
        }
        return false;
    }

    // 3. downsample index created or already exist (in case of retry). Run downsample indexer persistent task on each shard.
    private void performShardDownsampling(
        final ProjectId projectId,
        DownsampleAction.Request request,
        ActionListener<AcknowledgedResponse> shardsListener,
        int minNumReplicas,
        IndexMetadata sourceIndexMetadata,
        String downsampleIndexName,
        TaskId parentTask,
        long startTime,
        String[] metricFields,
        String[] labelFields,
        String[] dimensionFields,
        Map<String, String> multiFieldSources
    ) {
        // Each shard reports its failure independently, for example when the master node shuts down every shard fails to wait
        // for its persistent task. The listener must only be completed once, so only the first failure is reported.
        final ActionListener<AcknowledgedResponse> listener = ActionListener.notifyOnce(shardsListener);
        final int numberOfShards = sourceIndexMetadata.getNumberOfShards();
        final Index sourceIndex = sourceIndexMetadata.getIndex();
        // NOTE: before we set the number of replicas to 0, as a result here we are
        // only dealing with primary shards.
        final AtomicInteger countDown = new AtomicInteger(numberOfShards);
        final AtomicBoolean errorReported = new AtomicBoolean(false);
        final Consumer<ShardId> onShardCompleted = shardId -> {
            logger.info("Downsampling completed for shard [{}]", shardId);
            if (countDown.decrementAndGet() == 0) {
                logger.info("All downsampling tasks completed [{}]", numberOfShards);
                updateTargetIndexSettingStep(
                    projectId,
                    request,
                    listener,
                    minNumReplicas,
                    sourceIndexMetadata,
                    downsampleIndexName,
                    parentTask,
                    startTime
                );
            }
        };
        final IndexMetadata targetIndexMetadata = clusterService.state().metadata().getProject(projectId).index(downsampleIndexName);
        // The persistent task of a shard is removed when it completes, so the shards that completed during a previous request are only
        // known from the record in the target index metadata. They must not be downsampled again.
        final Set<Integer> completedShards = targetIndexMetadata == null
            ? Set.of()
            : DownsampleCompletedShards.completedShards(targetIndexMetadata);
        for (int shardNum = 0; shardNum < numberOfShards; shardNum++) {
            final ShardId shardId = new ShardId(sourceIndex, shardNum);
            if (completedShards.contains(shardNum)) {
                logger.info("Skipping shard [{}], it already completed downsampling into [{}]", shardId, downsampleIndexName);
                onShardCompleted.accept(shardId);
                continue;
            }
            final String persistentTaskId = createPersistentTaskId(
                downsampleIndexName,
                shardId,
                request.getDownsampleConfig().getInterval()
            );
            final DownsampleShardTaskParams params = createPersistentTaskParams(
                request.getDownsampleConfig(),
                sourceIndexMetadata,
                downsampleIndexName,
                metricFields,
                labelFields,
                dimensionFields,
                multiFieldSources,
                shardId
            );
            Predicate<PersistentTasksCustomMetadata.PersistentTask<?>> predicate = runningTask -> {
                if (runningTask == null) {
                    // NOTE: don't need to wait if the persistent task completed and was removed
                    return true;
                }
                DownsampleShardPersistentTaskState runningPersistentTaskState = (DownsampleShardPersistentTaskState) runningTask.getState();
                return runningPersistentTaskState != null && runningPersistentTaskState.done();
            };
            var taskListener = new PersistentTasksService.WaitForPersistentTaskListener<>() {

                @Override
                public void onResponse(PersistentTasksCustomMetadata.PersistentTask<PersistentTaskParams> persistentTask) {
                    if (persistentTask != null) {
                        var runningPersistentTaskState = (DownsampleShardPersistentTaskState) persistentTask.getState();
                        if (runningPersistentTaskState != null) {
                            if (runningPersistentTaskState.failed()) {
                                onFailure(new ElasticsearchException("downsample task [" + persistentTaskId + "] failed"));
                                return;
                            } else if (runningPersistentTaskState.cancelled()) {
                                onFailure(new ElasticsearchException("downsample task [" + persistentTaskId + "] cancelled"));
                                return;
                            }
                        }
                    }

                    onShardCompleted.accept(params.shardId());
                }

                @Override
                public void onFailure(Exception e) {
                    logger.error("error while waiting for downsampling persistent task", e);
                    if (errorReported.getAndSet(true) == false) {
                        recordFailureMetrics(startTime);
                    }
                    listener.onFailure(e);
                }
            };
            persistentTasksService.sendStartRequest(
                persistentTaskId,
                DownsampleShardTask.TASK_NAME,
                params,
                TimeValue.THIRTY_SECONDS /* TODO should this be configurable? longer by default? infinite? */,
                ActionListener.wrap(
                    startedTask -> persistentTasksService.waitForPersistentTaskCondition(
                        projectId,
                        startedTask.getId(),
                        predicate,
                        request.getWaitTimeout(),
                        taskListener
                    ),
                    e -> {
                        if (e instanceof ResourceAlreadyExistsException) {
                            logger.info("Task [" + persistentTaskId + "] already exists. Waiting.");
                            persistentTasksService.waitForPersistentTaskCondition(
                                projectId,
                                persistentTaskId,
                                predicate,
                                request.getWaitTimeout(),
                                taskListener
                            );
                        } else {
                            listener.onFailure(new ElasticsearchException("Task [" + persistentTaskId + "] failed starting", e));
                        }
                    }
                )
            );
        }
    }

    // 4. Make downsample index read-only and set the correct number of replicas
    private void updateTargetIndexSettingStep(
        ProjectId projectId,
        final DownsampleAction.Request request,
        final ActionListener<AcknowledgedResponse> listener,
        int minNumReplicas,
        final IndexMetadata sourceIndexMetadata,
        final String downsampleIndexName,
        final TaskId parentTask,
        final long startTime
    ) {
        // 4. Make downsample index read-only and set the correct number of replicas
        final Settings.Builder settings = Settings.builder().put(IndexMetadata.SETTING_BLOCKS_WRITE, true);
        // Number of replicas had been previously set to 0 to speed up index population
        if (sourceIndexMetadata.getNumberOfReplicas() > 0 && minNumReplicas == 0) {
            settings.put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, sourceIndexMetadata.getNumberOfReplicas());
        }
        // Setting index.hidden has been initially set to true. We revert this to the value of the
        // source index
        if (sourceIndexMetadata.isHidden() == false) {
            if (sourceIndexMetadata.getSettings().keySet().contains(IndexMetadata.SETTING_INDEX_HIDDEN)) {
                settings.put(IndexMetadata.SETTING_INDEX_HIDDEN, false);
            } else {
                settings.putNull(IndexMetadata.SETTING_INDEX_HIDDEN);
            }
        }
        UpdateSettingsRequest updateSettingsReq = new UpdateSettingsRequest(settings.build(), downsampleIndexName);
        updateSettingsReq.setParentTask(parentTask);
        client.admin()
            .indices()
            .updateSettings(
                updateSettingsReq,
                new UpdateDownsampleIndexSettingsActionListener(
                    projectId,
                    listener,
                    parentTask,
                    downsampleIndexName,
                    request.getWaitTimeout(),
                    startTime
                )
            );
    }

    private static DownsampleShardTaskParams createPersistentTaskParams(
        final DownsampleConfig downsampleConfig,
        final IndexMetadata sourceIndexMetadata,
        final String targetIndexName,
        final String[] metricFields,
        final String[] labelFields,
        final String[] dimensionFields,
        final Map<String, String> multiFieldSources,
        final ShardId shardId
    ) {
        return new DownsampleShardTaskParams(
            downsampleConfig,
            targetIndexName,
            parseTimestamp(sourceIndexMetadata, IndexSettings.TIME_SERIES_START_TIME),
            parseTimestamp(sourceIndexMetadata, IndexSettings.TIME_SERIES_END_TIME),
            shardId,
            metricFields,
            labelFields,
            dimensionFields,
            multiFieldSources
        );
    }

    private static long parseTimestamp(final IndexMetadata sourceIndexMetadata, final Setting<Instant> timestampSetting) {
        return OffsetDateTime.parse(sourceIndexMetadata.getSettings().get(timestampSetting.getKey()), DateTimeFormatter.ISO_DATE_TIME)
            .toInstant()
            .toEpochMilli();
    }

    private static String createPersistentTaskId(final String targetIndex, final ShardId shardId, final DateHistogramInterval interval) {
        return DOWNSAMPLED_INDEX_PREFIX + targetIndex + "-" + shardId.id() + "-" + interval;
    }

    @Override
    protected ClusterBlockException checkBlock(DownsampleAction.Request request, ClusterState state) {
        return state.blocks().globalBlockedException(ClusterBlockLevel.METADATA_WRITE);
    }

    /**
     * This method creates the mapping for the downsample index, based on the
     * mapping (dimensions and metrics) from the source index, as well as the
     * downsample configuration.
     *
     * @param config the downsample configuration
     * @param sourceIndexMappings a map with the source index mapping
     * @return the mapping of the downsample index
     */
    public static String createDownsampleIndexMapping(
        final DownsampleConfig config,
        final Map<String, Object> sourceIndexMappings,
        boolean isDefaultMetricDeprecated
    ) throws IOException {

        final String timestampField = config.getTimestampField();
        final String dateIntervalType = config.getIntervalType();
        final String dateInterval = config.getInterval().toString();
        final String timezone = config.getTimeZone();
        Map<String, Object> downsampledMapping = new HashMap<>();
        // Copy top-level configuration, for example, runtime fields, dynamic templates etc
        for (Map.Entry<String, Object> entry : sourceIndexMappings.entrySet()) {
            if (entry.getKey().equals(PROPERTIES) == false) {
                downsampledMapping.put(entry.getKey(), entry.getValue());
            }
        }
        visitPropertiesAndCopyMapping(sourceIndexMappings, downsampledMapping, (fieldName, sourceMapping, updatedMapping) -> {
            if (timestampField.equals(fieldName)) {
                updateTimestampField(sourceMapping, updatedMapping, dateIntervalType, dateInterval, timezone);
            } else if (TimeSeriesFields.isTimeSeriesMetric(sourceMapping)) {
                processMetricField(sourceMapping, updatedMapping, config.getSamplingMethodOrDefault(), isDefaultMetricDeprecated);
            } else {
                copyMapping(sourceMapping, updatedMapping);
            }
        });
        return new CompressedXContent(downsampledMapping).uncompressed().utf8ToString();
    }

    /**
     * Adds metric mapping overwrites. When downsampling certain metrics change their mapping type. For example,
     * when we are using the aggregate sampling method, the mapping of a gauge metric becomes an aggregate_metric_double.
     */
    private static void processMetricField(
        Map<String, ?> sourceMapping,
        Map<String, Object> updatedMapping,
        DownsampleConfig.SamplingMethod samplingMethod,
        boolean isDefaultMetricDeprecated
    ) {
        final TimeSeriesParams.MetricType metricType = TimeSeriesParams.MetricType.fromString(
            sourceMapping.get(TIME_SERIES_METRIC_PARAM).toString()
        );
        if (samplingMethod == DownsampleConfig.SamplingMethod.AGGREGATE
            && metricType == TimeSeriesParams.MetricType.GAUGE
            && AggregateMetricDoubleFieldMapper.CONTENT_TYPE.equals(sourceMapping.get(FIELD_TYPE)) == false) {
            var supportedMetrics = getSupportedMetrics(metricType, sourceMapping);

            updatedMapping.put(TIME_SERIES_METRIC_PARAM, metricType.toString());
            updatedMapping.put(FIELD_TYPE, AggregateMetricDoubleFieldMapper.CONTENT_TYPE);
            updatedMapping.put(AggregateMetricDoubleFieldMapper.Names.METRICS, supportedMetrics.supportedMetrics);
            if (isDefaultMetricDeprecated == false) {
                updatedMapping.put(AggregateMetricDoubleFieldMapper.Names.DEFAULT_METRIC, supportedMetrics.defaultMetric);
            }
        } else {
            copyMapping(sourceMapping, updatedMapping);
        }
    }

    private static void copyMapping(Map<String, ?> sourceMapping, Map<String, Object> updatedMapping) {
        for (String f : sourceMapping.keySet()) {
            if (f.equals(PROPERTIES) == false) {
                updatedMapping.put(f, sourceMapping.get(f));
            }
        }
    }

    private static void updateTimestampField(
        Map<String, ?> sourceMapping,
        Map<String, Object> updatedMapping,
        String dateIntervalType,
        String dateInterval,
        String timezone
    ) {
        final String timestampType = String.valueOf(sourceMapping.get(FIELD_TYPE));
        updatedMapping.put(FIELD_TYPE, timestampType != null ? timestampType : DateFieldMapper.CONTENT_TYPE);
        if (sourceMapping.get("format") != null) {
            updatedMapping.put("format", sourceMapping.get("format"));
        }
        if (sourceMapping.get("ignore_malformed") != null) {
            updatedMapping.put("ignore_malformed", sourceMapping.get("ignore_malformed"));
        }
        updatedMapping.put("meta", Map.of(dateIntervalType, dateInterval, DownsampleConfig.TIME_ZONE, timezone));
    }

    // public for testing
    public record AggregateMetricDoubleFieldSupportedMetrics(String defaultMetric, List<String> supportedMetrics) {}

    // public for testing
    public static AggregateMetricDoubleFieldSupportedMetrics getSupportedMetrics(
        final TimeSeriesParams.MetricType metricType,
        final Map<String, ?> fieldProperties
    ) {
        boolean sourceIsAggregate = fieldProperties.get("type").equals(AggregateMetricDoubleFieldMapper.CONTENT_TYPE);
        List<String> supportedAggs = List.of(metricType.supportedAggs());

        if (sourceIsAggregate) {
            @SuppressWarnings("unchecked")
            List<String> currentAggs = (List<String>) fieldProperties.get(AggregateMetricDoubleFieldMapper.Names.METRICS);
            supportedAggs = supportedAggs.stream().filter(currentAggs::contains).toList();
        }

        assert supportedAggs.size() > 0;

        String defaultMetric = "max";
        if (supportedAggs.contains(defaultMetric) == false) {
            defaultMetric = supportedAggs.get(0);
        }
        if (sourceIsAggregate) {
            defaultMetric = Objects.requireNonNullElse(
                (String) fieldProperties.get(AggregateMetricDoubleFieldMapper.Names.DEFAULT_METRIC),
                defaultMetric
            );
        }

        return new AggregateMetricDoubleFieldSupportedMetrics(defaultMetric, supportedAggs);
    }

    private static void validateDownsamplingConfiguration(
        MapperService mapperService,
        DownsampleConfig config,
        IndexMetadata sourceIndexMetadata
    ) {
        MappedFieldType timestampFieldType = mapperService.fieldType(config.getTimestampField());
        assert timestampFieldType != null : "Cannot find timestamp field [" + config.getTimestampField() + "] in the mapping";
        ActionRequestValidationException e = new ActionRequestValidationException();

        Map<String, String> meta = timestampFieldType.meta();
        if (meta.isEmpty() == false) {
            String sourceInterval = meta.get(config.getIntervalType());
            if (sourceInterval != null) {
                try {
                    DownsampleConfig.validateSourceAndTargetIntervals(new DateHistogramInterval(sourceInterval), config.getFixedInterval());
                } catch (IllegalArgumentException exception) {
                    e.addValidationError("Source index is a downsampled index. " + exception.getMessage());
                }
                DownsampleConfig.SamplingMethod sourceSamplingMethod = DownsampleConfig.SamplingMethod.fromIndexMetadata(
                    sourceIndexMetadata
                );
                if (Objects.equals(sourceSamplingMethod, config.getSamplingMethodOrDefault()) == false) {
                    e.addValidationError(
                        "Source index is a downsampled index. Downsampling method ["
                            + config.getSamplingMethodOrDefault()
                            + "] is not compatible with the source index downsampling method ["
                            + sourceSamplingMethod
                            + "]."
                    );
                }
            }

            // Validate that timezones match
            String sourceTimezone = meta.get(DownsampleConfig.TIME_ZONE);
            if (sourceTimezone != null && sourceTimezone.equals(config.getTimeZone()) == false) {
                e.addValidationError(
                    "Source index is a downsampled index. Downsampling timezone ["
                        + config.getTimeZone()
                        + "] cannot be different than the source index timezone ["
                        + sourceTimezone
                        + "]."
                );
            }

            if (e.validationErrors().isEmpty() == false) {
                throw e;
            }
        }
    }

    /**
     * Copy index settings from the source index to the downsample index. Settings that
     * have already been set in the downsample index will not be overridden.
     */
    static IndexMetadata.Builder copyIndexMetadata(
        final IndexMetadata sourceIndexMetadata,
        final IndexMetadata downsampleIndexMetadata,
        final IndexScopedSettings indexScopedSettings
    ) {
        // Copy index settings from the source index, but do not override the settings
        // that already have been set in the downsample index
        final Settings.Builder targetSettings = Settings.builder().put(downsampleIndexMetadata.getSettings());
        for (final String key : sourceIndexMetadata.getSettings().keySet()) {
            final Setting<?> setting = indexScopedSettings.get(key);
            if (setting == null) {
                assert indexScopedSettings.isPrivateSetting(key) : "expected [" + key + "] to be private but it was not";
            } else if (setting.getProperties().contains(Setting.Property.NotCopyableOnResize)) {
                // we leverage the NotCopyableOnResize setting property for downsample, because
                // the same rules with resize apply
                continue;
            }
            // Do not copy index settings which are valid for the source index but not for the target index
            if (FORBIDDEN_SETTINGS.contains(key)) {
                continue;
            }

            if (OVERRIDE_SETTINGS.contains(key)) {
                targetSettings.put(key, sourceIndexMetadata.getSettings().get(key));
            }
            // Do not override settings that have already been set in the downsample index.
            if (targetSettings.keys().contains(key)) {
                continue;
            }

            targetSettings.copy(key, sourceIndexMetadata.getSettings());
        }

        /*
         * Add the origin index name and UUID to the downsample index metadata.
         * If the origin index is a downsample index, we will add the name and UUID
         * of the first index that we initially rolled up.
         */
        Index sourceIndex = sourceIndexMetadata.getIndex();
        if (IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_UUID.exists(sourceIndexMetadata.getSettings()) == false
            || IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_NAME.exists(sourceIndexMetadata.getSettings()) == false) {
            targetSettings.put(IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_NAME.getKey(), sourceIndex.getName())
                .put(IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_UUID.getKey(), sourceIndex.getUUID());
        }

        targetSettings.put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME_KEY, sourceIndex.getName());
        targetSettings.put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID_KEY, sourceIndex.getUUID());
        return IndexMetadata.builder(downsampleIndexMetadata).settings(targetSettings);
    }

    /**
     * Configure the dynamic templates to always map strings to the keyword field type.
     */
    private static void addDynamicTemplates(final XContentBuilder builder) throws IOException {
        builder.startArray("dynamic_templates")
            .startObject()
            .startObject("strings")
            .field("match_mapping_type", "string")
            .startObject("mapping")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject()
            .endArray();
    }

    private void createDownsampleIndex(
        ProjectId projectId,
        String downsampleIndexName,
        int minNumReplicas,
        IndexMetadata sourceIndexMetadata,
        String mapping,
        DownsampleAction.Request request,
        ActionListener<AcknowledgedResponse> listener
    ) {
        var downsampleInterval = request.getDownsampleConfig().getInterval().toString();
        Settings.Builder builder = Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_HIDDEN, true)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, sourceIndexMetadata.getNumberOfShards())
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, minNumReplicas)
            .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), "-1")
            .put(IndexMetadata.INDEX_DOWNSAMPLE_STATUS.getKey(), DownsampleTaskStatus.STARTED)
            .put(IndexMetadata.INDEX_DOWNSAMPLE_INTERVAL.getKey(), downsampleInterval)
            .put(IndexMetadata.INDEX_DOWNSAMPLE_METHOD.getKey(), request.getDownsampleConfig().getSamplingMethodOrDefault().toString())
            .put(IndexSettings.MODE.getKey(), sourceIndexMetadata.getIndexMode())
            .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), sourceIndexMetadata.getRoutingPaths())
            .put(
                IndexSettings.TIME_SERIES_START_TIME.getKey(),
                sourceIndexMetadata.getSettings().get(IndexSettings.TIME_SERIES_START_TIME.getKey())
            )
            .put(
                IndexSettings.TIME_SERIES_END_TIME.getKey(),
                sourceIndexMetadata.getSettings().get(IndexSettings.TIME_SERIES_END_TIME.getKey())
            );
        if (sourceIndexMetadata.getTimeSeriesDimensions().isEmpty() == false) {
            builder.putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), sourceIndexMetadata.getTimeSeriesDimensions());
        }
        if (sourceIndexMetadata.getSettings().hasValue(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey())) {
            builder.put(
                MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(),
                sourceIndexMetadata.getSettings().get(MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey())
            );
        }
        if (sourceIndexMetadata.getSettings().hasValue(FieldMapper.IGNORE_MALFORMED_SETTING.getKey())) {
            builder.put(
                FieldMapper.IGNORE_MALFORMED_SETTING.getKey(),
                sourceIndexMetadata.getSettings().get(FieldMapper.IGNORE_MALFORMED_SETTING.getKey())
            );
        }

        CreateIndexClusterStateUpdateRequest createIndexClusterStateUpdateRequest = new CreateIndexClusterStateUpdateRequest(
            "downsample",
            projectId,
            downsampleIndexName,
            downsampleIndexName
        ).settings(builder.build()).settingsSystemProvided(true).mappings(mapping).waitForActiveShards(ActiveShardCount.ONE);
        var delegate = new AllocationActionListener<>(listener, threadPool.getThreadContext());
        taskQueue.submitTask("create-downsample-index [" + downsampleIndexName + "]", new DownsampleClusterStateUpdateTask(listener) {
            @Override
            public ClusterState execute(ClusterState currentState) throws Exception {
                logger.debug("Creating downsample index [{}]", downsampleIndexName);
                return metadataCreateIndexService.applyCreateIndexRequest(
                    currentState,
                    createIndexClusterStateUpdateRequest,
                    true,
                    // Copy index metadata from source index to downsample index
                    (builder, indexMetadata) -> builder.put(copyIndexMetadata(sourceIndexMetadata, indexMetadata, indexScopedSettings)),
                    RerouteBehavior.PERFORM_REROUTE,
                    delegate.reroute()
                );
            }
        }, request.masterNodeTimeout());
    }

    /**
     * A specialized cluster state update task that always takes a listener handling an
     * AcknowledgedResponse, as all template actions have simple acknowledged yes/no responses.
     */
    abstract static class DownsampleClusterStateUpdateTask implements ClusterStateTaskListener {
        final ActionListener<AcknowledgedResponse> listener;

        DownsampleClusterStateUpdateTask(ActionListener<AcknowledgedResponse> listener) {
            this.listener = listener;
        }

        public abstract ClusterState execute(ClusterState currentState) throws Exception;

        @Override
        public void onFailure(Exception e) {
            listener.onFailure(e);
        }
    }

    /**
     * Refreshes the downsample target index
     */
    class UpdateDownsampleIndexSettingsActionListener implements ActionListener<AcknowledgedResponse> {

        final ProjectId projectId;
        final ActionListener<AcknowledgedResponse> listener;
        final TaskId parentTask;
        final String downsampleIndexName;
        final TimeValue timeout;
        final long startTime;

        UpdateDownsampleIndexSettingsActionListener(
            ProjectId projectId,
            final ActionListener<AcknowledgedResponse> listener,
            final TaskId parentTask,
            final String downsampleIndexName,
            final TimeValue timeout,
            final long startTime
        ) {
            this.projectId = projectId;
            this.listener = listener;
            this.parentTask = parentTask;
            this.downsampleIndexName = downsampleIndexName;
            this.timeout = timeout;
            this.startTime = startTime;
        }

        @Override
        public void onResponse(final AcknowledgedResponse response) {
            logger.debug("Preparing to refresh downsample index [{}]", downsampleIndexName);
            final RefreshRequest request = new RefreshRequest(downsampleIndexName);
            request.setParentTask(parentTask);
            client.admin()
                .indices()
                .refresh(
                    request,
                    new RefreshDownsampleIndexActionListener(projectId, listener, parentTask, downsampleIndexName, timeout, startTime)
                );
        }

        @Override
        public void onFailure(Exception e) {
            listener.onFailure(e);
        }

    }

    /**
     * Updates the downsample target index metadata (task status)
     */
    class RefreshDownsampleIndexActionListener implements ActionListener<BroadcastResponse> {

        private final ProjectId projectId;
        private final ActionListener<AcknowledgedResponse> actionListener;
        private final TaskId parentTask;
        private final String downsampleIndexName;
        private final TimeValue timeout;
        private final long startTime;

        RefreshDownsampleIndexActionListener(
            ProjectId projectId,
            final ActionListener<AcknowledgedResponse> actionListener,
            TaskId parentTask,
            final String downsampleIndexName,
            final TimeValue timeout,
            final long startTime
        ) {
            this.projectId = projectId;
            this.actionListener = actionListener;
            this.parentTask = parentTask;
            this.downsampleIndexName = downsampleIndexName;
            this.timeout = timeout;
            this.startTime = startTime;
        }

        @Override
        public void onResponse(final BroadcastResponse response) {
            if (response.getFailedShards() != 0) {
                logger.info("Post refresh failed [{}],{}", downsampleIndexName, Strings.toString(response));
            }
            ActionListener<AcknowledgedResponse> nextStepListener = new FlushActionListener(
                parentTask,
                downsampleIndexName,
                startTime,
                actionListener
            );
            // Mark downsample index as "completed successfully" ("index.downsample.status": "success")
            taskQueue.submitTask(
                "update-downsample-metadata [" + downsampleIndexName + "]",
                new DownsampleClusterStateUpdateTask(nextStepListener) {

                    @Override
                    public ClusterState execute(ClusterState currentState) {
                        logger.debug("Updating downsample index status for [{}]", downsampleIndexName);
                        final ProjectMetadata project = currentState.metadata().getProject(projectId);
                        final IndexMetadata downsampleIndex = project.index(downsampleIndexName);
                        if (downsampleIndex == null) {
                            throw new IllegalStateException(
                                "Failed to update downsample status because [" + downsampleIndexName + "] does not exist"
                            );
                        }
                        if (IndexMetadata.INDEX_DOWNSAMPLE_STATUS.get(downsampleIndex.getSettings()) == DownsampleTaskStatus.SUCCESS) {
                            return currentState;
                        }

                        final ProjectMetadata.Builder projectBuilder = ProjectMetadata.builder(project);
                        projectBuilder.updateSettings(
                            Settings.builder()
                                .put(downsampleIndex.getSettings())
                                .put(IndexMetadata.INDEX_DOWNSAMPLE_STATUS.getKey(), DownsampleTaskStatus.SUCCESS)
                                .build(),
                            downsampleIndexName
                        );
                        return ClusterState.builder(currentState).putProjectMetadata(projectBuilder).build();
                    }
                },
                timeout
            );
        }

        @Override
        public void onFailure(Exception e) {
            actionListener.onFailure(e);
        }

    }

    /**
     * Triggers a flush operation on the downsample target index
     */
    class FlushActionListener implements ActionListener<AcknowledgedResponse> {

        final ActionListener<AcknowledgedResponse> actionListener;
        private final TaskId parentTask;
        private final String downsampleIndexName;

        FlushActionListener(
            final TaskId parentTask,
            final String downsampleIndexName,
            final long startTime,
            final ActionListener<AcknowledgedResponse> actionListener
        ) {
            this.parentTask = parentTask;
            this.downsampleIndexName = downsampleIndexName;
            this.actionListener = new MeasurementActionListener(startTime, actionListener);
        }

        @Override
        public void onResponse(final AcknowledgedResponse response) {
            logger.debug("Preparing to flush downsample index [{}]", downsampleIndexName);
            FlushRequest request = new FlushRequest(downsampleIndexName);
            request.setParentTask(parentTask);
            client.admin()
                .indices()
                .flush(request, ActionListener.wrap(flushIndexResp -> actionListener.onResponse(AcknowledgedResponse.TRUE), t -> {
                    /*
                     * At this point downsample index has been created
                     * successfully even if flush failed.
                     * So, we should not fail the downsample operation.
                     */
                    logger.error("Failed to flush downsample index [" + downsampleIndexName + "]", t);
                    actionListener.onResponse(AcknowledgedResponse.TRUE);
                }));
        }

        @Override
        public void onFailure(Exception e) {
            this.actionListener.onFailure(e);
        }

    }

    /**
     * Records measurements
     */
    class MeasurementActionListener implements ActionListener<AcknowledgedResponse> {

        final ActionListener<AcknowledgedResponse> actionListener;
        private final long startTime;

        MeasurementActionListener(final long startTime, final ActionListener<AcknowledgedResponse> onFailure) {
            this.startTime = startTime;
            this.actionListener = onFailure;
        }

        @Override
        public void onResponse(final AcknowledgedResponse response) {
            recordSuccessMetrics(startTime);
            logger.debug("Downsampling measured successfully");
            actionListener.onResponse(AcknowledgedResponse.TRUE);
        }

        @Override
        public void onFailure(Exception e) {
            recordFailureMetrics(startTime);
            logger.debug("Downsampling failure measured successfully", e);
            this.actionListener.onFailure(e);
        }

    }
}
