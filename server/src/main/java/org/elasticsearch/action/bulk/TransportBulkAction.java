/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.create.AutoCreateAction;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexResponse;
import org.elasticsearch.action.admin.indices.rollover.LazyRolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverResponse;
import org.elasticsearch.action.datastreams.PastTimeSeriesIndexCreationAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.RefCountingRunnable;
import org.elasticsearch.action.support.WriteResponse;
import org.elasticsearch.action.support.replication.ReplicationResponse;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamFailureStoreSettings;
import org.elasticsearch.cluster.metadata.DataStreamLifecycleSettings;
import org.elasticsearch.cluster.metadata.DataStreamOptions;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.dlm.TimeSeriesEligibleWriteWindowLocator;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;

/**
 * Groups bulk request items by shard, optionally creating non-existent indices and
 * delegates to {@link TransportShardBulkAction} for shard-level bulk execution
 */
public class TransportBulkAction extends TransportAbstractBulkAction {

    public static final String NAME = "indices:data/write/bulk";
    public static final ActionType<BulkResponse> TYPE = new ActionType<>(NAME);
    private static final Logger logger = LogManager.getLogger(TransportBulkAction.class);
    public static final String LAZY_ROLLOVER_ORIGIN = "lazy_rollover";

    /**
     * Deprecated in favour of {@link #PAST_TSDB_INDEX_CREATION_ENABLED_SETTING}, which falls back to this setting when unset.
     */
    public static final Setting<Boolean> DEPRECATED_PAST_TSDB_INDEX_CREATION_ENABLED_SETTING = Setting.boolSetting(
        "data_stream.past_tsdb_index_creation_enabled",
        false,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope,
        Setting.Property.DeprecatedWarning
    );

    public static final Setting<Boolean> PAST_TSDB_INDEX_CREATION_ENABLED_SETTING = Setting.boolSetting(
        "data_streams.past_tsdb_index_creation_enabled",
        DEPRECATED_PAST_TSDB_INDEX_CREATION_ENABLED_SETTING,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private final NodeClient client;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final OriginSettingClient rolloverClient;
    private final FailureStoreMetrics failureStoreMetrics;
    private final TimeSeriesRoutingMetrics timeSeriesRoutingMetrics;
    private final DataStreamFailureStoreSettings dataStreamFailureStoreSettings;
    private final TimeSeriesEligibleWriteWindowLocator timeSeriesEligibleWriteWindowLocator;
    private final DataStreamLifecycleSettings dataStreamLifecycleSettings;
    private volatile boolean pastTsdbIndexCreationEnabled;
    private final BatchIndexingEnabled batchIndexingEnabled;
    private final Recycler<BytesRef> bytesRefRecycler;

    @Inject
    public TransportBulkAction(
        ThreadPool threadPool,
        TransportService transportService,
        ClusterService clusterService,
        IngestService ingestService,
        NodeClient client,
        ActionFilters actionFilters,
        IndexNameExpressionResolver indexNameExpressionResolver,
        IndexingPressure indexingPressure,
        SystemIndices systemIndices,
        ProjectResolver projectResolver,
        FailureStoreMetrics failureStoreMetrics,
        TimeSeriesRoutingMetrics timeSeriesRoutingMetrics,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        FeatureService featureService,
        TimeSeriesEligibleWriteWindowLocator timeSeriesEligibleWriteWindowLocator,
        DataStreamLifecycleSettings dataStreamLifecycleSettings,
        BigArrays bigArrays
    ) {
        this(
            threadPool,
            transportService,
            clusterService,
            ingestService,
            client,
            actionFilters,
            indexNameExpressionResolver,
            indexingPressure,
            systemIndices,
            projectResolver,
            threadPool::relativeTimeInNanos,
            failureStoreMetrics,
            timeSeriesRoutingMetrics,
            dataStreamFailureStoreSettings,
            featureService,
            timeSeriesEligibleWriteWindowLocator,
            dataStreamLifecycleSettings,
            bigArrays
        );
    }

    public TransportBulkAction(
        ThreadPool threadPool,
        TransportService transportService,
        ClusterService clusterService,
        IngestService ingestService,
        NodeClient client,
        ActionFilters actionFilters,
        IndexNameExpressionResolver indexNameExpressionResolver,
        IndexingPressure indexingPressure,
        SystemIndices systemIndices,
        ProjectResolver projectResolver,
        LongSupplier relativeTimeProvider,
        FailureStoreMetrics failureStoreMetrics,
        TimeSeriesRoutingMetrics timeSeriesRoutingMetrics,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        FeatureService featureService,
        TimeSeriesEligibleWriteWindowLocator timeSeriesEligibleWriteWindowLocator,
        DataStreamLifecycleSettings dataStreamLifecycleSettings,
        BigArrays bigArrays
    ) {
        super(
            TYPE,
            transportService,
            actionFilters,
            BulkRequest::new,
            threadPool,
            clusterService,
            ingestService,
            indexingPressure,
            systemIndices,
            projectResolver,
            relativeTimeProvider,
            featureService
        );
        this.dataStreamFailureStoreSettings = dataStreamFailureStoreSettings;
        Objects.requireNonNull(relativeTimeProvider);
        this.client = client;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.rolloverClient = new OriginSettingClient(client, LAZY_ROLLOVER_ORIGIN);
        this.failureStoreMetrics = failureStoreMetrics;
        this.timeSeriesRoutingMetrics = timeSeriesRoutingMetrics;
        this.timeSeriesEligibleWriteWindowLocator = timeSeriesEligibleWriteWindowLocator;
        this.dataStreamLifecycleSettings = dataStreamLifecycleSettings;
        this.pastTsdbIndexCreationEnabled = PAST_TSDB_INDEX_CREATION_ENABLED_SETTING.get(clusterService.getSettings());
        final ClusterSettings clusterSettings = clusterService.getClusterSettings();
        clusterSettings.addSettingsUpdateConsumer(PAST_TSDB_INDEX_CREATION_ENABLED_SETTING, this::setPastTsdbIndexCreationEnabled);
        this.batchIndexingEnabled = new BatchIndexingEnabled(clusterSettings);
        this.bytesRefRecycler = bigArrays.bytesRefRecycler();
    }

    private void setPastTsdbIndexCreationEnabled(boolean pastTsdbIndexCreationEnabled) {
        this.pastTsdbIndexCreationEnabled = pastTsdbIndexCreationEnabled;
    }

    public static <Response extends ReplicationResponse & WriteResponse> ActionListener<BulkResponse> unwrappingSingleItemBulkResponse(
        final ActionListener<Response> listener
    ) {
        return listener.delegateFailureAndWrap((l, bulkItemResponses) -> {
            assert bulkItemResponses.getItems().length == 1 : "expected exactly one item in bulk response";
            final BulkItemResponse bulkItemResponse = bulkItemResponses.getItems()[0];
            if (bulkItemResponse.isFailed() == false) {
                @SuppressWarnings("unchecked")
                final Response response = (Response) bulkItemResponse.getResponse();
                l.onResponse(response);
            } else {
                if (IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN.equals(bulkItemResponse.getFailure().getFailureStoreStatus())) {
                    l.onFailure(bulkItemResponse.getFailure().getCause());
                } else {
                    l.onFailure(new IndexDocFailureStoreStatus.ExceptionWithFailureStoreStatus(bulkItemResponse.getFailure()));
                }
            }
        });
    }

    @Override
    protected void doInternalExecute(
        Task task,
        BulkRequest bulkRequest,
        Executor executor,
        ActionListener<BulkResponse> listener,
        long relativeStartTimeNanos
    ) throws IOException {
        assert (bulkRequest instanceof SimulateBulkRequest) == false
            : "TransportBulkAction should never be called with a SimulateBulkRequest";
        assert bulkRequest.getComponentTemplateSubstitutions().isEmpty()
            : "Component template substitutions are not allowed in a non-simulated bulk";
        preprocessBulkRequest(bulkRequest);
        Map<String, CreateIndexRequest> indicesToAutoCreate = new HashMap<>();
        Set<String> dataStreamsToBeRolledOver = new HashSet<>();
        Set<String> failureStoresToBeRolledOver = new HashSet<>();
        Map<String, List<Instant>> tsdbPastTimestampsToCover = pastTsdbIndexCreationEnabled ? new HashMap<>() : Map.of();
        long absoluteStartTimeMillis = threadPool.absoluteTimeInMillis();
        populateMissingTargets(
            bulkRequest,
            indicesToAutoCreate,
            dataStreamsToBeRolledOver,
            failureStoresToBeRolledOver,
            tsdbPastTimestampsToCover,
            absoluteStartTimeMillis
        );
        createMissingIndicesAndIndexData(
            task,
            bulkRequest,
            executor,
            listener,
            indicesToAutoCreate,
            dataStreamsToBeRolledOver,
            failureStoresToBeRolledOver,
            tsdbPastTimestampsToCover,
            absoluteStartTimeMillis,
            relativeStartTimeNanos
        );
    }

    /**
     * Preprocesses the bulk request before index auto-creation/rollover checks.
     * Validates slice requirements when the feature is enabled and tracks index requests for metrics.
     */
    private void preprocessBulkRequest(BulkRequest bulkRequest) {
        final ProjectMetadata project = projectResolver.getProjectMetadata(clusterService.state());
        final SortedMap<String, IndexAbstraction> indicesLookup = project.getIndicesLookup();
        final Function<Index, IndexMetadata> indexMetadataProvider = project::index;
        final boolean validateSliceRouting = SliceIndexing.SLICE_FEATURE_FLAG.isEnabled();

        for (DocWriteRequest<?> request : bulkRequest.requests) {
            final String concreteName = IndexNameExpressionResolver.resolveDateMathExpression(request.index());
            final IndexAbstraction indexAbstraction = indicesLookup.get(concreteName);
            if (validateSliceRouting) {
                requireSliceRoutingWhenEnabled(request, indexAbstraction, indexMetadataProvider);
            }
            if (request instanceof IndexRequest == false) {
                continue;
            }
            DataStream dataStream = DataStream.resolveDataStream(indexAbstraction, project);
            // We only track index requests into data streams.
            if (dataStream != null) {
                failureStoreMetrics.incrementTotal(dataStream.getName());
            }
        }
    }

    /**
     * Determine all the targets (i.e. indices, data streams, failure stores) that require an action before we can proceed with the bulk
     * request. Indices might need to be created, and data streams and failure stores might need to be rolled over when they're marked
     * for lazy rollover.
     *
     * @param bulkRequest the bulk request
     * @param indicesToAutoCreate a map of index names to their creation request that need to be auto-created
     * @param dataStreamsToBeRolledOver a set of data stream names that were marked for lazy rollover and thus need to be rolled over now
     * @param failureStoresToBeRolledOver a set of data stream names whose failure store was marked for lazy rollover and thus need to be
     * rolled over now
     * @param tsdbPastTimestampsToCover a map of tsdb data stream names and the timestamps that need to be covered by new
     * backing indices
     * @param absoluteStartTimeMillis the start time of the request used to calculate the eligible window start and define future timestamps
     */
    private void populateMissingTargets(
        BulkRequest bulkRequest,
        Map<String, CreateIndexRequest> indicesToAutoCreate,
        Set<String> dataStreamsToBeRolledOver,
        Set<String> failureStoresToBeRolledOver,
        Map<String, List<Instant>> tsdbPastTimestampsToCover,
        long absoluteStartTimeMillis
    ) {
        populateMissingTargets(
            bulkRequest,
            projectResolver.getProjectState(clusterService.state()),
            indicesToAutoCreate,
            dataStreamsToBeRolledOver,
            failureStoresToBeRolledOver,
            tsdbPastTimestampsToCover,
            absoluteStartTimeMillis
        );
    }

    private void populateMissingTargets(
        BulkRequest bulkRequest,
        ProjectState projectState,
        Map<String, CreateIndexRequest> indicesToAutoCreate,
        Set<String> dataStreamsToBeRolledOver,
        Set<String> failureStoresToBeRolledOver,
        Map<String, List<Instant>> tsdbPastTimestampsToCover,
        long absoluteStartTimeMillis
    ) {
        // A map for memorizing which indices exist.
        Map<String, Boolean> indexExistence = new HashMap<>();
        Function<String, Boolean> indexExistenceComputation = (index) -> indexNameExpressionResolver.hasIndexAbstraction(
            index,
            projectState.metadata()
        );
        Set<String> indicesThatRequireAlias = new HashSet<>();
        // Caches the start of the eligible write window per tsdb
        Map<String, Long> tsdbWriteWindowStart = pastTsdbIndexCreationEnabled ? new HashMap<>() : Map.of();
        for (DocWriteRequest<?> request : bulkRequest.requests) {
            // Delete requests should not attempt to create the index (if the index does not exist), unless an external versioning is used.
            if (request.opType() == DocWriteRequest.OpType.DELETE
                && request.versionType() != VersionType.EXTERNAL
                && request.versionType() != VersionType.EXTERNAL_GTE) {
                continue;
            }
            boolean writeToFailureStore = request instanceof IndexRequest indexRequest && indexRequest.isWriteToFailureStore();
            boolean indexExists = indexExistence.computeIfAbsent(request.index(), indexExistenceComputation);
            if (indexExists == false) {
                // We should only auto-create an index if _none_ of the requests are requiring it to be an alias.
                if (request.isRequireAlias()) {
                    // Remember that this request required this index to be an alias.
                    if (indicesThatRequireAlias.add(request.index())) {
                        // If we didn't already know that, we remove the index from the list of indices to create (if present).
                        indicesToAutoCreate.remove(request.index());
                    }
                } else if (indicesThatRequireAlias.contains(request.index()) == false) {
                    CreateIndexRequest createIndexRequest = indicesToAutoCreate.get(request.index());
                    // Create a new CreateIndexRequest if we didn't already have one.
                    if (createIndexRequest == null) {
                        createIndexRequest = new CreateIndexRequest(request.index()).cause("auto(bulk api)")
                            .masterNodeTimeout(bulkRequest.timeout())
                            .requireDataStream(request.isRequireDataStream())
                            // If this IndexRequest is directed towards a failure store, but the data stream doesn't exist, we initialize
                            // the failure store on data stream creation instead of lazily.
                            .initializeFailureStore(writeToFailureStore);
                        indicesToAutoCreate.put(request.index(), createIndexRequest);
                    } else {
                        // Track whether one of the index requests in this bulk request requires the target to be a data stream.
                        if (createIndexRequest.isRequireDataStream() == false && request.isRequireDataStream()) {
                            createIndexRequest.requireDataStream(true);
                        }
                        // Track whether one of the index requests in this bulk request is directed towards a failure store.
                        if (createIndexRequest.isInitializeFailureStore() == false && writeToFailureStore) {
                            createIndexRequest.initializeFailureStore(true);
                        }
                    }
                }
            }
            // Determine which data streams and failure stores need to be rolled over and for an existing
            // tsdb if we need to create past time series indices.
            DataStream dataStream = projectState.metadata().dataStreams().get(request.index());
            if (dataStream != null) {
                // Only rolling over is applicable for failure store.
                if (writeToFailureStore) {
                    if (dataStream.getFailureComponent().isRolloverOnWrite()) {
                        failureStoresToBeRolledOver.add(request.index());
                    }
                } else {
                    // Lazy rollover for tsdb is more eager than on standard data streams
                    // because we need to stop extending the end-time first before it can
                    // accept new documents
                    if (dataStream.getDataComponent().isRolloverOnWrite()) {
                        dataStreamsToBeRolledOver.add(request.index());
                    }
                    if (pastTsdbIndexCreationEnabled
                        && dataStream.isSystem() == false
                        && IndexMode.TIME_SERIES == dataStream.getIndexMode()
                        && DocWriteRequest.OpType.CREATE == request.opType()) {
                        maybeQueueTimeSeriesCreateIndexOperation(
                            projectState.metadata(),
                            dataStream,
                            request,
                            tsdbWriteWindowStart,
                            absoluteStartTimeMillis,
                            tsdbPastTimestampsToCover
                        );
                    }
                }
            }
        }
    }

    /**
     * Inspects if this time series data stream has a backing index to assign this document to, and if not, determines if it can create one.
     *
     * @param projectMetadata                       the project metadata used for looking up backing indices and examining data streams
     * @param dataStream                            the data stream to inspect for start window
     * @param request                               the write request to inspect for timestamp
     * @param tsdbWriteWindowStart                  any previously located tsds start windows
     * @param absoluteStartTimeMillis                 the timestamp of the request, we use it to calculate the eligible write window
     * @param tsdbPastTimestampsToCover             tracks the timestamps that need to be covered by new indices per tsdb
     */
    private void maybeQueueTimeSeriesCreateIndexOperation(
        ProjectMetadata projectMetadata,
        DataStream dataStream,
        DocWriteRequest<?> request,
        Map<String, Long> tsdbWriteWindowStart,
        long absoluteStartTimeMillis,
        Map<String, List<Instant>> tsdbPastTimestampsToCover
    ) {
        Instant documentTimestamp;
        try {
            documentTimestamp = DataStream.getTimeSeriesTimestamp(getIndexWriteRequest(request));
        } catch (DataStream.TimestampError ignored) {
            // if we cannot retrieve the timestamp, we skip and let the error throw in BulkOperation
            return;
        }
        // If the timestamp is covered by an existing index or it's not eligible for creating a new backing index, we are done.
        if (isDocumentCoveredByAnExistingBackingIndex(dataStream, documentTimestamp, projectMetadata)
            || isEligibleForPastIndexCreation(
                dataStream,
                projectMetadata,
                documentTimestamp,
                absoluteStartTimeMillis,
                tsdbWriteWindowStart
            ) == false) {
            return;
        }
        tsdbPastTimestampsToCover.computeIfAbsent(dataStream.getName(), (ignored) -> new ArrayList<>()).add(documentTimestamp);
    }

    /**
     * An uncovered timestamp is not eligible for index creation if it is newer than the request start time, not older than the
     * start of the write index's time series range, or older than the start of the eligible write window. Past backing indices
     * only cover time ranges older than the write index, so an uncovered timestamp at or after the write index's start, which
     * happens when the write index's end time lags behind the wall-clock time, is left for {@link BulkOperation} to reject.
     */
    private boolean isEligibleForPastIndexCreation(
        DataStream dataStream,
        ProjectMetadata projectMetadata,
        Instant documentTimestamp,
        long absoluteStartTimeMillis,
        Map<String, Long> tsdbWriteWindowStart
    ) {
        long documentTimestampMillis = documentTimestamp.toEpochMilli();
        if (documentTimestampMillis > absoluteStartTimeMillis) {
            logger.trace("Timestamp [{}] is in the future, skipping backing index creation", documentTimestamp);
            return false;
        }

        IndexMetadata writeIndex = projectMetadata.index(dataStream.getWriteIndex());
        Instant writeIndexStart = writeIndex == null ? null : writeIndex.getTimeSeriesStart();
        if (writeIndexStart != null && documentTimestamp.isBefore(writeIndexStart) == false) {
            logger.trace(
                "Timestamp [{}] is not older than the write index start [{}], skipping backing index creation",
                documentTimestamp,
                writeIndexStart
            );
            return false;
        }

        long windowStart = tsdbWriteWindowStart.computeIfAbsent(
            dataStream.getName(),
            ignored -> timeSeriesEligibleWriteWindowLocator.getEligibleWriteWindowStart(
                dataStream,
                projectMetadata,
                dataStreamLifecycleSettings.getGlobalRetention(),
                absoluteStartTimeMillis
            )
        );
        if (documentTimestampMillis < windowStart) {
            logger.trace(
                "Timestamp [{}] outside of eligible write window which starts at [{}], skipping",
                documentTimestamp,
                Instant.ofEpochMilli(windowStart)
            );
            return false;
        }
        logger.trace("Timestamp [{}] that can be indexed because it's after [{}]", documentTimestamp, Instant.ofEpochMilli(windowStart));
        return true;
    }

    private boolean isDocumentCoveredByAnExistingBackingIndex(
        DataStream dataStream,
        Instant documentTimestamp,
        ProjectMetadata projectMetadata
    ) {
        return dataStream.selectTimeSeriesWriteIndex(documentTimestamp, projectMetadata) != null;
    }

    /**
     * This method is responsible for creating any missing indices, rolling over data streams and their failure stores when needed, and then
     * indexing the data in the BulkRequest. Note the different timestamps:
     * @param absoluteStartTimeMillis the wall-clock start time of the request, used only for past-tsdb-index eligibility calculations
     * @param relativeStartTimeNanos the monotonic start time of the request, used for computing the BulkResponse's took time
     */
    protected void createMissingIndicesAndIndexData(
        Task task,
        BulkRequest bulkRequest,
        Executor executor,
        ActionListener<BulkResponse> listener,
        Map<String, CreateIndexRequest> indicesToAutoCreate,
        Set<String> dataStreamsToBeRolledOver,
        Set<String> failureStoresToBeRolledOver,
        Map<String, List<Instant>> tsdbPastTimestampsToCover,
        long absoluteStartTimeMillis,
        long relativeStartTimeNanos
    ) {
        final AtomicArray<BulkItemResponse> responses = new AtomicArray<>(bulkRequest.requests.size());
        // Optimizing when there are no prerequisite actions
        if (indicesToAutoCreate.isEmpty()
            && dataStreamsToBeRolledOver.isEmpty()
            && failureStoresToBeRolledOver.isEmpty()
            && tsdbPastTimestampsToCover.isEmpty()) {
            executeBulk(task, bulkRequest, relativeStartTimeNanos, listener, executor, responses);
            return;
        }
        Map<String, Exception> indicesExceptions = new ConcurrentHashMap<>();
        Map<String, Exception> dataStreamExceptions = new ConcurrentHashMap<>();
        Map<String, Exception> failureStoreExceptions = new ConcurrentHashMap<>();
        Map<String, Map<Instant, Exception>> pastTsdbIndicesExceptions = new ConcurrentHashMap<>();
        Runnable executeBulkRunnable = () -> executor.execute(new ActionRunnable<>(listener) {
            @Override
            protected void doRun() {
                failRequestsWhenPrerequisiteActionFailed(
                    indicesExceptions,
                    dataStreamExceptions,
                    failureStoreExceptions,
                    pastTsdbIndicesExceptions,
                    bulkRequest,
                    responses
                );
                executeBulk(task, bulkRequest, relativeStartTimeNanos, listener, executor, responses);
            }
        });
        try (RefCountingRunnable refs = new RefCountingRunnable(executeBulkRunnable)) {
            createIndices(indicesToAutoCreate, refs, indicesExceptions);
            rollOverDataStreams(bulkRequest, dataStreamsToBeRolledOver, false, refs, dataStreamExceptions);
            rollOverDataStreams(bulkRequest, failureStoresToBeRolledOver, true, refs, failureStoreExceptions);
            createPastTimeSeriesIndices(bulkRequest, tsdbPastTimestampsToCover, refs, pastTsdbIndicesExceptions, absoluteStartTimeMillis);
        }
    }

    private void createPastTimeSeriesIndices(
        BulkRequest bulkRequest,
        Map<String, List<Instant>> tsdbPastTimestampsToCover,
        RefCountingRunnable refs,
        Map<String, Map<Instant, Exception>> pastTsdbIndicesExceptions,
        long absoluteStartTimeMillis
    ) {
        for (Map.Entry<String, List<Instant>> entry : tsdbPastTimestampsToCover.entrySet()) {
            String dataStreamName = entry.getKey();
            createPastTimeSeriesIndex(
                new PastTimeSeriesIndexCreationAction.Request(
                    bulkRequest.timeout(),
                    dataStreamName,
                    entry.getValue(),
                    absoluteStartTimeMillis
                ),
                ActionListener.releaseAfter(new ActionListener<>() {
                    @Override
                    public void onResponse(PastTimeSeriesIndexCreationAction.Response response) {
                        // We ignore the "acknowledged" status because the index has been created in the cluster state.
                        // If shards are not allocated in time or if the timestamp was not within the eligible write window,
                        // the bulk operation will re-throw the error. This will allow it to be correctly processed in
                        // the failure store if applicable.
                        logger.info(
                            "Created past backing indices in tsdb [{}], covered timestamps [{}], rejected timestamps [{}]",
                            dataStreamName,
                            response.coveredTimestamps().size(),
                            response.rejectedTimestamps().size()
                        );
                        if (logger.isDebugEnabled() && response.rejectedTimestamps().isEmpty() == false) {
                            logger.trace(
                                "Data stream's [{}] sampled rejection reasons {}",
                                dataStreamName,
                                response.rejectedTimestamps()
                                    .entrySet()
                                    .stream()
                                    .sorted(Map.Entry.comparingByKey())
                                    .map(entry -> entry.getKey() + ": " + entry.getValue())
                                    .collect(Collectors.joining("', '", "['", "']"))
                            );
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // Failures in the creation of the past indices should be recorded and used to fail the request with this error
                        for (Instant timestamp : entry.getValue()) {
                            pastTsdbIndicesExceptions.computeIfAbsent(dataStreamName, (ignored) -> new ConcurrentHashMap<>())
                                .put(timestamp, e);
                        }
                    }
                }, refs.acquire())
            );
        }
    }

    private void createIndices(
        Map<String, CreateIndexRequest> indicesToAutoCreate,
        RefCountingRunnable refs,
        final Map<String, Exception> indicesExceptions
    ) {
        for (Map.Entry<String, CreateIndexRequest> indexEntry : indicesToAutoCreate.entrySet()) {
            final String index = indexEntry.getKey();
            createIndex(indexEntry.getValue(), ActionListener.releaseAfter(new ActionListener<>() {
                @Override
                public void onResponse(CreateIndexResponse createIndexResponse) {}

                @Override
                public void onFailure(Exception e) {
                    final Throwable cause = ExceptionsHelper.unwrapCause(e);
                    if ((cause instanceof ResourceAlreadyExistsException) == false) {
                        // fail all requests involving this index, if create didn't work
                        indicesExceptions.put(index, e);
                    }
                }
            }, refs.acquire()));
        }
    }

    // Separate method to allow for overriding in tests.
    void createIndex(CreateIndexRequest createIndexRequest, ActionListener<CreateIndexResponse> listener) {
        client.execute(AutoCreateAction.INSTANCE, createIndexRequest, listener);
    }

    // Separate method to allow for overriding in tests.
    void createPastTimeSeriesIndex(
        PastTimeSeriesIndexCreationAction.Request request,
        ActionListener<PastTimeSeriesIndexCreationAction.Response> listener
    ) {
        client.execute(PastTimeSeriesIndexCreationAction.INSTANCE, request, listener);
    }

    private void rollOverDataStreams(
        BulkRequest bulkRequest,
        Set<String> dataStreamsToBeRolledOver,
        boolean targetFailureStore,
        RefCountingRunnable refs,
        Map<String, Exception> dataStreamExceptions
    ) {
        for (String dataStream : dataStreamsToBeRolledOver) {
            RolloverRequest rolloverRequest = new RolloverRequest(dataStream, null);
            rolloverRequest.masterNodeTimeout(bulkRequest.timeout);
            if (targetFailureStore) {
                rolloverRequest.setRolloverTarget(IndexNameExpressionResolver.combineSelector(dataStream, IndexComponentSelector.FAILURES));
            }
            // We are executing a lazy rollover because it is an action specialised for this situation, when we want an
            // unconditional and performant rollover.
            rollOver(rolloverRequest, ActionListener.releaseAfter(new ActionListener<>() {

                @Override
                public void onResponse(RolloverResponse result) {
                    logger.debug(
                        "Data stream [{}] has {} over, the latest index is {}",
                        rolloverRequest.getRolloverTarget(),
                        result.isRolledOver() ? "been successfully rolled" : "skipped rolling",
                        result.getNewIndex()
                    );
                }

                @Override
                public void onFailure(Exception e) {
                    dataStreamExceptions.put(dataStream, e);
                }
            }, refs.acquire()));
        }
    }

    // Separate method to allow for overriding in tests.
    void rollOver(RolloverRequest rolloverRequest, ActionListener<RolloverResponse> listener) {
        rolloverClient.execute(LazyRolloverAction.INSTANCE, rolloverRequest, listener);
    }

    /**
     * Mark all the requests for which the prerequisite action failed (i.e. index creation or data stream/failure store rollover) as failed.
     */
    private void failRequestsWhenPrerequisiteActionFailed(
        Map<String, Exception> indicesExceptions,
        Map<String, Exception> dataStreamExceptions,
        Map<String, Exception> failureStoreExceptions,
        Map<String, Map<Instant, Exception>> pastTsdbIndicesExceptions,
        BulkRequest bulkRequest,
        AtomicArray<BulkItemResponse> responses
    ) {
        if (indicesExceptions.isEmpty()
            && dataStreamExceptions.isEmpty()
            && failureStoreExceptions.isEmpty()
            && pastTsdbIndicesExceptions.isEmpty()) {
            return;
        }
        for (int i = 0; i < bulkRequest.requests.size(); i++) {
            DocWriteRequest<?> request = bulkRequest.requests.get(i);
            if (request == null) {
                continue;
            }
            var exception = indicesExceptions.get(request.index());
            if (exception == null) {
                if (request instanceof IndexRequest indexRequest) {
                    if (indexRequest.isWriteToFailureStore()) {
                        exception = failureStoreExceptions.get(request.index());
                    } else if (pastTsdbIndicesExceptions.containsKey(request.index())) {
                        // We first check past tsdb indices because it's a more specific failure
                        assert indexRequest.getTimeSeriesTimestamp() != null
                            : "the timestamp of the request should have been cached during error detection";
                        exception = pastTsdbIndicesExceptions.get(request.index()).get(indexRequest.getTimeSeriesTimestamp());
                    } else if (dataStreamExceptions.containsKey(request.index())) {
                        // Then we process more generic data stream exceptions
                        exception = dataStreamExceptions.get(request.index());
                    }
                }
            }
            if (exception == null) {
                continue;
            }
            var failureStoreStatus = request instanceof IndexRequest ir && ir.isWriteToFailureStore()
                ? IndexDocFailureStoreStatus.FAILED
                : IndexDocFailureStoreStatus.NOT_APPLICABLE_OR_UNKNOWN;
            var failure = new BulkItemResponse.Failure(request.index(), request.id(), exception, failureStoreStatus);
            responses.set(i, BulkItemResponse.failure(i, request.opType(), failure));
            bulkRequest.requests.set(i, null);
        }
    }

    static void prohibitAppendWritesInBackingIndices(
        DocWriteRequest<?> writeRequest,
        IndexAbstraction indexAbstraction,
        Function<Index, IndexMetadata> indexMetadataProvider,
        Settings nodeSettings
    ) {
        DocWriteRequest.OpType opType = writeRequest.opType();
        if ((opType == DocWriteRequest.OpType.CREATE || opType == DocWriteRequest.OpType.INDEX) == false) {
            // op type not create or index, then bail early
            return;
        }
        if (indexAbstraction == null) {
            return;
        }
        if (indexAbstraction.getType() != IndexAbstraction.Type.CONCRETE_INDEX) {
            return;
        }
        if (indexAbstraction.getParentDataStream() == null) {
            return;
        }

        DataStream dataStream = indexAbstraction.getParentDataStream();

        // At this point with write op is targeting a backing index of a data stream directly,
        // so checking if write op is append-only and if so fail.
        // (Updates and deletes are allowed to target a backing index)

        // CREATE op_type is considered append-only and
        // INDEX op_type is considered append-only when no if_primary_term and if_seq_no is specified.
        // (the latter maybe an update, but at this stage we can't determine that. In order to determine
        // that an engine level change is needed and for now this check is sufficient.)
        if (opType == DocWriteRequest.OpType.CREATE) {
            throw new IllegalArgumentException(
                "index request with op_type=create targeting backing indices is disallowed, "
                    + "target corresponding data stream ["
                    + dataStream.getName()
                    + "] instead"
            );
        }

        // When sequence numbers are disabled, OCC (if_seq_no/if_primary_term) cannot be used,
        // so we allow writes with an explicit document ID directly to backing indices.
        if (writeRequest.id() != null) {
            IndexMetadata targetMetadata = indexMetadataProvider.apply(indexAbstraction.getWriteIndex());
            // The node settings are needed because the default of the setting depends on whether the node is stateless.
            if (targetMetadata != null && targetMetadata.sequenceNumbersDisabled(nodeSettings)) {
                return;
            }
        }

        if (writeRequest.ifPrimaryTerm() == UNASSIGNED_PRIMARY_TERM && writeRequest.ifSeqNo() == UNASSIGNED_SEQ_NO) {
            throw new IllegalArgumentException(
                "index request with op_type=index and no if_primary_term and if_seq_no set "
                    + "targeting backing indices is disallowed, target corresponding data stream ["
                    + dataStream.getName()
                    + "] instead"
            );
        }
    }

    static void prohibitCustomRoutingOnDataStream(DocWriteRequest<?> writeRequest, IndexAbstraction indexAbstraction) {
        if (indexAbstraction == null) {
            return;
        }
        if (indexAbstraction.getType() != IndexAbstraction.Type.DATA_STREAM) {
            return;
        }

        if (writeRequest.routing() != null) {
            DataStream dataStream = (DataStream) indexAbstraction;
            if (dataStream.isAllowCustomRouting() == false) {
                throw new IllegalArgumentException(
                    "index request targeting data stream ["
                        + dataStream.getName()
                        + "] specifies a custom routing but the [allow_custom_routing] setting was "
                        + "not enabled in the data stream's template."
                );
            }
        }
    }

    static void requireSliceRoutingWhenEnabled(
        DocWriteRequest<?> writeRequest,
        IndexAbstraction indexAbstraction,
        Function<Index, IndexMetadata> indexMetadataProvider
    ) {
        if (indexAbstraction == null) {
            // The target may be auto-created; perform authoritative validation after concrete index resolution.
            return;
        }
        boolean sliceEnabled = Optional.of(indexAbstraction)
            .map(IndexAbstraction::getWriteIndex)
            .map(indexMetadataProvider)
            .map(metadata -> IndexSettings.SLICE_ENABLED.get(metadata.getSettings()))
            .orElse(false);
        SliceIndexing.validateSliceRoutingRequirement(
            sliceEnabled,
            writeRequest.isRoutingFromSlice(),
            writeRequest.routing(),
            "bulk item",
            writeRequest.index()
        );
    }

    static boolean isOnlySystem(BulkRequest request, SortedMap<String, IndexAbstraction> indicesLookup, SystemIndices systemIndices) {
        return request.getIndices().stream().allMatch(indexName -> isSystemIndex(indicesLookup, systemIndices, indexName));
    }

    private static boolean isSystemIndex(SortedMap<String, IndexAbstraction> indicesLookup, SystemIndices systemIndices, String indexName) {
        final IndexAbstraction abstraction = indicesLookup.get(indexName);
        if (abstraction != null) {
            return abstraction.isSystem();
        } else {
            return systemIndices.isSystemIndex(indexName);
        }
    }

    void executeBulk(
        Task task,
        BulkRequest bulkRequest,
        long startTimeNanos,
        ActionListener<BulkResponse> listener,
        Executor executor,
        AtomicArray<BulkItemResponse> responses
    ) {
        // Determine if we have the feature enabled once for entire bulk operation
        final boolean clusterSupportsFailureStore = featureService.clusterHasFeature(
            clusterService.state(),
            DataStream.DATA_STREAM_FAILURE_STORE_FEATURE
        );
        new BulkOperation(
            task,
            threadPool,
            executor,
            clusterService,
            bulkRequest,
            client,
            responses,
            indexNameExpressionResolver,
            projectResolver,
            relativeTimeNanosProvider,
            startTimeNanos,
            listener,
            failureStoreMetrics,
            timeSeriesRoutingMetrics,
            dataStreamFailureStoreSettings,
            clusterSupportsFailureStore,
            batchIndexingEnabled,
            bytesRefRecycler
        ).run();
    }

    /**
     * See {@link #resolveFailureStore(String, ProjectMetadata, long)}
     */
    // Visibility for testing
    Boolean resolveFailureInternal(String indexName, ProjectMetadata projectMetadata, long epochMillis) {
        var resolution = resolveFailureStoreFromMetadata(indexName, projectMetadata, epochMillis);
        if (resolution != null) {
            return resolution;
        }
        return resolveFailureStoreFromTemplate(indexName, projectMetadata, epochMillis);
    }

    @Override
    protected Boolean resolveFailureStore(String indexName, ProjectMetadata metadata, long time) {
        return resolveFailureInternal(indexName, metadata, time);
    }

    /**
     * Determines if an index name is associated with an existing data stream that has a failure store enabled.
     * @param indexName The index name to check.
     * @param projectMetadata ProjectMetadata from the cluster state.
     * @param epochMillis A timestamp to use when resolving date math in the index name.
     * @return true if the given index name corresponds to an existing data stream with a failure store enabled.
     */
    private Boolean resolveFailureStoreFromMetadata(String indexName, ProjectMetadata projectMetadata, long epochMillis) {
        if (indexName == null) {
            return null;
        }

        // Get index abstraction, resolving date math if it exists
        IndexAbstraction indexAbstraction = projectMetadata.getIndicesLookup()
            .get(IndexNameExpressionResolver.resolveDateMathExpression(indexName, epochMillis));
        if (indexAbstraction == null || indexAbstraction.isDataStreamRelated() == false) {
            return null;
        }

        // We only store failures if the failure is being written to a data stream,
        // not when directly writing to backing indices/failure stores
        DataStream targetDataStream = DataStream.resolveDataStream(indexAbstraction, projectMetadata);

        // We will store the failure if the write target belongs to a data stream with a failure store.
        return targetDataStream != null && targetDataStream.isFailureStoreEffectivelyEnabled(dataStreamFailureStoreSettings);
    }

    /**
     * Determines if an index name is associated with an index template that has a data stream failure store enabled. Since failure store is
     * a data stream feature, the method returns true/false only if it is a data stream template, otherwise null.
     * @param indexName The index name to check.
     * @param projectMetadata ProjectMetadata from the cluster state.
     * @param epochMillis A timestamp to use when resolving date math in the index name.
     * @return true the associated index template has failure store enabled, false if the failure store is disabled, true or false according
     *     to the cluster setting if there is a data stream template with no failure store option specified, and null if no template is
     *     found or if the template is not a data stream template.
     */
    @Nullable
    private Boolean resolveFailureStoreFromTemplate(String indexName, ProjectMetadata projectMetadata, long epochMillis) {
        if (indexName == null) {
            return null;
        }

        // Check to see if the index name matches any templates such that an index would have been attributed
        // We don't check v1 templates at all because failure stores can only exist on data streams via a v2 template
        // N.B. This currently does date math resolution itself and does *not* use epochMillis (it gets the system time again)
        String template = MetadataIndexTemplateService.findV2Template(projectMetadata, indexName, false);
        if (template != null) {
            // Check if this is a data stream template or if it is just a normal index.
            ComposableIndexTemplate composableIndexTemplate = projectMetadata.templatesV2().get(template);
            if (composableIndexTemplate.getDataStreamTemplate() != null) {
                // Check if the data stream has the failure store enabled
                DataStreamOptions.Builder dataStreamOptionsBuilder = MetadataIndexTemplateService.resolveDataStreamOptions(
                    composableIndexTemplate,
                    projectMetadata.componentTemplates()
                );
                return DataStream.isFailureStoreEffectivelyEnabled(
                    dataStreamOptionsBuilder == null ? null : dataStreamOptionsBuilder.build(),
                    dataStreamFailureStoreSettings,
                    IndexNameExpressionResolver.resolveDateMathExpression(indexName, epochMillis),
                    systemIndices
                );
            }
        }

        // Could not locate a failure store via template
        return null;
    }
}
