/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.oteldata.otlp;

import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsPartialSuccess;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.proto.metrics.v1.Exemplar;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamAlias;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.TsidLayout;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.escf.EscfArrayColumns;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.oteldata.OTelPlugin;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.DataPoint;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.DataPointGroupingContext;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.TargetIndex;
import org.elasticsearch.xpack.oteldata.otlp.docbuilder.ExemplarDocumentBuilder;
import org.elasticsearch.xpack.oteldata.otlp.docbuilder.MappingHints;
import org.elasticsearch.xpack.oteldata.otlp.docbuilder.MetricDocumentBuilder;
import org.elasticsearch.xpack.oteldata.otlp.docbuilder.OTLPMetricBatchWriter;
import org.elasticsearch.xpack.oteldata.otlp.proto.BufferedByteStringAccessor;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Transport action for handling OpenTelemetry Protocol (OTLP) Metrics requests.
 * This action processes the incoming metrics data, groups data points, and invokes the
 * appropriate Elasticsearch bulk indexing operations to store the metrics.
 * It also handles the response according to the OpenTelemetry Protocol specifications,
 * including success, partial success responses, and errors due to bad data or server errors.
 *
 * <p>When {@link BatchIndexingEnabled} and {@link XPackSettings#METRICS_BATCH_INDEXING_ENABLED} are active cluster-wide,
 * the target backing indices support batch indexing (regardless of {@code index.batch_indexing}), no default or final ingest
 * pipeline applies to the target, exemplar ingestion does not apply, the request has at most
 * {@link #MAX_METRICS_FOR_BATCH_INDEXING} distinct metrics, and all attributes in the request are expressible as
 * ESCF columns (string/bool/int/double values and arrays thereof), metrics of every type are written directly into an
 * {@link EscfBatch} without a CBOR intermediate representation, and the coordinator derives {@code _tsid} column-major via
 * {@link org.elasticsearch.cluster.routing.ColumnarTsidCalculator}. For all other cases
 * (non-scalar attributes, or the setting disabled) the existing XContent path is used unchanged.
 *
 * @see <a href="https://opentelemetry.io/docs/specs/otlp">OTLP Specification</a>
 */
public class OTLPMetricsTransportAction extends AbstractOTLPTransportAction {

    public static final String NAME = "indices:data/write/otlp/metrics";
    public static final ActionType<OTLPActionResponse> TYPE = new ActionType<>(NAME);

    private static final Logger logger = LogManager.getLogger(OTLPMetricsTransportAction.class);

    /**
     * Requests with more distinct metric names than this are indexed in doc mode. Every metric is a column of the batch, and
     * fixed-width columns reserve space in every row whether or not the row has a value, so with many metrics that rarely
     * share a row the batch grows far larger than the documents it holds and exhausts indexing pressure.
     */
    static final int MAX_METRICS_FOR_BATCH_INDEXING = 100;

    // visible for testing
    volatile MappingHints defaultMappingHints;
    private final ClusterService clusterService;
    private final BatchIndexingEnabled batchIndexingEnabled;
    private final Recycler<BytesRef> bytesRefRecycler;
    private volatile boolean exemplarIngestionEnabled;
    private volatile boolean metricsBatchIndexingEnabled;

    @Inject
    public OTLPMetricsTransportAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ThreadPool threadPool,
        Client client,
        ClusterService clusterService,
        BigArrays bigArrays,
        Settings settings
    ) {
        super(NAME, transportService, actionFilters, threadPool, client, settings);
        ClusterSettings clusterSettings = clusterService.getClusterSettings();
        defaultMappingHints = MappingHints.fromSettings(clusterSettings.get(OTelPlugin.HISTOGRAM_FIELD_TYPE_SETTING));
        clusterSettings.addSettingsUpdateConsumer(OTelPlugin.HISTOGRAM_FIELD_TYPE_SETTING, histogramFieldTypeSetting -> {
            defaultMappingHints = MappingHints.fromSettings(histogramFieldTypeSetting);
        });
        clusterSettings.initializeAndWatch(XPackSettings.METRIC_EXEMPLARS_ENABLED, enabled -> exemplarIngestionEnabled = enabled);
        clusterSettings.initializeAndWatch(XPackSettings.METRICS_BATCH_INDEXING_ENABLED, enabled -> metricsBatchIndexingEnabled = enabled);
        this.clusterService = clusterService;
        this.batchIndexingEnabled = new BatchIndexingEnabled(clusterSettings);
        this.bytesRefRecycler = bigArrays.bytesRefRecycler();
    }

    @Override
    protected ExportMetricsServiceResponse responseWithRejectedItems(int rejectedItems, String message) {
        ExportMetricsPartialSuccess partialSuccess = ExportMetricsPartialSuccess.newBuilder()
            .setRejectedDataPoints(rejectedItems)
            .setErrorMessage(message)
            .build();
        return ExportMetricsServiceResponse.newBuilder().setPartialSuccess(partialSuccess).build();
    }

    @Override
    protected ProcessingContext prepareBulkRequest(OTLPActionRequest request, BulkRequestBuilder bulkRequestBuilder) throws IOException {
        BufferedByteStringAccessor byteStringAccessor = new BufferedByteStringAccessor();
        DataPointGroupingContext context = new DataPointGroupingContext(byteStringAccessor, defaultMappingHints);
        var metricsServiceRequest = ExportMetricsServiceRequest.parseFrom(request.getRequest().streamInput());
        context.groupDataPoints(metricsServiceRequest);
        if (context.totalItems() == 0) {
            return context;
        }

        var state = clusterService.state();
        ProjectMetadata projectMetadata = state.projectState(ProjectId.DEFAULT).metadata();

        // The ESCF path builds one pre-built batch per target data stream (keyed by index-abstraction name).
        // Within a single data stream, BatchModeRouter handles routing to multiple backing indices automatically
        // via timestamp-based resolution.
        List<DataPointGroupingContext.ResourceGroup> resourceGroups = new ArrayList<>(context.resourceGroups());
        List<DataPointGroupingContext.DataPointGroup> allGroups = new ArrayList<>();
        context.forEachGroup(allGroups::add);
        // The context outlives this method (it is referenced by the bulk response listener); only the local lists are used from here on.
        context.clearResourceGroups();

        // Snapshot volatile setting to have it consistent for this request
        boolean exemplarIngestionEnabled = this.exemplarIngestionEnabled;
        int totalItems = allGroups.stream().mapToInt(group -> group.dataPoints().size()).sum();
        ExpandedContentTracker expandedContentTracker = expandedContentTracker(request, totalItems);
        if (canUseBatchIndexing(exemplarIngestionEnabled, projectMetadata, allGroups)) {
            // Optimistically try to write every group as scalar ESCF columns in one pass, rather than first
            // scanning all groups to rule out non-scalar attributes/data points. If a later group turns out
            // ineligible, tryAddEscfBatches discards everything it built and returns false; we then fall
            // through to the doc-mode loop below for the whole request, exactly as if canUseBatchIndexing
            // had returned false in the first place.
            EscfArrayColumns arrayColumns = EscfArrayColumns.supportedBy(state.getMinTransportVersion());
            if (tryAddEscfBatches(bulkRequestBuilder, resourceGroups, expandedContentTracker, arrayColumns)) {
                logger.trace("built ESCF batches of [{}] data points", totalItems);
                return context;
            }
            logger.debug("targets are batch-indexed but a data point or attribute value is not expressible as ESCF columns");
        }

        MetricDocumentBuilder metricDocumentBuilder = new MetricDocumentBuilder(byteStringAccessor, defaultMappingHints);
        ExemplarDocumentBuilder exemplarDocumentBuilder = exemplarIngestionEnabled ? new ExemplarDocumentBuilder(byteStringAccessor) : null;
        // Resolving a layout parses the prefixed dimensions setting and compiles its matcher, so resolve each target index once per
        // request rather than once per group. Keyed by backing index name, or by data stream name when the data stream does not
        // exist yet; the two namespaces cannot collide.
        Map<String, TsidLayout> tsidLayouts = new HashMap<>();
        for (DataPointGroupingContext.DataPointGroup group : allGroups) {
            TsidLayout tsidLayout = resolveTsidLayout(projectMetadata, group, tsidLayouts);
            addIndexRequestDocMode(bulkRequestBuilder, metricDocumentBuilder, group, tsidLayout, expandedContentTracker);
        }
        if (exemplarDocumentBuilder != null) {
            int firstExemplarDocumentPosition = bulkRequestBuilder.numberOfActions();
            Set<ExemplarIdentity> exemplarIdentities = new HashSet<>();
            for (DataPointGroupingContext.DataPointGroup group : allGroups) {
                addExemplarIndexRequests(
                    bulkRequestBuilder,
                    exemplarDocumentBuilder,
                    group,
                    context,
                    projectMetadata,
                    tsidLayouts,
                    exemplarIdentities,
                    expandedContentTracker
                );
            }
            if (bulkRequestBuilder.numberOfActions() > firstExemplarDocumentPosition) {
                context.recordFirstExemplarDocument(firstExemplarDocumentPosition);
            }
        }

        return context;
    }

    boolean canUseBatchIndexing(
        boolean exemplarIngestionEnabled,
        ProjectMetadata projectMetadata,
        List<DataPointGroupingContext.DataPointGroup> groups
    ) {
        if (groups.isEmpty()) {
            return false;
        }
        if (exemplarIngestionEnabled && hasExemplars(groups)) {
            return false;
        }
        if (batchIndexingEnabled.isEnabled() == false || metricsBatchIndexingEnabled == false) {
            return false;
        }
        if (hasTooManyMetrics(groups)) {
            return false;
        }
        // Deliberately no data-dependent scalar-value check here: tryAddEscfBatches attempts the ESCF path
        // optimistically and falls back to doc-mode for the whole request if it turns out ineligible.
        Map<String, List<DataPointGroupingContext.DataPointGroup>> groupsByTarget = new HashMap<>();
        for (DataPointGroupingContext.DataPointGroup group : groups) {
            groupsByTarget.computeIfAbsent(group.targetIndex().index(), target -> new ArrayList<>()).add(group);
        }
        for (Map.Entry<String, List<DataPointGroupingContext.DataPointGroup>> entry : groupsByTarget.entrySet()) {
            DataStream dataStream = resolveDataStream(projectMetadata, entry.getKey());
            // Data stream not yet initialised → fall back to doc-mode so the first export creates it.
            if (dataStream == null) {
                return false;
            }
            // Bulk rejects pre-built batches when an ingest pipeline applies, so leave the request to doc-mode to run the pipelines.
            if (hasIngestPipelines(projectMetadata, entry.getKey())) {
                return false;
            }
            if (resolveEscfEligible(projectMetadata, dataStream, entry.getValue()) == false) {
                return false;
            }
        }
        return true;
    }

    static boolean hasExemplars(List<DataPointGroupingContext.DataPointGroup> groups) {
        for (DataPointGroupingContext.DataPointGroup group : groups) {
            for (DataPoint dataPoint : group.dataPoints()) {
                if (dataPoint.getExemplars().isEmpty() == false) {
                    return true;
                }
            }
        }
        return false;
    }

    static boolean hasTooManyMetrics(List<DataPointGroupingContext.DataPointGroup> groups) {
        Set<String> metricNames = new HashSet<>();
        for (DataPointGroupingContext.DataPointGroup group : groups) {
            for (DataPoint dataPoint : group.dataPoints()) {
                if (metricNames.add(dataPoint.getMetricName()) && metricNames.size() > MAX_METRICS_FOR_BATCH_INDEXING) {
                    return true;
                }
            }
        }
        return false;
    }

    // -------------------------------------------------------------------------
    // ESCF path
    // -------------------------------------------------------------------------

    /**
     * Optimistically attempts to write every group in {@code resourceGroups} as ESCF columns into one batch per
     * target index via an {@link OTLPMetricBatchWriter}, registering the resulting batches on
     * {@code bulkRequestBuilder} on success. Returns {@code false} without mutating {@code bulkRequestBuilder}
     * if any group turns out ineligible (a non-scalar attribute) —
     * {@link OTLPMetricBatchWriter#writeMetricRows} discovers this the moment it tries to write the
     * offending value, rather than this method scanning every group's data upfront. On failure, the
     * caller falls back to the doc-mode (XContent) path for the whole request.
     */
    private boolean tryAddEscfBatches(
        BulkRequestBuilder bulkRequestBuilder,
        Collection<DataPointGroupingContext.ResourceGroup> resourceGroups,
        ExpandedContentTracker expandedContentTracker,
        EscfArrayColumns arrayColumns
    ) throws IOException {
        // IndexRequests are only created and added to bulkRequestBuilder (and the batches only registered) once
        // every group has been written successfully, so a mid-batch failure leaves bulkRequestBuilder untouched
        // and safe to replay via doc-mode.
        try (OTLPMetricBatchWriter batchWriter = new OTLPMetricBatchWriter(bytesRefRecycler, defaultMappingHints, arrayColumns)) {
            for (DataPointGroupingContext.ResourceGroup resourceGroup : resourceGroups) {
                if (batchWriter.writeMetricRows(resourceGroup) == false) {
                    return false;
                }
            }

            Map<TargetIndex, EscfBatch> batches = batchWriter.build();
            boolean registered = false;
            try {
                List<OTLPMetricBatchWriter.MetricRow> rows = batchWriter.rows();
                // Guard against coordinator heap exhaustion on large fan-out OTLP exports (resource/scope
                // attributes copied into every row mean the batches can be significantly larger than the
                // incoming protobuf payload).
                // TODO: make this more granular, this only tracks the bytes after the explosion might have already happened
                long ramBytesUsed = 0;
                for (EscfBatch batch : batches.values()) {
                    ramBytesUsed += batch.ramBytesUsed();
                }
                int totalDataPoints = 0;
                for (OTLPMetricBatchWriter.MetricRow row : rows) {
                    totalDataPoints += row.dataPointCount();
                }
                expandedContentTracker.add(ramBytesUsed, rows.size(), totalDataPoints);

                for (OTLPMetricBatchWriter.MetricRow row : rows) {
                    Instant tsTimestamp = DataStream.getCanonicalTimestampBound(
                        Instant.ofEpochMilli(TimeUnit.NANOSECONDS.toMillis(row.timestampUnixNano()))
                    );
                    IndexRequest indexRequest = new IndexRequest(row.targetIndex().index()).opType(DocWriteRequest.OpType.CREATE)
                        .setRequireDataStream(true)
                        .setIncludeSourceOnError(false)
                        .setDynamicTemplates(row.dynamicTemplates())
                        .setDynamicTemplateParams(row.dynamicTemplateParams())
                        .setTimeSeriesTimestamp(tsTimestamp);
                    indexRequest.indexSource().setSourceRow(batches.get(row.targetIndex()), row.rowIndex(), XContentType.JSON);
                    bulkRequestBuilder.add(indexRequest);
                }

                // Register the pre-built batches, keyed by the name their items target. BatchModeRouter will scatter
                // each to shards and invoke ForIndexDimensions.indexShard(requests, batch), which calls
                // ColumnarTsidCalculator to derive _tsid column-major (no pre-set tsid required on the IndexRequests).
                // Ownership of the batches transfers to the bulk request here. OTLPMetricBatchWriter.close() is
                // a no-op after a successful build() (which transfers column ownership to the EscfBatches), so
                // closing the writer below does NOT close or invalidate the batches; ownership passes to the
                // bulk action, which releases them, and AbstractOTLPTransportAction releases them if the bulk is
                // rejected before the action takes them.
                Map<String, SourceBatch> preBuiltBatches = Maps.newHashMapWithExpectedSize(batches.size());
                for (Map.Entry<TargetIndex, EscfBatch> entry : batches.entrySet()) {
                    preBuiltBatches.put(entry.getKey().index(), entry.getValue());
                }
                bulkRequestBuilder.setPreBuiltBatches(preBuiltBatches);
                registered = true;
            } finally {
                if (registered == false) {
                    Releasables.close(batches.values());
                }
            }
        }
        return true;
    }

    // -------------------------------------------------------------------------
    // Doc-mode (XContent) path — unchanged from original implementation
    // -------------------------------------------------------------------------

    private void addIndexRequestDocMode(
        BulkRequestBuilder bulkRequestBuilder,
        MetricDocumentBuilder metricDocumentBuilder,
        DataPointGroupingContext.DataPointGroup dataPointGroup,
        TsidLayout tsidLayout,
        ExpandedContentTracker expandedContentTracker
    ) throws IOException {
        try (XContentBuilder xContentBuilder = XContentFactory.cborBuilder(new BytesStreamOutput())) {
            var dynamicTemplates = Maps.<String, String>newHashMapWithExpectedSize(dataPointGroup.dataPoints().size());
            var dynamicTemplateParams = Maps.<String, Map<String, String>>newHashMapWithExpectedSize(dataPointGroup.dataPoints().size());
            String dataStreamName = dataPointGroup.targetIndex().index();
            BytesRef tsid = metricDocumentBuilder.buildMetricDocument(
                xContentBuilder,
                dataPointGroup,
                dynamicTemplates,
                dynamicTemplateParams,
                tsidLayout
            );
            var indexRequest = new IndexRequest(dataStreamName).opType(DocWriteRequest.OpType.CREATE)
                .setRequireDataStream(true)
                .source(xContentBuilder)
                .setIncludeSourceOnError(false)
                .setDynamicTemplates(dynamicTemplates)
                .setDynamicTemplateParams(dynamicTemplateParams);
            if (tsidLayout.indexVersion().onOrAfter(IndexVersions.TSID_SINGLE_PREFIX_BYTE_FEATURE_FLAG)) {
                indexRequest.tsid(tsid);
            }
            expandedContentTracker.add(indexRequest, dataPointGroup.dataPoints().size());
            bulkRequestBuilder.add(indexRequest);
        }
    }

    /**
     * The tsid layout of the backing index the group's timestamp falls into, or that of the index the matching template would
     * create when the data stream does not exist yet. Resolved layouts are cached in {@code tsidLayouts} for the request.
     */
    private static TsidLayout resolveTsidLayout(
        ProjectMetadata projectMetadata,
        DataPointGroupingContext.DataPointGroup group,
        Map<String, TsidLayout> tsidLayouts
    ) {
        String dataStreamName = group.targetIndex().index();
        DataStream dataStream = resolveDataStream(projectMetadata, dataStreamName);
        if (dataStream == null) {
            return tsidLayoutForNewDataStream(projectMetadata, dataStreamName, tsidLayouts);
        }
        Instant ts = Instant.ofEpochMilli(group.getTimestampUnixNano() / 1_000_000L);
        Index index = dataStream.selectTimeSeriesWriteIndex(ts, projectMetadata);
        if (index == null) {
            index = dataStream.getWriteIndex();
        }
        return tsidLayoutForIndex(projectMetadata, index, tsidLayouts);
    }

    private static boolean resolveEscfEligible(
        ProjectMetadata projectMetadata,
        DataStream dataStream,
        List<DataPointGroupingContext.DataPointGroup> groups
    ) {
        // Determine which backing indices the batch actually targets based on document timestamps,
        // then verify each one supports ESCF (has dimensions and supports batch indexing). index.batch_indexing is deliberately
        // not checked: it only controls the conversion of JSON items in _bulk, not pre-built batches like the one built here.
        long[] timestamps = new long[groups.size()];
        for (int i = 0; i < groups.size(); i++) {
            timestamps[i] = groups.get(i).getTimestampUnixNano();
        }
        for (Index index : dataStream.selectTimeSeriesWriteIndices(timestamps, projectMetadata)) {
            IndexMetadata im = projectMetadata.getIndexSafe(index);
            if (im.getTimeSeriesDimensions().isEmpty() || IndexSettings.isBatchIndexingSupported(im.getSettings()) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether bulk would run a default or final pipeline for requests to {@code target}, resolved the same way bulk resolves them.
     */
    private static boolean hasIngestPipelines(ProjectMetadata projectMetadata, String target) {
        IndexRequest probe = new IndexRequest(target);
        IngestService.Pipelines pipelines = IngestService.resolvePipelines(probe, probe, projectMetadata, System.currentTimeMillis());
        return IngestService.NOOP_PIPELINE_NAME.equals(pipelines.defaultPipeline()) == false
            || IngestService.NOOP_PIPELINE_NAME.equals(pipelines.finalPipeline()) == false;
    }

    private void addExemplarIndexRequests(
        BulkRequestBuilder bulkRequestBuilder,
        ExemplarDocumentBuilder exemplarDocumentBuilder,
        DataPointGroupingContext.DataPointGroup dataPointGroup,
        DataPointGroupingContext context,
        ProjectMetadata projectMetadata,
        Map<String, TsidLayout> tsidLayouts,
        Set<ExemplarIdentity> exemplarIdentities,
        ExpandedContentTracker expandedContentTracker
    ) throws IOException {
        TargetIndex targetIndex = dataPointGroup.targetIndex().exemplarsTarget();
        if (targetIndex == null) {
            int exemplarCount = 0;
            for (DataPoint dataPoint : dataPointGroup.dataPoints()) {
                exemplarCount += dataPoint.getExemplars().size();
            }
            context.recordExemplarsWithoutTarget(exemplarCount);
            return;
        }
        String dataStreamName = targetIndex.index();
        TsidLayout tsidLayout = resolveTsidLayout(projectMetadata, dataStreamName, tsidLayouts);
        for (DataPoint dataPoint : dataPointGroup.dataPoints()) {
            if (dataPoint.getExemplars().isEmpty()) {
                continue;
            }
            BytesRef tsid = dataPointGroup.buildExemplarTsid(dataPoint.getMetricName(), tsidLayout);
            for (Exemplar exemplar : dataPoint.getExemplars()) {
                if (exemplar.getValueCase() == Exemplar.ValueCase.VALUE_NOT_SET) {
                    context.recordExemplarWithoutValue();
                    continue;
                }
                ExemplarIdentity identity = new ExemplarIdentity(
                    targetIndex.index(),
                    tsid,
                    TimeUnit.NANOSECONDS.toMillis(exemplar.getTimeUnixNano())
                );
                if (exemplarIdentities.add(identity) == false) {
                    context.recordDuplicateExemplar();
                    continue;
                }
                try (XContentBuilder xContentBuilder = XContentFactory.cborBuilder(new BytesStreamOutput())) {
                    exemplarDocumentBuilder.buildExemplarDocument(xContentBuilder, dataPointGroup, dataPoint, exemplar, targetIndex);
                    IndexRequest indexRequest = new IndexRequest(targetIndex.index()).opType(DocWriteRequest.OpType.CREATE)
                        .setRequireDataStream(true)
                        .source(xContentBuilder)
                        .setIncludeSourceOnError(false);
                    if (tsidLayout.indexVersion().onOrAfter(IndexVersions.TSID_SINGLE_PREFIX_BYTE_FEATURE_FLAG)) {
                        indexRequest.tsid(tsid);
                    }
                    // exemplars are not counted as data points
                    expandedContentTracker.add(indexRequest, 0);
                    bulkRequestBuilder.add(indexRequest);
                }
            }
        }
    }

    /**
     * The tsid layout of the data stream's write index, or that of the index the matching template would create when the data
     * stream does not exist yet. Resolved layouts are cached in {@code tsidLayouts} for the request.
     */
    private static TsidLayout resolveTsidLayout(
        ProjectMetadata projectMetadata,
        String dataStreamName,
        Map<String, TsidLayout> tsidLayouts
    ) {
        DataStream dataStream = resolveDataStream(projectMetadata, dataStreamName);
        if (dataStream != null && dataStream.getWriteIndex() != null) {
            return tsidLayoutForIndex(projectMetadata, dataStream.getWriteIndex(), tsidLayouts);
        }
        return tsidLayoutForNewDataStream(projectMetadata, dataStreamName, tsidLayouts);
    }

    /** The data stream with the given name, following a data stream alias to its write data stream, or {@code null}. */
    @Nullable
    private static DataStream resolveDataStream(ProjectMetadata projectMetadata, String dataStreamName) {
        DataStream dataStream = projectMetadata.dataStreams().get(dataStreamName);
        if (dataStream == null) {
            DataStreamAlias alias = projectMetadata.dataStreamAliases().get(dataStreamName);
            if (alias != null && alias.getWriteDataStream() != null) {
                dataStream = projectMetadata.dataStreams().get(alias.getWriteDataStream());
            }
        }
        return dataStream;
    }

    private static TsidLayout tsidLayoutForIndex(ProjectMetadata projectMetadata, Index index, Map<String, TsidLayout> tsidLayouts) {
        return tsidLayouts.computeIfAbsent(index.getName(), name -> TsidLayout.forIndex(projectMetadata.getIndexSafe(index)));
    }

    private static TsidLayout tsidLayoutForNewDataStream(
        ProjectMetadata projectMetadata,
        String dataStreamName,
        Map<String, TsidLayout> tsidLayouts
    ) {
        return tsidLayouts.computeIfAbsent(dataStreamName, name -> TsidLayout.forNewIndex(projectMetadata, name));
    }

    private record ExemplarIdentity(String index, BytesRef tsid, long timestamp) {}
}
