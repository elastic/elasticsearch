/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.action.datafeed;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.cluster.routing.allocation.mapper.DataTierFieldMapper;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.ml.action.PreviewDatafeedAction;
import org.elasticsearch.xpack.core.ml.datafeed.ChunkingConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedJobValidator;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedTimingStats;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.core.ml.utils.Intervals;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.cloud.CloudCredential;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager;
import org.elasticsearch.xpack.ml.MachineLearningExtensionHolder;
import org.elasticsearch.xpack.ml.datafeed.DatafeedProjectRoutingDiagnostics;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.persistence.DatafeedConfigProvider;
import org.elasticsearch.xpack.ml.job.persistence.JobConfigProvider;

import java.io.InputStream;
import java.util.Date;
import java.util.Map;
import java.util.Optional;

import static org.elasticsearch.xpack.core.ClientHelper.ML_ORIGIN;
import static org.elasticsearch.xpack.core.ClientHelper.executeWithHeadersAsync;
import static org.elasticsearch.xpack.ml.MachineLearning.UTILITY_THREAD_POOL_NAME;
import static org.elasticsearch.xpack.ml.utils.SecondaryAuthorizationUtils.useSecondaryAuthIfAvailable;

public class TransportPreviewDatafeedAction extends HandledTransportAction<PreviewDatafeedAction.Request, PreviewDatafeedAction.Response> {

    private final ThreadPool threadPool;
    private final Client client;
    private final ClusterService clusterService;
    private final JobConfigProvider jobConfigProvider;
    private final DatafeedConfigProvider datafeedConfigProvider;
    private final NamedXContentRegistry xContentRegistry;
    private final SecurityContext securityContext;
    private final CrossProjectModeDecider crossProjectModeDecider;
    private final CloudCredentialManager cloudCredentialManager;

    @Inject
    public TransportPreviewDatafeedAction(
        Settings settings,
        ThreadPool threadPool,
        TransportService transportService,
        ActionFilters actionFilters,
        Client client,
        ClusterService clusterService,
        JobConfigProvider jobConfigProvider,
        DatafeedConfigProvider datafeedConfigProvider,
        NamedXContentRegistry xContentRegistry,
        MachineLearningExtensionHolder machineLearningExtensionHolder
    ) {
        super(
            PreviewDatafeedAction.NAME,
            transportService,
            actionFilters,
            PreviewDatafeedAction.Request::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        this.threadPool = threadPool;
        this.client = client;
        this.clusterService = clusterService;
        this.jobConfigProvider = jobConfigProvider;
        this.datafeedConfigProvider = datafeedConfigProvider;
        this.xContentRegistry = xContentRegistry;
        this.securityContext = XPackSettings.SECURITY_ENABLED.get(settings)
            ? new SecurityContext(settings, threadPool.getThreadContext())
            : null;
        this.crossProjectModeDecider = new CrossProjectModeDecider(settings);
        this.cloudCredentialManager = machineLearningExtensionHolder.isEmpty()
            ? new CloudCredentialManager.Noop()
            : machineLearningExtensionHolder.getMachineLearningExtension().getCloudCredentialManager();
    }

    @Override
    protected void doExecute(Task task, PreviewDatafeedAction.Request request, ActionListener<PreviewDatafeedAction.Response> listener) {
        TaskId parentTaskId = new TaskId(clusterService.localNode().getId(), task.getId());
        ActionListener<DatafeedConfig> datafeedConfigActionListener = listener.delegateFailureAndWrap((delegate, datafeedConfig) -> {
            try {
                validateEsqlDatafeedEnabled(datafeedConfig, clusterService.state());
            } catch (ElasticsearchStatusException e) {
                delegate.onFailure(e);
                return;
            }
            if (request.getJobConfig() != null) {
                previewDatafeed(parentTaskId, datafeedConfig, request.getJobConfig().build(new Date()), request, delegate);
                return;
            }
            jobConfigProvider.getJob(
                datafeedConfig.getJobId(),
                parentTaskId,
                delegate.delegateFailureAndWrap(
                    (l, jobBuilder) -> previewDatafeed(parentTaskId, datafeedConfig, jobBuilder.build(), request, l)
                )
            );
        });
        if (request.getDatafeedConfig() != null) {
            datafeedConfigActionListener.onResponse(request.getDatafeedConfig());
        } else {
            datafeedConfigProvider.getDatafeedConfig(
                request.getDatafeedId(),
                parentTaskId,
                datafeedConfigActionListener.delegateFailureAndWrap((l, builder) -> l.onResponse(builder.build()))
            );
        }
    }

    static void validateEsqlDatafeedEnabled(DatafeedConfig datafeedConfig, ClusterState state) {
        DatafeedEsqlGates.validateEsqlDatafeedEnabled(
            datafeedConfig,
            state,
            Messages.DATAFEED_ESQL_PREVIEW_UPGRADE_IN_PROGRESS,
            Messages.DATAFEED_ESQL_PREVIEW_DISABLED
        );
    }

    private void previewDatafeed(
        TaskId parentTaskId,
        DatafeedConfig datafeedConfig,
        Job job,
        PreviewDatafeedAction.Request request,
        ActionListener<PreviewDatafeedAction.Response> listener
    ) {
        // reject configs that can't be run (for example aggregations without a summary count field) with a bad request instead of failing
        // later when creating the extractor
        try {
            DatafeedJobValidator.validate(datafeedConfig, job, xContentRegistry);
        } catch (ElasticsearchStatusException e) {
            listener.onFailure(e);
            return;
        }

        // The datafeed preview runs in its own context with the provided
        // headers for auth. When security is not enabled the context
        // preserving listener is required to restore the request/response
        // headers. If security is enabled the context wrapping done in
        // SecondaryAuthorizationUtils::useSecondaryAuthIfAvailable is
        // sufficient to preserve the context.
        var responseHeaderPreservingListener = ContextPreservingActionListener.wrapPreservingContext(
            listener,
            threadPool.getThreadContext()
        );

        final QueryBuilder extraFilters = request.getStartTime().isPresent() || request.getEndTime().isPresent()
            ? null
            : QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery(DataTierFieldMapper.NAME, "data_frozen", "data_cold"));

        DatafeedConfig.Builder previewDatafeedBuilder = buildPreviewDatafeed(datafeedConfig);
        useSecondaryAuthIfAvailable(securityContext, () -> {
            previewDatafeedBuilder.setHeaders(
                ClientHelper.getPersistableSafeSecurityHeaders(threadPool.getThreadContext(), clusterService.state())
            );
            // Preview uses the caller's cloud credential, not the datafeed's persisted minted key (same as
            // overwriting stored security headers with the previewing user's headers).
            previewDatafeedBuilder.setCloudInternalCredential(null);
            // NB: this is using the client from the transport layer, NOT the internal client.
            // This is important because it means the datafeed search will fail if the user
            // requesting the preview doesn't have permission to search the relevant indices.
            DatafeedConfig previewDatafeedConfig = previewDatafeedBuilder.build();
            // Apply cross-project search mode to IndicesOptions before creating the factory.
            // Preview runs under the caller's live credential (not the stored config envelope).
            final CloudCredential callerCredential = cloudCredentialManager.extractCloudManagedCredential(threadPool.getThreadContext());
            DatafeedConfig effectiveDatafeedConfig = DatafeedConfig.withCrossProjectModeIfEnabled(
                previewDatafeedConfig,
                crossProjectModeDecider,
                isCrossProjectPreviewAllowed(request, datafeedConfig, callerCredential != null)
            );
            final Client previewClient = cloudCredentialManager.wrapClient(
                new ParentTaskAssigningClient(client, parentTaskId),
                callerCredential
            );
            DataExtractorFactory.create(
                previewClient,
                cloudCredentialManager,
                effectiveDatafeedConfig,
                extraFilters,
                job,
                xContentRegistry,
                // Fake DatafeedTimingStatsReporter that does not have access to results index
                new DatafeedTimingStatsReporter(new DatafeedTimingStats(datafeedConfig.getJobId()), (ts, refreshPolicy, listener1) -> {}),
                DatafeedSearchTelemetry.NOOP,
                enrichProjectRoutingFailure(responseHeaderPreservingListener, effectiveDatafeedConfig).delegateFailure(
                    (l, dataExtractorFactory) -> isDateNanos(
                        previewClient,
                        effectiveDatafeedConfig,
                        job.getDataDescription().getTimeField(),
                        l.delegateFailure(
                            (l2, isDateNanos) -> runPreview(effectiveDatafeedConfig, dataExtractorFactory, request, isDateNanos, l2)
                        )
                    )
                )
            );
        });
    }

    /** Words a no-matching-project failure as start does. Visible for testing. */
    static ActionListener<PreviewDatafeedAction.Response> enrichProjectRoutingFailure(
        ActionListener<PreviewDatafeedAction.Response> listener,
        DatafeedConfig datafeed
    ) {
        return listener.delegateResponse(
            (l, e) -> l.onFailure(
                DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject(
                    datafeed.getId(),
                    datafeed.getProjectRouting(),
                    e,
                    DatafeedProjectRoutingDiagnostics.Action.PREVIEW
                )
            )
        );
    }

    private void runPreview(
        DatafeedConfig datafeed,
        DataExtractorFactory dataExtractorFactory,
        PreviewDatafeedAction.Request request,
        boolean isDateNanos,
        ActionListener<PreviewDatafeedAction.Response> listener
    ) {
        final long start = request.getStartTime().orElse(0);
        final long end = resolvePreviewEndTime(request, isDateNanos, datafeed, dataExtractorFactory.timeBucketMillis());
        if (isEmptyEsqlPreviewWindow(datafeed, start, end)) {
            listener.onResponse(new PreviewDatafeedAction.Response(new BytesArray("[]")));
            return;
        }
        DataExtractor dataExtractor = dataExtractorFactory.newExtractor(start, end);
        threadPool.executor(UTILITY_THREAD_POOL_NAME).execute(() -> previewDatafeed(dataExtractor, listener));
    }

    /**
     * Whether the date_nanos cap in {@link #resolvePreviewEndTime} left an ES|QL window that ends before it starts, which
     * the extractor factory rejects. Visible for testing.
     */
    static boolean isEmptyEsqlPreviewWindow(DatafeedConfig datafeed, long start, long end) {
        return datafeed.getEsqlQuery() != null && start > end;
    }

    /**
     * {@code describedBucketMs} is the bucket interval DESCRIBE reported for the ES|QL time column, 0 when the rows keep source
     * timestamps. Visible for testing.
     */
    static long resolvePreviewEndTime(
        PreviewDatafeedAction.Request request,
        boolean isDateNanos,
        DatafeedConfig datafeed,
        long describedBucketMs
    ) {
        long cap = isDateNanos ? DateUtils.MAX_NANOSECOND_INSTANT.toEpochMilli() : Long.MAX_VALUE;
        if (request.getEndTime().isPresent() == false) {
            return cap;
        }
        long end = request.getEndTime().getAsLong();
        if (describedBucketMs <= 0) {
            // Raw ES|QL still needs the date_nanos cap; DSL keeps the requested end.
            return datafeed.getEsqlQuery() != null ? Math.min(end, cap) : end;
        }
        // A bucketed ES|QL datafeed emits one row per DESCRIBE-interval bucket, stamped with the bucket start, and the
        // extractor factory floors the window end so an open bucket is never extracted. A preview is a
        // diagnostic view of the requested range, so round the end up to keep the bucket containing it
        // (otherwise a range that ends or sits inside a single bucket previews as empty even though it has data).
        long alignedEnd = Intervals.alignToCeil(end, describedBucketMs);
        // alignToCeil overflows (wraps negative) near Long.MAX_VALUE and may exceed the date_nanos max.
        return (alignedEnd < end || alignedEnd > cap) ? cap : alignedEnd;
    }

    /**
     * Whether preview may promote {@link DatafeedConfig} to cross-project {@link org.elasticsearch.action.support.IndicesOptions}.
     * Persisted-ID preview requires a stored UIAM envelope (runtime parity); inline preview requires only a cloud caller.
     */
    static boolean isCrossProjectPreviewAllowed(
        PreviewDatafeedAction.Request request,
        DatafeedConfig persistedConfig,
        boolean hasCallerCloudCredential
    ) {
        if (hasCallerCloudCredential == false) {
            return false;
        }
        if (request.getDatafeedConfig() != null) {
            return true;
        }
        return persistedConfig.getCloudInternalCredential() != null;
    }

    /**
     * Visible for testing
     */
    static DatafeedConfig.Builder buildPreviewDatafeed(DatafeedConfig datafeed) {

        // Since we only want a preview, it's worth limiting the cost
        // of the search in the case of non-aggregated datafeeds.
        // We do so by setting auto-chunking. This ensures to find
        // a sensible time range with enough data to preview.
        // When aggregations are present, it's best to comply with
        // what the datafeed is set to do as it can reveal problems with
        // the datafeed config (e.g. a chunking config that would hit circuit-breakers).
        DatafeedConfig.Builder previewDatafeed = new DatafeedConfig.Builder(datafeed);
        if (datafeed.hasAggregations() == false) {
            previewDatafeed.setChunkingConfig(ChunkingConfig.newAuto());
        }
        return previewDatafeed;
    }

    private void isDateNanos(Client previewClient, DatafeedConfig datafeed, String timeField, ActionListener<Boolean> listener) {
        if (datafeed.getEsqlQuery() != null) {
            // ES|QL datafeeds have no backing index for field caps; treat time as date_nanos-capable so the
            // default preview end is MAX_NANOSECOND_INSTANT.
            listener.onResponse(true);
            return;
        }
        executeWithHeadersAsync(
            datafeed.getHeaders(),
            ML_ORIGIN,
            previewClient,
            TransportFieldCapabilitiesAction.TYPE,
            buildDateNanosFieldCapsRequest(datafeed, timeField),
            listener.delegateFailureAndWrap((l, fieldCapsResponse) -> l.onResponse(timeFieldIsDateNanos(fieldCapsResponse, timeField)))
        );
    }

    static FieldCapabilitiesRequest buildDateNanosFieldCapsRequest(DatafeedConfig datafeed, String timeField) {
        FieldCapabilitiesRequest fieldCapabilitiesRequest = new FieldCapabilitiesRequest();
        fieldCapabilitiesRequest.indices(datafeed.getIndices().toArray(new String[0]));
        IndicesOptions indicesOptions = datafeed.getIndicesOptions() != null
            ? datafeed.getIndicesOptions()
            : SearchRequest.DEFAULT_INDICES_OPTIONS;
        fieldCapabilitiesRequest.indicesOptions(indicesOptions);
        if (indicesOptions.resolveCrossProjectIndexExpression()) {
            // Cross-project field-caps resolution is validated on the coordinator whenever the request runs in
            // cross-project mode; that validation relies on the per-project resolution map, which is only collected
            // when includeResolvedTo is set. Omitting it leaves the map empty and trips a node-fatal assertion for
            // explicitly qualified expressions (e.g. linked_project:foo-*), so we mirror the data-extractor request.
            fieldCapabilitiesRequest.includeResolvedTo(true);
        }
        fieldCapabilitiesRequest.fields(timeField);
        return fieldCapabilitiesRequest;
    }

    /**
     * Whether field caps report {@code timeField} as {@link DateFieldMapper#DATE_NANOS_CONTENT_TYPE} only.
     * If the field is missing from the response, returns {@code false} (including Date and mixed mappings).
     */
    static boolean timeFieldIsDateNanos(FieldCapabilitiesResponse fieldCapsResponse, String timeField) {
        Map<String, FieldCapabilities> fieldTypes = fieldCapsResponse.getField(timeField);
        return fieldTypes != null && fieldTypes.containsKey(DateFieldMapper.DATE_NANOS_CONTENT_TYPE);
    }

    /**
     * Visible for testing
     */
    static void previewDatafeed(DataExtractor dataExtractor, ActionListener<PreviewDatafeedAction.Response> listener) {
        try {
            // An extractor over a window with nothing to extract reports hasNext() == false and next() would throw
            // NoSuchElementException (a 500); an empty window previews as an empty array.
            Optional<InputStream> inputStream = dataExtractor.hasNext() ? dataExtractor.next().data() : Optional.empty();
            // Extractors write JSON objects separated only by whitespace; preview returns them as one array.
            try (XContentBuilder builder = JsonXContent.contentBuilder()) {
                builder.startArray();
                if (inputStream.isPresent()) {
                    try (
                        XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, inputStream.get())
                    ) {
                        while (parser.nextToken() != null) {
                            if (parser.currentToken() != XContentParser.Token.START_OBJECT) {
                                throw new IllegalStateException("expected a JSON object but found [" + parser.currentToken() + "]");
                            }
                            builder.copyCurrentStructure(parser);
                        }
                    }
                }
                builder.endArray();
                listener.onResponse(new PreviewDatafeedAction.Response(BytesReference.bytes(builder)));
            }
        } catch (Exception e) {
            listener.onFailure(e);
        } finally {
            dataExtractor.destroy();
        }
    }
}
