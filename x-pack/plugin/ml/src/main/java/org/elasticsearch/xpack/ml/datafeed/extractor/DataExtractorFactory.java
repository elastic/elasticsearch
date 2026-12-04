/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.license.RemoteClusterLicenseChecker;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.utils.ExceptionsHelper;
import org.elasticsearch.xpack.core.rollup.action.GetRollupIndexCapsAction;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.aggregation.AggregatedSearchRequestBuilder;
import org.elasticsearch.xpack.ml.datafeed.extractor.aggregation.AggregationDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.aggregation.CompositeAggregationDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.aggregation.RollupDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.chunked.ChunkedDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlRowLimit;
import org.elasticsearch.xpack.ml.datafeed.extractor.scroll.ScrollDataExtractorFactory;

public interface DataExtractorFactory {

    DataExtractor newExtractor(long start, long end);

    default void excludeProject(String projectAlias) {}

    default void includeProject(String projectAlias) {}

    /**
     * The length in milliseconds of the bucket the extracted time values are floored to (aggregating ES|QL), or 0 when they are
     * source timestamps. A restart then resumes after the last fully emitted bucket instead of at the last record time.
     */
    default long timeBucketMillis() {
        return 0;
    }

    /** The most rows an ES|QL extractor from this factory gets back for one query. A result with this many rows is truncated. */
    default long esqlRowLimit() {
        return EsqlDataExtractor.INJECTED_ROW_LIMIT;
    }

    /**
     * Creates a {@code DataExtractorFactory} for the given datafeed-job combination.
     * <p>
     * Note: Callers should apply cross-project search (CPS) mode to the datafeed's IndicesOptions
     * before calling this method using {@link DatafeedConfig#withCrossProjectModeIfEnabled}.
     * <p>
     * When {@link DatafeedConfig#getEsqlQuery()} is set, routing uses {@link EsqlDataExtractorFactory}
     * before rollup index-cap lookup. That path adds {@code extraFilters} to the ES|QL request filter, does not record
     * {@link DatafeedSearchTelemetry}, and does not run the DSL rollup/scroll factory probes used at start. It runs one
     * {@code DESCRIBE}.
     */
    static void create(
        Client client,
        CloudCredentialManager cloudCredentialManager,
        DatafeedConfig datafeed,
        QueryBuilder extraFilters,
        Job job,
        NamedXContentRegistry xContentRegistry,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry,
        ActionListener<DataExtractorFactory> listener
    ) {
        create(
            client,
            cloudCredentialManager,
            datafeed,
            extraFilters,
            job,
            xContentRegistry,
            timingStatsReporter,
            searchTelemetry,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    /** As above, with the ES|QL row limit that ES|QL datafeeds read from the cluster settings. */
    static void create(
        Client client,
        CloudCredentialManager cloudCredentialManager,
        DatafeedConfig datafeed,
        QueryBuilder extraFilters,
        Job job,
        NamedXContentRegistry xContentRegistry,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry,
        EsqlRowLimit rowLimit,
        ActionListener<DataExtractorFactory> listener
    ) {
        final Client searchClient = cloudCredentialManager.wrapClient(client, datafeed.getCloudInternalCredential());

        ActionListener<DataExtractorFactory> factoryHandler = listener.delegateFailureAndWrap(
            (l, factory) -> l.onResponse(
                datafeed.getChunkingConfig().isEnabled()
                    ? new ChunkedDataExtractorFactory(datafeed, job, xContentRegistry, factory)
                    : factory
            )
        );

        if (datafeed.getEsqlQuery() != null) {
            EsqlDataExtractorFactory.create(searchClient, datafeed, job, timingStatsReporter, extraFilters, rowLimit, factoryHandler);
            return;
        }

        final boolean hasAggs = datafeed.hasAggregations();
        final boolean isComposite = hasAggs && datafeed.hasCompositeAgg(xContentRegistry);
        ActionListener<GetRollupIndexCapsAction.Response> getRollupIndexCapsActionHandler = ActionListener.wrap(
            response -> handleRollupIndexCapsResponse(
                response,
                searchClient,
                datafeed,
                extraFilters,
                job,
                xContentRegistry,
                timingStatsReporter,
                searchTelemetry,
                hasAggs,
                isComposite,
                listener,
                factoryHandler
            ),
            e -> handleRollupIndexCapsFailure(e, datafeed, listener)
        );

        if (RemoteClusterLicenseChecker.containsRemoteIndex(datafeed.getIndices())) {
            // If we have remote indices in the data feed, don't bother checking for rollup support
            // Rollups + CCS is not supported
            getRollupIndexCapsActionHandler.onResponse(new GetRollupIndexCapsAction.Response());
        } else {
            ClientHelper.executeAsyncWithOrigin(
                client,
                ClientHelper.ML_ORIGIN,
                GetRollupIndexCapsAction.INSTANCE,
                new GetRollupIndexCapsAction.Request(datafeed.getIndices().toArray(new String[0]), datafeed.getIndicesOptions()),
                getRollupIndexCapsActionHandler
            );
        }
    }

    private static void handleRollupIndexCapsResponse(
        GetRollupIndexCapsAction.Response response,
        Client searchClient,
        DatafeedConfig datafeed,
        QueryBuilder extraFilters,
        Job job,
        NamedXContentRegistry xContentRegistry,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry,
        boolean hasAggs,
        boolean isComposite,
        ActionListener<DataExtractorFactory> listener,
        ActionListener<DataExtractorFactory> factoryHandler
    ) {
        final boolean hasRollup = response.getJobs().isEmpty() == false;
        if (hasRollup && hasAggs == false) {
            listener.onFailure(new IllegalArgumentException("Aggregations are required when using Rollup indices"));
            return;
        }
        if (hasAggs == false) {
            ScrollDataExtractorFactory.create(
                searchClient,
                datafeed,
                extraFilters,
                job,
                xContentRegistry,
                timingStatsReporter,
                searchTelemetry,
                factoryHandler
            );
            return;
        }
        if (hasRollup && datafeed.getRuntimeMappings().isEmpty() == false) {
            // TODO Rollup V2 will support runtime fields
            listener.onFailure(
                new IllegalArgumentException(
                    "The datafeed has runtime_mappings defined, runtime fields are not supported in rollup searches"
                )
            );
            return;
        }
        if (isComposite) {
            createCompositeAggregationFactory(
                searchClient,
                datafeed,
                extraFilters,
                job,
                xContentRegistry,
                timingStatsReporter,
                searchTelemetry,
                hasRollup,
                listener,
                factoryHandler
            );
            return;
        }

        createAggregationOrRollupFactory(
            searchClient,
            datafeed,
            extraFilters,
            job,
            xContentRegistry,
            timingStatsReporter,
            searchTelemetry,
            hasRollup,
            response,
            factoryHandler
        );
    }

    private static void createCompositeAggregationFactory(
        Client searchClient,
        DatafeedConfig datafeed,
        QueryBuilder extraFilters,
        Job job,
        NamedXContentRegistry xContentRegistry,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry,
        boolean hasRollup,
        ActionListener<DataExtractorFactory> listener,
        ActionListener<DataExtractorFactory> factoryHandler
    ) {
        String[] indices = datafeed.getIndices().toArray(new String[0]);
        AggregatedSearchRequestBuilder aggregatedSearchRequestBuilder = hasRollup
            ? RollupDataExtractorFactory.requestBuilder(searchClient, indices)
            : AggregationDataExtractorFactory.requestBuilder(searchClient, indices);
        final DataExtractorFactory dataExtractorFactory = new CompositeAggregationDataExtractorFactory(
            searchClient,
            datafeed,
            extraFilters,
            job,
            xContentRegistry,
            timingStatsReporter,
            searchTelemetry,
            aggregatedSearchRequestBuilder
        );
        if (datafeed.getChunkingConfig().isManual()) {
            factoryHandler.onResponse(dataExtractorFactory);
        } else {
            listener.onResponse(dataExtractorFactory);
        }
    }

    private static void createAggregationOrRollupFactory(
        Client searchClient,
        DatafeedConfig datafeed,
        QueryBuilder extraFilters,
        Job job,
        NamedXContentRegistry xContentRegistry,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry,
        boolean hasRollup,
        GetRollupIndexCapsAction.Response response,
        ActionListener<DataExtractorFactory> factoryHandler
    ) {
        if (hasRollup) {
            RollupDataExtractorFactory.create(
                searchClient,
                datafeed,
                extraFilters,
                job,
                response.getJobs(),
                xContentRegistry,
                timingStatsReporter,
                searchTelemetry,
                factoryHandler
            );
            return;
        }
        factoryHandler.onResponse(
            new AggregationDataExtractorFactory(
                searchClient,
                datafeed,
                extraFilters,
                job,
                xContentRegistry,
                timingStatsReporter,
                searchTelemetry
            )
        );
    }

    private static void handleRollupIndexCapsFailure(Exception e, DatafeedConfig datafeed, ActionListener<DataExtractorFactory> listener) {
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        if (cause instanceof IndexNotFoundException notFound) {
            listener.onFailure(
                new ResourceNotFoundException(
                    "datafeed [" + datafeed.getId() + "] cannot retrieve data because index " + notFound.getIndex() + " does not exist"
                )
            );
        } else {
            listener.onFailure(e);
        }
    }
}
