/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.aggregation;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionRequestBuilder;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.aggregations.Aggregation;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfigUtils;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry.ExtractorType;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorQueryContext;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorUtils;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

/**
 * Abstract class for aggregated data extractors, e.g. {@link RollupDataExtractor}
 */
abstract class AbstractAggregationDataExtractor implements DataExtractor {

    private static final Logger LOGGER = LogManager.getLogger(AbstractAggregationDataExtractor.class);

    protected final Client client;
    protected final AggregationDataExtractorContext context;
    private final DatafeedTimingStatsReporter timingStatsReporter;
    private final DatafeedSearchTelemetry searchTelemetry;
    private boolean hasNext;
    private volatile boolean isCancelled;
    private AggregationToJsonProcessor aggregationToJsonProcessor;
    private final ByteArrayOutputStream outputStream;
    private List<LinkedClusterState> lastLinkedClusterStates = List.of();

    AbstractAggregationDataExtractor(
        Client client,
        AggregationDataExtractorContext dataExtractorContext,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry
    ) {
        this.client = Objects.requireNonNull(client);
        this.context = Objects.requireNonNull(dataExtractorContext);
        this.timingStatsReporter = Objects.requireNonNull(timingStatsReporter);
        this.searchTelemetry = Objects.requireNonNull(searchTelemetry);
        this.hasNext = true;
        this.isCancelled = false;
        this.outputStream = new ByteArrayOutputStream();
    }

    @Override
    public boolean hasNext() {
        return hasNext;
    }

    @Override
    public boolean isCancelled() {
        return isCancelled;
    }

    @Override
    public void cancel() {
        LOGGER.debug("[{}] Data extractor received cancel request", context.jobId);
        isCancelled = true;
        hasNext = false;
    }

    @Override
    public void destroy() {
        cancel();
    }

    @Override
    public long getEndTime() {
        return context.queryContext.end;
    }

    @Override
    public Result next() throws IOException {
        if (hasNext() == false) {
            throw new NoSuchElementException();
        }

        SearchInterval searchInterval = new SearchInterval(context.queryContext.start, context.queryContext.end);
        if (aggregationToJsonProcessor == null) {
            InternalAggregations aggs = search();
            if (aggs == null) {
                searchTelemetry.recordSearchResults(ExtractorType.AGGREGATION, 0, null);
                hasNext = false;
                return new DataResult(searchInterval, Optional.empty(), lastLinkedClusterStates);
            }
            initAggregationProcessor(aggs);
        }

        outputStream.reset();
        // We can cancel immediately as we process whole date_histogram buckets at a time
        aggregationToJsonProcessor.writeAllDocsCancellable(_timestamp -> isCancelled, outputStream);
        searchTelemetry.recordSearchResults(ExtractorType.AGGREGATION, aggregationToJsonProcessor.getWrittenDocumentCount(), null);
        // We process the whole search. So, if we are chunking or not, we have nothing more to process given the current query
        hasNext = false;

        return new DataResult(
            searchInterval,
            // Every emitted document retains the time field (queueDocToWrite), so document count and
            // key-value count cross zero together; this gate matches the former getKeyValueCount() check.
            aggregationToJsonProcessor.getWrittenDocumentCount() > 0
                ? Optional.of(new ByteArrayInputStream(outputStream.toByteArray()))
                : Optional.empty(),
            lastLinkedClusterStates,
            countsDocuments() ? aggregationToJsonProcessor.getDocCounts() : Map.of()
        );
    }

    /** Returns {@code false} if the doc_count of the aggregation buckets is not the number of documents in the datafeed scope. */
    protected boolean countsDocuments() {
        return true;
    }

    private InternalAggregations search() {
        LOGGER.debug("[{}] Executing aggregated search", context.jobId);
        ActionRequestBuilder<SearchRequest, SearchResponse> searchRequest = buildSearchRequest(buildBaseSearchSource());
        assert searchRequest.request().allowPartialSearchResults() == false;
        SearchResponse searchResponse;
        try {
            searchResponse = executeSearchRequest(client, context.queryContext, searchRequest);
        } catch (SkippedClustersException e) {
            lastLinkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                lastLinkedClusterStates,
                e.getLinkedClusterStates()
            );
            // Re-throw the original ResourceNotFoundException so callers and exception unwrappers
            // see the same type and HTTP status as before this wrapper was introduced.
            throw e.getResourceNotFoundException();
        }
        try {
            LOGGER.debug("[{}] Search response was obtained", context.jobId);
            timingStatsReporter.reportSearchDuration(searchResponse.getTook());
            lastLinkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                lastLinkedClusterStates,
                DataExtractorUtils.extractLinkedClusterStates(searchResponse)
            );
            return validateAggs(searchResponse.getAggregations());
        } finally {
            searchResponse.decRef();
        }
    }

    @Override
    public List<LinkedClusterState> getLinkedClusterStates() {
        return lastLinkedClusterStates;
    }

    private void initAggregationProcessor(InternalAggregations aggs) throws IOException {
        aggregationToJsonProcessor = new AggregationToJsonProcessor(
            context.queryContext.timeField,
            context.fields,
            context.includeDocCount,
            context.queryContext.start,
            null
        );
        aggregationToJsonProcessor.process(aggs);
    }

    static SearchResponse executeSearchRequest(
        Client client,
        DataExtractorQueryContext context,
        ActionRequestBuilder<SearchRequest, SearchResponse> searchRequestBuilder
    ) {
        SearchResponse searchResponse = ClientHelper.executeWithHeaders(
            context.headers,
            ClientHelper.ML_ORIGIN,
            client,
            searchRequestBuilder::get
        );
        boolean success = false;
        try {
            DataExtractorUtils.checkForSkippedClusters(searchResponse);
            success = true;
        } catch (ResourceNotFoundException e) {
            // Extract cluster states before the response is released so the caller can propagate
            // them to CrossClusterSearchStats even though extraction is about to fail.
            List<LinkedClusterState> states = DataExtractorUtils.extractLinkedClusterStates(searchResponse);
            throw new SkippedClustersException(e, states);
        } finally {
            if (success == false) {
                searchResponse.decRef();
            }
        }
        return searchResponse;
    }

    private SearchSourceBuilder buildBaseSearchSource() {
        // For derivative aggregations the first bucket will always be null
        // so query one extra histogram bucket back and hope there is data
        // in that bucket
        long histogramSearchStartTime = Math.max(
            0,
            context.queryContext.start - DatafeedConfigUtils.getHistogramIntervalMillis(context.aggs)
        );

        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder().size(0)
            .query(
                DataExtractorUtils.wrapInTimeRangeQuery(
                    context.queryContext.query,
                    context.queryContext.timeField,
                    histogramSearchStartTime,
                    context.queryContext.end
                )
            );

        if (context.queryContext.runtimeMappings.isEmpty() == false) {
            searchSourceBuilder.runtimeMappings(context.queryContext.runtimeMappings);
        }
        context.aggs.getAggregatorFactories().forEach(searchSourceBuilder::aggregation);
        context.aggs.getPipelineAggregatorFactories().forEach(searchSourceBuilder::aggregation);
        return searchSourceBuilder;
    }

    protected abstract ActionRequestBuilder<SearchRequest, SearchResponse> buildSearchRequest(SearchSourceBuilder searchRequestBuilder);

    private static InternalAggregations validateAggs(@Nullable InternalAggregations aggs) {
        if (aggs == null) {
            return null;
        }
        List<InternalAggregation> aggsAsList = aggs.asList();
        if (aggsAsList.isEmpty()) {
            return null;
        }
        if (aggsAsList.size() > 1) {
            throw new IllegalArgumentException(
                "Multiple top level aggregations not supported; found: " + aggsAsList.stream().map(Aggregation::getName).toList()
            );
        }

        return aggs;
    }

    public AggregationDataExtractorContext getContext() {
        return context;
    }

    @Override
    public DataSummary getSummary() {
        ActionRequestBuilder<SearchRequest, SearchResponse> searchRequestBuilder = buildSearchRequest(
            DataExtractorUtils.getSearchSourceBuilderForSummary(context.queryContext)
        );
        SearchResponse searchResponse;
        try {
            searchResponse = executeSearchRequest(client, context.queryContext, searchRequestBuilder);
        } catch (SkippedClustersException e) {
            lastLinkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                lastLinkedClusterStates,
                e.getLinkedClusterStates()
            );
            throw e.getResourceNotFoundException();
        }
        try {
            LOGGER.debug("[{}] Aggregating Data summary response was obtained", context.jobId);
            timingStatsReporter.reportSearchDuration(searchResponse.getTook());
            return DataExtractorUtils.getDataSummary(searchResponse);
        } finally {
            searchResponse.decRef();
        }
    }
}
