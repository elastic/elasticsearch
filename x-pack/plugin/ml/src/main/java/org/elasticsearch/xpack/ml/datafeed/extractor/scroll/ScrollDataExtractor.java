/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.scroll;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionRequestBuilder;
import org.elasticsearch.action.search.ClearScrollRequest;
import org.elasticsearch.action.search.ClearScrollResponse;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchScrollRequestBuilder;
import org.elasticsearch.action.search.TransportClearScrollAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.StoredFieldsContext;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry.ExtractorType;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorUtils;
import org.elasticsearch.xpack.ml.extractor.ExtractedField;
import org.elasticsearch.xpack.ml.extractor.SourceSupplier;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * An implementation that extracts data from elasticsearch using search and scroll on a client.
 * It supports safe and responsive cancellation by continuing the scroll until a new timestamp
 * is seen.
 * Note that this class is NOT thread-safe.
 */
class ScrollDataExtractor implements DataExtractor {

    private static final TimeValue SCROLL_TIMEOUT = new TimeValue(30, TimeUnit.MINUTES);

    private static final Logger logger = LogManager.getLogger(ScrollDataExtractor.class);

    private final Client client;
    private final ScrollDataExtractorContext context;
    private final DatafeedTimingStatsReporter timingStatsReporter;
    private final DatafeedSearchTelemetry searchTelemetry;
    private final ScrollDataExtractorFactory factory;
    private String scrollId;
    private boolean isCancelled;
    private boolean hasNext;
    private Long timestampOnCancel;
    protected Long lastTimestamp;
    private boolean searchHasShardFailure;
    private List<LinkedClusterState> lastLinkedClusterStates = List.of();
    private final List<String> failedClearScrollIds = new ArrayList<>();
    private boolean fullPagePending;
    private Map<Long, DocCounts> batchDocCounts = Map.of();
    private final int scrollPageSize;

    ScrollDataExtractor(
        Client client,
        ScrollDataExtractorContext dataExtractorContext,
        DatafeedTimingStatsReporter timingStatsReporter,
        DatafeedSearchTelemetry searchTelemetry,
        ScrollDataExtractorFactory factory
    ) {
        this.client = Objects.requireNonNull(client);
        this.context = Objects.requireNonNull(dataExtractorContext);
        this.timingStatsReporter = Objects.requireNonNull(timingStatsReporter);
        this.searchTelemetry = Objects.requireNonNull(searchTelemetry);
        this.factory = Objects.requireNonNull(factory);
        hasNext = true;
        searchHasShardFailure = false;
        this.scrollPageSize = dataExtractorContext.scrollSize;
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
        logger.trace("[{}] Data extractor received cancel request", context.jobId);
        isCancelled = true;
    }

    @Override
    public void destroy() {
        cancel();
        clearScroll();
        List<String> scrollIdsToRetry = List.copyOf(failedClearScrollIds);
        failedClearScrollIds.clear();
        // Second attempt for those same ids before handing off to the factory.
        for (String orphanedScrollId : scrollIdsToRetry) {
            clearScrollLoggingExceptions(orphanedScrollId);
        }
        // Transfer any IDs that still couldn't be cleared (e.g. due to ongoing network disruption)
        // to the long-lived factory so they can be retried when the next extractor connects.
        if (failedClearScrollIds.isEmpty() == false) {
            factory.addOrphanedScrollIds(List.copyOf(failedClearScrollIds));
            failedClearScrollIds.clear();
        }
        // Also retry any scroll IDs previously orphaned by other extractors. This is especially
        // important when the datafeed is shutting down and no further initScroll() calls will
        // happen to trigger the retry there. If the network has since recovered, these will clear.
        if (factory.hasOrphanedScrollIds()) {
            factory.retryClearOrphanedScrollIds();
        }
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
        batchDocCounts = Map.of();
        Optional<InputStream> stream = tryNextStream();
        if (stream.isPresent() == false) {
            hasNext = false;
        }
        return new DataResult(
            new SearchInterval(context.queryContext.start, context.queryContext.end),
            stream,
            lastLinkedClusterStates,
            batchDocCounts
        );
    }

    private Optional<InputStream> tryNextStream() throws IOException {
        try {
            return scrollId == null ? Optional.ofNullable(initScroll(context.queryContext.start)) : Optional.ofNullable(continueScroll());
        } catch (Exception e) {
            clearScroll();
            if (searchHasShardFailure) {
                throw e;
            }
            logger.debug("[{}] Resetting scroll search after shard failure", context.jobId);
            markScrollAsErrored();
            return Optional.ofNullable(initScroll(lastTimestamp == null ? context.queryContext.start : lastTimestamp));
        }
    }

    protected InputStream initScroll(long startTimestamp) throws IOException {
        if (factory.hasOrphanedScrollIds()) {
            factory.retryClearOrphanedScrollIds();
        }
        logger.debug("[{}] Initializing scroll with start time [{}]", context.jobId, startTimestamp);
        SearchResponse searchResponse = executeSearchRequest(buildSearchRequest(startTimestamp));
        try {
            logger.debug("[{}] Search response was obtained", context.jobId);
            timingStatsReporter.reportSearchDuration(searchResponse.getTook());
            lastLinkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                lastLinkedClusterStates,
                DataExtractorUtils.extractLinkedClusterStates(searchResponse)
            );
            scrollId = searchResponse.getScrollId();
            return processAndConsumeSearchHits(searchResponse.getHits());
        } finally {
            searchResponse.decRef();
        }
    }

    protected SearchResponse executeSearchRequest(ActionRequestBuilder<?, SearchResponse> searchRequestBuilder) {
        return checkForSkippedClusters(
            ClientHelper.executeWithHeaders(context.queryContext.headers, ClientHelper.ML_ORIGIN, client, searchRequestBuilder::get)
        );
    }

    private SearchResponse checkForSkippedClusters(SearchResponse searchResponse) {
        boolean success = false;
        try {
            DataExtractorUtils.checkForSkippedClusters(searchResponse);
            success = true;
        } catch (ResourceNotFoundException e) {
            // Update lastLinkedClusterStates FIRST so that clearScrollLoggingExceptions() can
            // correctly classify the scroll as CCS even on the first failure cycle (when
            // lastLinkedClusterStates would otherwise still be empty).
            lastLinkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                lastLinkedClusterStates,
                DataExtractorUtils.extractLinkedClusterStates(searchResponse)
            );
            clearScrollLoggingExceptions(searchResponse.getScrollId());
            throw e;
        } finally {
            if (success == false) {
                searchResponse.decRef();
            }
        }
        return searchResponse;
    }

    @Override
    public List<LinkedClusterState> getLinkedClusterStates() {
        return lastLinkedClusterStates;
    }

    private SearchRequestBuilder buildSearchRequest(long start) {
        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder().size(context.scrollSize)
            .sort(context.extractedFields.timeField(), SortOrder.ASC)
            .query(
                DataExtractorUtils.wrapInTimeRangeQuery(
                    context.queryContext.query,
                    context.extractedFields.timeField(),
                    start,
                    context.queryContext.end
                )
            )
            .runtimeMappings(context.queryContext.runtimeMappings);

        SearchRequestBuilder searchRequestBuilder = new SearchRequestBuilder(client).setScroll(SCROLL_TIMEOUT)
            .setIndices(context.queryContext.indices)
            .setIndicesOptions(context.queryContext.indicesOptions)
            .setAllowPartialSearchResults(false)
            .setSource(searchSourceBuilder);

        if (context.queryContext.projectRouting != null) {
            searchRequestBuilder.request().setProjectRouting(context.queryContext.projectRouting);
        }

        for (ExtractedField docValueField : context.extractedFields.getDocValueFields()) {
            searchRequestBuilder.addDocValueField(docValueField.getSearchField(), docValueField.getDocValueFormat());
        }
        String[] sourceFields = context.extractedFields.getSourceFields();
        if (sourceFields.length == 0) {
            searchRequestBuilder.setFetchSource(false);
            searchRequestBuilder.storedFields(StoredFieldsContext._NONE_);
        } else {
            searchRequestBuilder.setFetchSource(sourceFields, null);
        }
        context.scriptFields.forEach(f -> searchRequestBuilder.addScriptField(f.fieldName(), f.script()));
        return searchRequestBuilder;
    }

    /**
     * IMPORTANT: This is not an idempotent method. This method changes the input array by setting each element to <code>null</code>.
     */
    private InputStream processAndConsumeSearchHits(SearchHits hits) throws IOException {

        if (hits.getHits().length == 0) {
            searchTelemetry.recordSearchResults(ExtractorType.SCROLL, 0, scrollPageSize);
            fullPagePending = false;
            hasNext = false;
            clearScroll();
            return null;
        }

        if (fullPagePending) {
            searchTelemetry.recordFullPage(ExtractorType.SCROLL);
        }

        int hitCount = hits.getHits().length;
        searchTelemetry.recordSearchResults(ExtractorType.SCROLL, hitCount, scrollPageSize);
        fullPagePending = hitCount == context.scrollSize;

        BytesStreamOutput outputStream = new BytesStreamOutput();
        Map<Long, DocCounts> docCounts = new HashMap<>();

        SearchHit lastHit = hits.getAt(hits.getHits().length - 1);
        lastTimestamp = context.extractedFields.timeFieldValue(lastHit, new SourceSupplier(lastHit));
        try (SearchHitToJsonProcessor hitProcessor = new SearchHitToJsonProcessor(context.extractedFields, outputStream)) {
            for (SearchHit hit : hits) {
                SourceSupplier sourceSupplier = new SourceSupplier(hit);
                if (isCancelled) {
                    Long timestamp = context.extractedFields.timeFieldValue(hit, sourceSupplier);
                    if (timestamp != null) {
                        if (timestampOnCancel == null) {
                            timestampOnCancel = timestamp;
                        } else if (timestamp.equals(timestampOnCancel) == false) {
                            hasNext = false;
                            clearScroll();
                            break;
                        }
                    }
                }
                hitProcessor.process(hit, sourceSupplier);
                // A scroll sends every document in its scope, so both counts are the same.
                docCounts.merge(context.extractedFields.timeFieldValue(hit, sourceSupplier), new DocCounts(1, 1, false), DocCounts::plus);
            }
        }
        batchDocCounts = docCounts;
        return outputStream.bytes().streamInput();
    }

    private InputStream continueScroll() throws IOException {
        logger.debug("[{}] Continuing scroll with id [{}]", context.jobId, scrollId);
        SearchResponse searchResponse = null;
        try {
            try {
                searchResponse = executeSearchScrollRequest(scrollId);
            } catch (SearchPhaseExecutionException searchExecutionException) {
                if (searchHasShardFailure) {
                    throw searchExecutionException;
                }
                logger.debug("[{}] search failed due to SearchPhaseExecutionException. Will attempt again with new scroll", context.jobId);
                clearScroll();
                markScrollAsErrored();
                searchResponse = executeSearchRequest(
                    buildSearchRequest(lastTimestamp == null ? context.queryContext.start : lastTimestamp)
                );
            }
            logger.debug("[{}] Search response was obtained", context.jobId);
            timingStatsReporter.reportSearchDuration(searchResponse.getTook());
            lastLinkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                lastLinkedClusterStates,
                DataExtractorUtils.extractLinkedClusterStates(searchResponse)
            );
            scrollId = searchResponse.getScrollId();
            return processAndConsumeSearchHits(searchResponse.getHits());
        } finally {
            if (searchResponse != null) {
                searchResponse.decRef();
            }
        }
    }

    void markScrollAsErrored() {
        // This could be a transient error with the scroll Id.
        // Reinitialise the scroll and try again but only once.
        fullPagePending = false;
        scrollId = null;
        if (lastTimestamp != null) {
            lastTimestamp++;
        }
        searchHasShardFailure = true;
    }

    @SuppressWarnings("HiddenField")
    protected SearchResponse executeSearchScrollRequest(String scrollId) {
        return executeSearchRequest(new SearchScrollRequestBuilder(client).setScroll(SCROLL_TIMEOUT).setScrollId(scrollId));
    }

    private void clearScroll() {
        clearScrollLoggingExceptions(scrollId);
        scrollId = null;
    }

    /**
     * Clears a scroll id, logging and optionally queuing for factory retry when clear fails.
     * <p>
     * Cross-cluster search (CCS) is inferred from {@link #lastLinkedClusterStates}: if this extractor
     * has observed remote-cluster metadata during its lifetime (via {@link DataExtractorUtils#preferRicherLinkedClusterStates}),
     * failed clears are treated as CCS. That snapshot never shrinks when later responses omit cluster metadata,
     * so it is a lifetime proxy, not a per-scroll-id remote check. Remote scroll contexts can outlive a brief outage
     * and are queued for retry; local contexts are left to expire without queuing.
     */
    private void clearScrollLoggingExceptions(String scrollId) {
        if (scrollId == null) {
            return;
        }
        if (innerClearScroll(scrollId)) {
            return;
        }
        boolean isCcsScroll = lastLinkedClusterStates.isEmpty() == false;
        if (isCcsScroll) {
            logger.info("[{}] CCS scroll context could not be cleared, will retry [{}]", context.jobId, scrollId);
            failedClearScrollIds.add(scrollId);
        } else {
            logger.debug("[{}] Transient scroll clear failure, context will expire on its own [{}]", context.jobId, scrollId);
        }
    }

    private boolean innerClearScroll(String scrollId) {
        try {
            ClearScrollRequest request = new ClearScrollRequest();
            request.addScrollId(scrollId);
            ClearScrollResponse response = ClientHelper.executeWithHeaders(
                context.queryContext.headers,
                ClientHelper.ML_ORIGIN,
                client,
                () -> client.execute(TransportClearScrollAction.TYPE, request).actionGet()
            );
            return response.isSucceeded();
        } catch (Exception e) {
            logger.debug(() -> Strings.format("[%s] Scroll clear request threw exception [%s]", context.jobId, scrollId), e);
            return false;
        }
    }

    @Override
    public DataSummary getSummary() {
        SearchRequestBuilder searchRequestBuilder = DataExtractorUtils.getSearchRequestBuilderForSummary(client, context.queryContext);
        SearchResponse searchResponse = executeSearchRequest(searchRequestBuilder);
        try {
            logger.debug("[{}] Scrolling Data summary response was obtained", context.jobId);
            timingStatsReporter.reportSearchDuration(searchResponse.getTook());
            return DataExtractorUtils.getDataSummary(searchResponse);
        } finally {
            searchResponse.decRef();
        }
    }
}
