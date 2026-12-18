/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchGenerationException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkItemResponse.Failure;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.Retry;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.common.BackoffPolicy;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.reindex.AbstractBulkByPaginatedSearchRequest;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchTask;
import org.elasticsearch.index.reindex.PaginatedSearchFailure;
import org.elasticsearch.index.reindex.ResumeInfo;
import org.elasticsearch.index.reindex.ResumeInfo.WorkerResumeInfo;
import org.elasticsearch.index.reindex.WorkerBulkByPaginatedSearchTaskState;
import org.elasticsearch.reindex.remote.RemotePitPaginatedHitSource;
import org.elasticsearch.reindex.remote.RemoteScrollablePaginatedHitSource;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.CtxMap;
import org.elasticsearch.script.Metadata;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.LongSupplier;

import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.emptyList;
import static java.util.Collections.unmodifiableList;
import static org.elasticsearch.common.BackoffPolicy.exponentialBackoff;
import static org.elasticsearch.core.TimeValue.timeValueMillis;
import static org.elasticsearch.index.reindex.AbstractBulkByPaginatedSearchRequest.MAX_DOCS_ALL_MATCHES;
import static org.elasticsearch.rest.RestStatus.CONFLICT;
import static org.elasticsearch.search.sort.SortBuilders.fieldSort;

/**
 * Abstract base for paginating across a search and executing bulk actions on all results. All package private methods are package private
 * so their tests can use them. Most methods run in the listener thread pool because they are meant to be fast and don't expect to block.
 */
public abstract class AbstractAsyncBulkByPaginatedSearchAction<
    Request extends AbstractBulkByPaginatedSearchRequest<Request>,
    Action extends TransportAction<Request, ?>> {

    protected final Logger logger;
    protected final BulkByPaginatedSearchTask task;
    protected final WorkerBulkByPaginatedSearchTaskState worker;
    protected final ThreadPool threadPool;
    protected final ScriptService scriptService;
    protected final ReindexSslConfig sslConfig;

    /**
     * The request for this action. Named mainRequest because we create lots of <code>request</code> variables all representing child
     * requests of this mainRequest.
     */
    protected final Request mainRequest;

    private final AtomicLong startTimeEpochMillis = new AtomicLong(-1);
    private final Set<String> destinationIndices = ConcurrentCollections.newConcurrentSet();

    private final ParentTaskAssigningClient searchClient;
    private final ParentTaskAssigningClient bulkClient;
    private final ActionListener<BulkByPaginatedSearchResponse> listener;
    private final Retry bulkRetry;
    private final PaginatedHitSource paginatedHitSource;

    /**
     * This BiFunction is used to apply various changes depending of the Reindex action and  the search hit,
     * from copying search hit metadata (parent, routing, etc) to potentially transforming the
     * {@link RequestWrapper} completely.
     */
    private final BiFunction<RequestWrapper<?>, PaginatedHitSource.Hit, RequestWrapper<?>> scriptApplier;
    private int lastBatchSize;
    /**
     * The current paginated search response being processed. Set atomically so that either {@link #prepareBulkRequest} or
     * {@link #finishHim(Exception, List, List, boolean)} can claim exclusive ownership of the remaining hits and release them exactly once.
     */
    private final AtomicReference<PaginatedSearchConsumableHitsResponse> currentPaginatedSearchResponse = new AtomicReference<>();
    /**
     * Set to {@code true} at the start of {@link #finishHim(Exception, List, List, boolean)} so {@link #prepareBulkRequest} can still
     * release unconsumed hits when {@link #currentPaginatedSearchResponse} is temporarily {@code null} after prepare's CAS
     * (before the ref is restored when the rest of the page is left for a later bulk).
     */
    private final AtomicBoolean requestFinishing = new AtomicBoolean(false);
    /**
     * Keeps track of the total number of bulk operations performed
     * from a single paginated search response. It is possible that
     * multiple bulk requests are performed from a single paginated search
     * response, meaning that we have to take into account the total
     * in order to compute a correct search context keep-alive time.
     */
    private final AtomicInteger totalBatchSizeInSinglePaginatedSearchResponse = new AtomicInteger();
    /**
     * Minimum time a relocated task must run before it can be relocated again.
     * Prevents quick back-to-back relocations that could cause issues with tasks endpoints,
     * as of writing, mainly race condition in list where a two-listing approach could hit two relocations and have missing results.
     */
    private final long relocationCooldownNanos;

    /**
     * Version of the remote cluster when reindexing from remote, or null when reindexing locally.
     */
    protected final Version remoteVersion;

    protected final SearchContextKeepaliveDeadline searchContextKeepaliveDeadline;

    @Nullable
    private final BulkByPaginatedSearchSearchContextMetrics bulkByPaginatedSearchSearchContextMetrics;
    @Nullable
    private final BulkByPaginatedSearchBulkMetrics bulkByPaginatedSearchBulkMetrics;
    private final BulkByPaginatedSearchSearchContextMetrics.TaskKind bulkByPaginatedSearchTaskKind;
    private final boolean remoteBulkByPaginatedSearch;

    /**
     * {@code _shard_doc} for search_after compatibility and performance (see paginate-search-results docs) was added in 7.12
     */
    private static final Version REMOTE_SHARD_DOC_SUPPORTED = Version.V_7_12_0;

    protected final ReindexSettings reindexSettings;
    private final CircuitBreaker circuitBreaker;
    private final String bulkBreakerLabel;
    private final String searchHitsBreakerLabel;

    protected CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    AbstractAsyncBulkByPaginatedSearchAction(
        BulkByPaginatedSearchTask task,
        boolean needsSourceDocumentVersions,
        boolean needsSourceDocumentSeqNoAndPrimaryTerm,
        boolean needsVectors,
        Logger logger,
        ParentTaskAssigningClient client,
        ThreadPool threadPool,
        Request mainRequest,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        @Nullable ScriptService scriptService,
        @Nullable ReindexSslConfig sslConfig,
        @Nullable BulkByPaginatedSearchSearchContextMetrics bulkByPaginatedSearchSearchContextMetrics,
        @Nullable BulkByPaginatedSearchBulkMetrics bulkByPaginatedSearchBulkMetrics,
        BulkByPaginatedSearchSearchContextMetrics.TaskKind bulkByPaginatedSearchTaskKind,
        boolean remoteBulkByPaginatedSearch,
        TimeValue maxTaskShutdownGracePeriod,
        ReindexSettings reindexSettings,
        CircuitBreaker circuitBreaker,
        String bulkBreakerLabel,
        String searchHitsBreakerLabel
    ) {
        this(
            task,
            needsSourceDocumentVersions,
            needsSourceDocumentSeqNoAndPrimaryTerm,
            needsVectors,
            logger,
            client,
            client,
            threadPool,
            mainRequest,
            listener,
            scriptService,
            sslConfig,
            null,
            bulkByPaginatedSearchSearchContextMetrics,
            bulkByPaginatedSearchBulkMetrics,
            bulkByPaginatedSearchTaskKind,
            remoteBulkByPaginatedSearch,
            maxTaskShutdownGracePeriod,
            reindexSettings,
            circuitBreaker,
            bulkBreakerLabel,
            searchHitsBreakerLabel
        );
    }

    AbstractAsyncBulkByPaginatedSearchAction(
        BulkByPaginatedSearchTask task,
        boolean needsSourceDocumentVersions,
        boolean needsSourceDocumentSeqNoAndPrimaryTerm,
        boolean needsVectors,
        Logger logger,
        ParentTaskAssigningClient searchClient,
        ParentTaskAssigningClient bulkClient,
        ThreadPool threadPool,
        Request mainRequest,
        ActionListener<BulkByPaginatedSearchResponse> listener,
        @Nullable ScriptService scriptService,
        @Nullable ReindexSslConfig sslConfig,
        @Nullable Version remoteVersion,
        @Nullable BulkByPaginatedSearchSearchContextMetrics bulkByPaginatedSearchSearchContextMetrics,
        @Nullable BulkByPaginatedSearchBulkMetrics bulkByPaginatedSearchBulkMetrics,
        BulkByPaginatedSearchSearchContextMetrics.TaskKind bulkByPaginatedSearchTaskKind,
        boolean remoteBulkByPaginatedSearch,
        TimeValue maxTaskShutdownGracePeriod,
        ReindexSettings reindexSettings,
        CircuitBreaker circuitBreaker,
        String bulkBreakerLabel,
        String searchHitsBreakerLabel
    ) {
        this.task = task;
        this.scriptService = scriptService;
        this.sslConfig = sslConfig;
        if (task.isWorker() == false) {
            throw new IllegalArgumentException("Given task [" + task.getId() + "] must have a child worker");
        }
        this.worker = task.getWorkerState();

        this.logger = logger;
        this.searchClient = searchClient;
        this.bulkClient = bulkClient;
        this.threadPool = threadPool;
        this.mainRequest = mainRequest;
        this.searchContextKeepaliveDeadline = new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis);
        this.bulkByPaginatedSearchSearchContextMetrics = bulkByPaginatedSearchSearchContextMetrics;
        this.bulkByPaginatedSearchBulkMetrics = bulkByPaginatedSearchBulkMetrics;
        this.bulkByPaginatedSearchTaskKind = bulkByPaginatedSearchTaskKind;
        this.remoteBulkByPaginatedSearch = remoteBulkByPaginatedSearch;
        this.relocationCooldownNanos = computeRelocationCooldownNanos(maxTaskShutdownGracePeriod);
        this.listener = listener;
        BackoffPolicy backoffPolicy = buildBackoffPolicy();
        bulkRetry = new Retry(BackoffPolicy.wrap(backoffPolicy, worker::countBulkRetry), threadPool);
        this.remoteVersion = remoteVersion;
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
        this.bulkBreakerLabel = Objects.requireNonNull(bulkBreakerLabel);
        this.searchHitsBreakerLabel = Objects.requireNonNull(searchHitsBreakerLabel);
        this.reindexSettings = Objects.requireNonNull(reindexSettings);
        paginatedHitSource = buildPaginatedSearchResultSource(
            backoffPolicy,
            prepareSearchRequest(
                mainRequest,
                needsSourceDocumentVersions,
                needsSourceDocumentSeqNoAndPrimaryTerm,
                needsVectors,
                remoteVersion
            )
        );
        scriptApplier = Objects.requireNonNull(buildScriptApplier(), "script applier must not be null");
    }

    /** Computes the minimum time a relocated task must run before it can be relocated again. Visible for testing. */
    static long computeRelocationCooldownNanos(TimeValue maxTaskShutdownGracePeriod) {
        assert maxTaskShutdownGracePeriod.nanos() >= 0 : "shutdownTimeout must be non-negative"; // implicit nullcheck
        // 5s should give us strong guarantees that list race condition won't happen, anything above 30s is likely redundant
        final long lowerBoundNanos = TimeUnit.SECONDS.toNanos(5);
        final long upperBoundNanos = TimeUnit.SECONDS.toNanos(30);
        return Math.clamp(maxTaskShutdownGracePeriod.nanos() / 2, lowerBoundNanos, upperBoundNanos);
    }

    /**
     * Prepares a search request to be used in a {@link PaginatedHitSource}.
     * Preparation might set a sort order (if not set already) and disable scroll if max docs is small enough.
     *
     * @param remoteVersion when reindexing from remote, the remote cluster version. {@code null} when searching the local cluster.
     */
    // Visible for testing
    static <Request extends AbstractBulkByPaginatedSearchRequest<Request>> SearchRequest prepareSearchRequest(
        Request mainRequest,
        boolean needsSourceDocumentVersions,
        boolean needsSourceDocumentSeqNoAndPrimaryTerm,
        boolean needsVectors,
        @Nullable Version remoteVersion
    ) {
        var preparedSearchRequest = new SearchRequest(mainRequest.getSearchRequest());

        /*
         * Default to sorting by doc. We can't do this in the request itself because it is normal to *add* to the sorts rather than replace
         * them and if we add _doc as the first sort by default then sorts will never work.... So we add it here, only if there isn't
         * another sort.
         *
         * When using PIT, use _shard_doc for search_after compatibility and performance (see paginate-search-results docs), except on
         * remote clusters before 7.12.0 which do not support _shard_doc. For remote requests before 7.12 and on scroll requests, we
         * default to _doc.
         *
         * This modifies the original request!
         */
        final SearchSourceBuilder sourceBuilder = preparedSearchRequest.source();
        List<SortBuilder<?>> sorts = sourceBuilder.sorts();
        if (sorts == null || sorts.isEmpty()) {
            if (sourceBuilder.pointInTimeBuilder() != null) {
                if (remoteVersion != null && remoteVersion.before(REMOTE_SHARD_DOC_SUPPORTED)) {
                    sourceBuilder.sort(fieldSort(FieldSortBuilder.DOC_FIELD_NAME));
                } else {
                    sourceBuilder.sort(fieldSort(FieldSortBuilder.SHARD_DOC_FIELD_NAME));
                }
            } else {
                sourceBuilder.sort(fieldSort("_doc"));
            }
        }
        sourceBuilder.version(needsSourceDocumentVersions);
        sourceBuilder.seqNoAndPrimaryTerm(needsSourceDocumentSeqNoAndPrimaryTerm);

        // Force accurate track_total_hits for PIT reindex so Status#total reflects the actual number of matching
        // documents instead of being clamped at the search default. Scroll doesn't need this, it already forces
        // accurate counting
        if (sourceBuilder.pointInTimeBuilder() != null && sourceBuilder.trackTotalHitsUpTo() == null) {
            sourceBuilder.trackTotalHits(true);
        }

        if (needsVectors) {
            // always include vectors in the response unless explicitly set
            var fetchSource = sourceBuilder.fetchSource();
            if (fetchSource == null) {
                sourceBuilder.fetchSource(FetchSourceContext.FETCH_ALL_SOURCE_EXCLUDE_INFERENCE_FIELDS);
            } else if (fetchSource.excludeVectors() == null) {
                sourceBuilder.excludeVectors(false);
            }
        }

        // When using PIT, scroll must not be set (PIT and scroll are mutually exclusive), and 'from' must be 0 for search_after
        // compatibility.
        if (sourceBuilder.pointInTimeBuilder() != null) {
            preparedSearchRequest.scroll(null);
            sourceBuilder.from(0);
        }
        // Do not open scroll if max docs <= scroll size and not resuming on version conflicts.
        // Sliced searches must keep scroll (or use PIT above). Slicing without scroll or PIT fails SearchRequest validation.
        else if (sourceBuilder.slice() == null
            && mainRequest.getMaxDocs() != MAX_DOCS_ALL_MATCHES
            && mainRequest.getMaxDocs() <= preparedSearchRequest.source().size()
            && mainRequest.isAbortOnVersionConflict()) {
                preparedSearchRequest.scroll(null);
            }

        return preparedSearchRequest;
    }

    /**
     * Build the {@link BiFunction} to apply to all {@link RequestWrapper}.
     *
     * Public for testings....
     */
    public BiFunction<RequestWrapper<?>, PaginatedHitSource.Hit, RequestWrapper<?>> buildScriptApplier() {
        // The default script applier executes a no-op
        return (request, searchHit) -> request;
    }

    /**
     * Build the {@link RequestWrapper} for a single search hit. This shouldn't handle
     * metadata or scripting. That will be handled by copyMetadata and
     * apply functions that can be overridden.
     */
    protected abstract RequestWrapper<?> buildRequest(PaginatedHitSource.Hit doc);

    /**
     * Copies the metadata from a hit to the request.
     */
    protected RequestWrapper<?> copyMetadata(RequestWrapper<?> request, PaginatedHitSource.Hit doc) {
        copyRouting(request, doc);
        return request;
    }

    /**
     * Copy the routing from a search hit to the request. The hit says whether its routing is a slice, so a request over both slice
     * enabled and other indices writes each document back the way it is stored.
     */
    protected void copyRouting(RequestWrapper<?> request, PaginatedHitSource.Hit doc) {
        request.setRouting(doc.getRouting());
        request.setRoutingFromSlice(doc.isRoutingFromSlice());
    }

    /**
     * Used to accept or ignore a search hit. Ignored search hits will be excluded
     * from the bulk request. It is also where we fail on invalid search hits, like
     * when the document has no source but it's required.
     */
    protected boolean accept(PaginatedHitSource.Hit doc) {
        if (doc.getSource() == null) {
            /*
             * Either the document didn't store _source or we didn't fetch it for some reason. Since we don't allow the user to
             * change the "fields" part of the search request it is unlikely that we got here because we didn't fetch _source.
             * Thus the error message assumes that it wasn't stored.
             */
            throw new IllegalArgumentException("[" + doc.getIndex() + "][" + doc.getId() + "] didn't store _source");
        }
        return true;
    }

    /**
     * The bulk built from the front of a page and how many hits it took, including hits that added no entry because they were
     * ignored by {@link #accept} or turned into a noop by the script.
     */
    private record BulkChunk(BulkRequest request, int hitsTaken) {}

    /**
     * Builds a bulk from the front of {@code docs}, stopping at about {@code bulkMaxSizeInBytes}. A doc is left for the next bulk
     * when its source would take the bulk past that size, except when it would be the bulk's only entry, so every bulk makes progress
     * and a doc over the size goes in a bulk of its own. The check runs before the script, using the size of the hit's source, so the
     * bulk can pass the size by the per-entry overhead, or by however much a script grows a doc.
     *
     * @param bulkReservedBytes bytes reserved on the breaker for the bulk being built, added to as the bulk grows. The caller
     *                          releases them once the bulk completes or is abandoned.
     * @param pageReserved whether the page the docs come from is reserved. If so, source bytes that a request shares with its doc
     *                    (no script or conversion copied them) are already reserved, and are left out here.
     */
    private BulkChunk buildBulk(
        List<? extends PaginatedHitSource.Hit> docs,
        AtomicLong bulkReservedBytes,
        boolean pageReserved,
        long bulkMaxSizeInBytes
    ) {
        BulkRequest bulkRequest = new BulkRequest();
        // Source bytes the requests reuse from a reserved page, which the page's reservation already covers
        long sharedBytes = 0;
        int hitsTaken = 0;
        for (PaginatedHitSource.Hit doc : docs) {
            if (accept(doc)) {
                // Stop before the doc that would take the bulk over its max size, unless the bulk is empty. A doc bigger than
                // the whole max size still has to go somewhere, so it goes out in a bulk of its own.
                long sourceBytes = doc.getSource() == null ? 0 : doc.getSource().length();
                if (bulkRequest.requests().isEmpty() == false && bulkRequest.estimatedSizeInBytes() + sourceBytes > bulkMaxSizeInBytes) {
                    break;
                }
                RequestWrapper<?> request = scriptApplier.apply(copyMetadata(buildRequest(doc), doc), doc);
                if (request != null) {
                    bulkRequest.add(request.self());
                    if (pageReserved && request.self() instanceof IndexRequest index && index.source() == doc.getSource()) {
                        sharedBytes += doc.getSource().length();
                    }
                    long delta = bulkRequest.estimatedSizeInBytes() - sharedBytes - bulkReservedBytes.get();
                    if (delta >= reindexSettings.getMemoryAccountingThresholdInBytes()) {
                        circuitBreaker.addEstimateBytesAndMaybeBreak(delta, bulkBreakerLabel);
                        bulkReservedBytes.addAndGet(delta);
                    }
                }
            }
            hitsTaken++;
        }
        // Reserve any bytes not yet covered by threshold checks above
        long remaining = bulkRequest.estimatedSizeInBytes() - sharedBytes - bulkReservedBytes.get();
        if (remaining > 0) {
            circuitBreaker.addEstimateBytesAndMaybeBreak(remaining, bulkBreakerLabel);
            bulkReservedBytes.addAndGet(remaining);
        }
        return new BulkChunk(bulkRequest, hitsTaken);
    }

    protected PaginatedHitSource buildPaginatedSearchResultSource(BackoffPolicy backoffPolicy, SearchRequest searchRequest) {
        // If we're using point-in-time search, then return a ClientPitPaginatedHitSource
        if (searchRequest.source() != null && searchRequest.source().pointInTimeBuilder() != null) {
            return new ClientPitPaginatedHitSource(
                logger,
                backoffPolicy,
                threadPool,
                worker::countSearchRetry,
                this::onPaginatedSearchResponse,
                this::finishHim,
                searchClient,
                searchRequest,
                searchContextKeepaliveDeadline,
                circuitBreaker,
                searchHitsBreakerLabel,
                reindexSettings::getMemoryAccountingThresholdInBytes
            );
        }
        // Default to scroll
        return new ClientScrollablePaginatedHitSource(
            logger,
            backoffPolicy,
            threadPool,
            worker::countSearchRetry,
            this::onPaginatedSearchResponse,
            this::finishHim,
            searchClient,
            searchRequest,
            searchContextKeepaliveDeadline,
            circuitBreaker,
            searchHitsBreakerLabel,
            reindexSettings::getMemoryAccountingThresholdInBytes
        );
    }

    /**
     * Build the response for reindex actions.
     */
    protected BulkByPaginatedSearchResponse buildResponse(
        TimeValue took,
        List<BulkItemResponse.Failure> indexingFailures,
        List<PaginatedSearchFailure> searchFailures,
        boolean timedOut
    ) {
        BytesReference pitId = paginatedHitSource instanceof PitPaginatedHitSource pit ? pit.getPitId() : null;
        return new BulkByPaginatedSearchResponse(took, task.getStatus(), indexingFailures, searchFailures, timedOut, null, pitId);
    }

    /**
     * Start the worker action by firing the initial search request or resume search from the resumeInfo state
     */
    public void start() {
        logger.debug("[{}]: starting", task.getId());
        if (task.isCancelled()) {
            logger.debug("[{}]: finishing early because the task was cancelled", task.getId());
            finishHim(null);
            return;
        }
        try {
            if (mainRequest.getResumeInfo().isPresent()) {
                var resumeInfo = mainRequest.getResumeInfo().get();
                // At this point only worker task can be started, leader task would have split slices into worker tasks
                assert resumeInfo.getWorker().isPresent() : "Resume info for worker task must have worker resume info";
                WorkerResumeInfo workerResumeInfo = resumeInfo.getWorker().get();
                startTimeEpochMillis.set(workerResumeInfo.startTimeEpochMillis());
                worker.restoreState(workerResumeInfo.status());
                paginatedHitSource.resume(workerResumeInfo);
            } else {
                startTimeEpochMillis.set(System.currentTimeMillis());
                paginatedHitSource.start();
            }
        } catch (Exception e) {
            finishHim(e);
        }
    }

    void onPaginatedSearchResponse(PaginatedHitSource.AsyncResponse asyncResponse) {
        onPaginatedSearchResponse(new PaginatedSearchConsumableHitsResponse(asyncResponse));
    }

    void onPaginatedSearchResponse(PaginatedSearchConsumableHitsResponse asyncResponse) {
        // TODO - https://github.com/elastic/elasticsearch/issues/150875
        // lastBatchStartTime is essentially unused (see WorkerBulkByPaginatedSearchTaskState.throttleWaitTime).
        // Leaving it for now, since it seems like a bug?
        onPaginatedSearchResponse(System.nanoTime(), this.lastBatchSize, asyncResponse);
    }

    /**
     * Process a paginated search response.
     * @param lastBatchStartTimeNS the time when the last batch started. Used to calculate the throttling delay.
     * @param lastBatchSizeToUse the size of the last batch. Used to calculate the throttling delay.
     * @param asyncResponse the response to process from {@link PaginatedHitSource}
     */
    void onPaginatedSearchResponse(long lastBatchStartTimeNS, int lastBatchSizeToUse, PaginatedSearchConsumableHitsResponse asyncResponse) {
        currentPaginatedSearchResponse.set(asyncResponse);
        PaginatedHitSource.Response response = asyncResponse.response();
        logger.debug("[{}]: got paginated search response with [{}] hits", task.getId(), asyncResponse.remainingHits());
        if (task.isCancelled()) {
            logger.debug("[{}]: finishing early because the task was cancelled", task.getId());
            tryReleaseCurrentResponse(asyncResponse);
            finishHim(null);
            return;
        }
        if (    // If any of the shards failed that should abort the request.
        (response.getFailures().size() > 0)
            // Timeouts aren't shard failures but we still need to pass them back to the user.
            || response.isTimedOut()) {
            tryReleaseCurrentResponse(asyncResponse);
            refreshAndFinish(emptyList(), response.getFailures(), response.isTimedOut());
            return;
        }
        long total = response.getTotalHits();
        if (mainRequest.getMaxDocs() > 0) {
            total = min(total, mainRequest.getMaxDocs());
        }
        worker.setTotal(total);
        AbstractRunnable prepareBulkRequestRunnable = new AbstractRunnable() {
            @Override
            protected void doRun() throws Exception {
                /*
                 * It is important that the batch start time be calculated from here, paginated search response to paginated search
                 * response. That way the time waiting on the search doesn't count against this batch in the throttle.
                 */
                prepareBulkRequest(System.nanoTime(), asyncResponse);
            }

            @Override
            public void onFailure(Exception e) {
                tryReleaseCurrentResponse(asyncResponse);
                finishHim(e);
            }
        };
        prepareBulkRequestRunnable = (AbstractRunnable) threadPool.getThreadContext().preserveContext(prepareBulkRequestRunnable);
        worker.delayPrepareBulkRequest(threadPool, lastBatchStartTimeNS, lastBatchSizeToUse, prepareBulkRequestRunnable);
    }

    /**
     * Prepare the bulk request. Called on the generic thread pool after some preflight checks have been done one the SearchResponse and any
     * delay has been slept. Uses the generic thread pool because reindex is rare enough not to need its own thread pool and because the
     * thread may be blocked by the user script.
     */
    void prepareBulkRequest(long thisBatchStartTimeNS, PaginatedSearchConsumableHitsResponse asyncResponse) {
        logger.debug("[{}]: preparing bulk request", task.getId());
        // Atomically claim ownership of the response. If finishHim already claimed it (CAS returns false),
        // the hits have already been released — nothing to do here.
        if (currentPaginatedSearchResponse.compareAndSet(asyncResponse, null) == false) {
            return;
        }
        if (requestFinishing.get()) {
            asyncResponse.releaseRemainingHits();
            return;
        }
        if (task.isCancelled()) {
            logger.debug("[{}]: finishing early because the task was cancelled", task.getId());
            asyncResponse.releaseRemainingHits();
            finishHim(null);
            return;
        }
        if (asyncResponse.hasRemainingHits() == false) {
            asyncResponse.releaseRemainingHits();
            refreshAndFinish(emptyList(), emptyList(), false);
            return;
        }
        // Count the batch only for a page's first bulk, which is when none of its hits have been taken yet.
        if (asyncResponse.remainingHits() == asyncResponse.response().getHits().size()) {
            worker.countBatch();
        }

        int hitsAvailable = asyncResponse.remainingHits();
        if (mainRequest.getMaxDocs() != MAX_DOCS_ALL_MATCHES) {
            // Truncate the hits if we have more than the request max docs
            long remainingDocsToProcess = max(0, mainRequest.getMaxDocs() - worker.getSuccessfullyProcessed());
            hitsAvailable = (int) min(hitsAvailable, remainingDocsToProcess);
        }

        // Reserve heap budget against the REQUEST breaker incrementally as docs are added in buildBulk,
        // so oversized batches are rejected before all their source bytes land in memory. The reservation
        // is released (via cleanup) when the bulk listener completes or if we return early for any reason.
        final AtomicLong bulkReservedBytes = new AtomicLong(0);
        final Releasable releaseBulkBytes = () -> {
            long reserved = bulkReservedBytes.getAndSet(0);
            if (reserved > 0) circuitBreaker.addWithoutBreaking(-reserved);
        };
        BulkChunk built = null;
        CircuitBreakingException breakerTripped = null;
        try {
            built = buildBulk(
                asyncResponse.peekHits(hitsAvailable),
                bulkReservedBytes,
                asyncResponse.response().hasReservation(),
                reindexSettings.bulkMaxSizeInBytes()
            );
        } catch (CircuitBreakingException e) {
            breakerTripped = e;
        } finally {
            // No cleanup exists yet and the hits aren't consumed, so whatever way buildBulk failed we release them here
            if (built == null) {
                releaseBulkBytes.close();
                asyncResponse.releaseRemainingHits();
            }
        }
        if (breakerTripped != null) {
            // Only after the release, so the job can't finish while this slice still holds the hits
            finishHim(breakerTripped);
            return;
        }
        final BulkRequest request = built.request();
        final List<? extends PaginatedHitSource.Hit> hits = asyncResponse.consumeHits(built.hitsTaken());

        // If there are unconsumed hits (the rest of the page, or hits past the request max docs), restore the reference so finishHim
        // can release them if the operation ends before the next prepareBulkRequest runs.
        final boolean pageHasMoreHits = asyncResponse.hasRemainingHits();
        if (pageHasMoreHits) {
            currentPaginatedSearchResponse.set(asyncResponse);
        }

        final Releasable releaseBatchHits = Releasables.releaseOnce(() -> releaseHits(hits));
        final Releasable cleanup = Releasables.wrap(releaseBatchHits, releaseBulkBytes, asyncResponse::releaseChargeIfConsumed);
        boolean cleanupHandedOff = false;
        try {
            if (requestFinishing.get()) {
                cleanup.close();
                cleanupHandedOff = true;
                asyncResponse.releaseRemainingHits();
                return;
            }
            if (request.requests().isEmpty()) {
                /*
                 * If we noop-ed the entire batch then just skip to the next batch or the BulkRequest would fail validation.
                 * The slice's hits are released first so the job can't finish while this slice still holds them.
                 */
                cleanup.close();
                cleanupHandedOff = true;
                recordBulksPerPage(asyncResponse, pageHasMoreHits);
                notifyDone(thisBatchStartTimeNS, asyncResponse, 0);
                return;
            }
            request.timeout(mainRequest.getTimeout());
            request.waitForActiveShards(mainRequest.getWaitForActiveShards());
            countAndRecordBulkSent(asyncResponse, request, pageHasMoreHits);
            sendBulkRequest(request, cleanup, () -> notifyDone(thisBatchStartTimeNS, asyncResponse, request.requests().size()));
            cleanupHandedOff = true;
        } finally {
            if (cleanupHandedOff == false) {
                cleanup.close();
            }
        }
    }

    /**
     * Counts a bulk about to be sent, records its size, and on the page's last bulk records the page's bulk count. It runs before
     * {@code sendBulkRequest} because the next prepare step for the page can start on another thread as soon as the bulk completes.
     * {@code pageHasMoreHits} was read before the page was put back, as a concurrent {@code finishHim} can make a later read wrong.
     */
    private void countAndRecordBulkSent(PaginatedSearchConsumableHitsResponse asyncResponse, BulkRequest request, boolean pageHasMoreHits) {
        asyncResponse.countBulkSent();
        if (bulkByPaginatedSearchBulkMetrics != null) {
            bulkByPaginatedSearchBulkMetrics.recordBulkSize(
                bulkByPaginatedSearchTaskKind,
                remoteBulkByPaginatedSearch,
                request.estimatedSizeInBytes()
            );
        }
        recordBulksPerPage(asyncResponse, pageHasMoreHits);
    }

    /**
     * Records how many bulks the page was sent as, once its last bulk is known. A page that still has hits, or that sent nothing,
     * records nothing. {@code pageHasMoreHits} must be the value read before the page was put back, as a concurrent
     * {@code finishHim} can make a later {@code hasRemainingHits()} read wrong.
     */
    private void recordBulksPerPage(PaginatedSearchConsumableHitsResponse asyncResponse, boolean pageHasMoreHits) {
        if (pageHasMoreHits) {
            return;
        }
        final int bulksSent = asyncResponse.bulksSent();
        if (bulkByPaginatedSearchBulkMetrics != null && bulksSent > 0) {
            bulkByPaginatedSearchBulkMetrics.recordBulksPerPage(bulkByPaginatedSearchTaskKind, bulksSent);
        }
    }

    /**
     * Send a bulk request, handling retries. Releases {@code releaseBatchHits} on cancellation, terminal finish, and before the bulk
     * listener completes (success or failure) so hits are never leaked.
     */
    void sendBulkRequest(BulkRequest request, Releasable releaseBatchHits, Runnable onSuccess) {
        final int requestSize = request.requests().size();
        if (logger.isDebugEnabled()) {
            logger.debug(
                "[{}]: sending [{}] entry, [{}] bulk request",
                task.getId(),
                requestSize,
                ByteSizeValue.ofBytes(request.estimatedSizeInBytes())
            );
        }
        if (task.isCancelled()) {
            logger.debug("[{}]: finishing early because the task was cancelled", task.getId());
            releaseBatchHits.close();
            finishHim(null);
            return;
        }
        if (requestFinishing.get()) {
            releaseBatchHits.close();
            return;
        }
        bulkRetry.withBackoff(bulkClient::bulk, request, ActionListener.releaseBefore(releaseBatchHits, ActionListener.wrap(response -> {
            logger.debug("[{}]: completed [{}] entry bulk request", task.getId(), requestSize);
            onBulkResponse(response, onSuccess);
        }, this::finishHim)));
    }

    /**
     * Processes bulk responses, accounting for failures.
     */
    void onBulkResponse(BulkResponse response, Runnable onSuccess) {
        try {
            List<Failure> failures = new ArrayList<>();
            Set<String> destinationIndicesThisBatch = new HashSet<>();
            for (BulkItemResponse item : response) {
                if (item.isFailed()) {
                    recordFailure(item.getFailure(), failures);
                    continue;
                }
                switch (item.getOpType()) {
                    case CREATE:
                    case INDEX:
                        if (item.getResponse().getResult() == DocWriteResponse.Result.CREATED) {
                            worker.countCreated();
                        } else {
                            worker.countUpdated();
                        }
                        break;
                    case UPDATE:
                        worker.countUpdated();
                        break;
                    case DELETE:
                        worker.countDeleted();
                        break;
                }
                // Track the indexes we've seen so we can refresh them if requested
                destinationIndicesThisBatch.add(item.getIndex());
            }

            if (task.isCancelled()) {
                logger.debug("[{}]: Finishing early because the task was cancelled", task.getId());
                finishHim(null);
                return;
            }

            addDestinationIndices(destinationIndicesThisBatch);

            if (false == failures.isEmpty()) {
                refreshAndFinish(unmodifiableList(failures), emptyList(), false);
                return;
            }

            if (mainRequest.getMaxDocs() != MAX_DOCS_ALL_MATCHES && worker.getSuccessfullyProcessed() >= mainRequest.getMaxDocs()) {
                // We've processed all the requested docs.
                refreshAndFinish(emptyList(), emptyList(), false);
                return;
            }

            onSuccess.run();
        } catch (Exception t) {
            finishHim(t);
        }
    }

    void notifyDone(long thisBatchStartTimeNS, PaginatedSearchConsumableHitsResponse asyncResponse, int batchSize) {
        if (task.isCancelled()) {
            logger.debug("[{}]: finishing early because the task was cancelled", task.getId());
            finishHim(null);
            return;
        }
        this.totalBatchSizeInSinglePaginatedSearchResponse.addAndGet(batchSize);

        if (asyncResponse.hasRemainingHits()) {
            // NB this means the next bulk task will be traced as a child of the current one, but it should really be a sibling
            // No throttle wait between the bulks of one page, the wait comes after the page's last bulk.
            onPaginatedSearchResponse(System.nanoTime(), 0, asyncResponse);
            return;
        }
        if (paginatedHitSource.hasMoreBatches() == false) {
            // A source with no cursor has nothing to ask for after this page.
            refreshAndFinish(emptyList(), emptyList(), false);
            return;
        }
        if (task.isRelocationRequested()) {
            final boolean tooYoungToRelocateAgain = task.isRelocatedTask()
                && (System.nanoTime() - task.getStartTimeNanos()) < relocationCooldownNanos;
            if (tooYoungToRelocateAgain) {
                logger.debug("skipping re-relocation for recently-relocated task [{}]", task.getId());
            } else {
                if (worker.hasNodeToRelocateTo()) {
                    final PaginatedHitSource.Response paginatedHitSourceResponse = asyncResponse.response();
                    final WorkerResumeInfo workerResumeInfo;
                    if (paginatedHitSource instanceof PitPaginatedHitSource pit) {
                        final Object[] searchAfterValues = paginatedHitSourceResponse.getSearchAfterValues();
                        if (searchAfterValues == null) {
                            throw new IllegalStateException("PIT relocation requires search_after values from the last hit");
                        }
                        final BytesReference pitIdForResume = paginatedHitSourceResponse.getPitId() != null
                            ? paginatedHitSourceResponse.getPitId()
                            : pit.getPitId();
                        final Version remoteVersion = paginatedHitSource instanceof RemotePitPaginatedHitSource s
                            ? s.remoteVersion().orElseThrow(() -> new IllegalStateException("Remote PIT version should be set"))
                            : null;
                        workerResumeInfo = new ResumeInfo.PitWorkerResumeInfo(
                            pitIdForResume,
                            searchAfterValues,
                            startTimeEpochMillis.get(),
                            worker.getStatus(),
                            remoteVersion
                        );
                    } else {
                        final Version remoteVersion = paginatedHitSource instanceof RemoteScrollablePaginatedHitSource s
                            ? s.remoteVersion().orElseThrow(() -> new IllegalStateException("Remote scroll version should be set"))
                            : null;
                        workerResumeInfo = new ResumeInfo.ScrollWorkerResumeInfo(
                            paginatedHitSourceResponse.getScrollId(),
                            startTimeEpochMillis.get(),
                            worker.getStatus(),
                            remoteVersion
                        );
                    }
                    final ResumeInfo resumeInfo = new ResumeInfo(task.relocationOrigin(), workerResumeInfo, null);
                    // This response is a local carrier for resumeInfo — for higher-level code to handle relocation and then discard.
                    // However, status must be accurate for sliced tasks only, the leader state stores this response and derives
                    // its own combined status from it to serialize to .tasks index.
                    // For non-sliced, status is unused (comes from the worker state).
                    BytesReference pitId = paginatedHitSource instanceof PitPaginatedHitSource pit ? pit.getPitId() : null;
                    final BulkByPaginatedSearchResponse response = new BulkByPaginatedSearchResponse(
                        TimeValue.MINUS_ONE,
                        task.getStatus(),
                        List.of(),
                        List.of(),
                        false,
                        resumeInfo,
                        pitId
                    );
                    // Don't call finishHim — it clears the pagination which the relocated task needs.
                    // Do close local resources (e.g. the remote REST client) that won't be reused.
                    paginatedHitSource.cleanupWithoutClosingPagination(
                        threadPool.getThreadContext().preserveContext(() -> listener.onResponse(response))
                    );
                    return;
                }
            }
            // if we can't relocate, continue. we could still finish gracefully, or eventually meet the conditions for relocation.
        }

        int totalBatchSize = totalBatchSizeInSinglePaginatedSearchResponse.getAndSet(0);
        this.lastBatchSize = totalBatchSize;
        asyncResponse.done(worker.throttleWaitTime(thisBatchStartTimeNS, System.nanoTime(), totalBatchSize));
    }

    /**
     * Start terminating a request that finished non-catastrophically by refreshing the modified indices and then proceeding to
     * {@link #finishHim(Exception, List, List, boolean)}.
     */
    void refreshAndFinish(List<Failure> indexingFailures, List<PaginatedSearchFailure> searchFailures, boolean timedOut) {
        if (task.isCancelled() || false == mainRequest.isRefresh() || destinationIndices.isEmpty()) {
            finishHim(null, indexingFailures, searchFailures, timedOut);
            return;
        }
        RefreshRequest refresh = new RefreshRequest();
        refresh.indices(destinationIndices.toArray(new String[destinationIndices.size()]));
        logger.debug("[{}]: refreshing", task.getId());
        bulkClient.admin().indices().refresh(refresh, new ActionListener<>() {
            @Override
            public void onResponse(BroadcastResponse response) {
                finishHim(null, indexingFailures, searchFailures, timedOut);
            }

            @Override
            public void onFailure(Exception e) {
                finishHim(e);
            }
        });
    }

    /**
     * When pagination used PIT and the inferred keep-alive window has passed, {@link SearchContextMissingException} failures are mapped to
     * HTTP 500; otherwise their default ({@link RestStatus#NOT_FOUND}) is preserved for BWC.
     */
    static List<PaginatedSearchFailure> remapSearchFailures(
        boolean pitPagination,
        boolean pastKeepaliveDeadline,
        List<PaginatedSearchFailure> searchFailures
    ) {
        if (pitPagination == false || pastKeepaliveDeadline == false || searchFailures.isEmpty()) {
            return searchFailures;
        }
        boolean anyScm = false;
        for (PaginatedSearchFailure f : searchFailures) {
            if (ExceptionsHelper.unwrap(f.getReason(), SearchContextMissingException.class) != null) {
                anyScm = true;
                break;
            }
        }
        if (anyScm == false) {
            return searchFailures;
        }
        List<PaginatedSearchFailure> remapped = new ArrayList<>(searchFailures.size());
        for (PaginatedSearchFailure f : searchFailures) {
            if (ExceptionsHelper.unwrap(f.getReason(), SearchContextMissingException.class) != null) {
                remapped.add(
                    new PaginatedSearchFailure(f.getReason(), f.getIndex(), f.getShardId(), f.getNodeId(), RestStatus.INTERNAL_SERVER_ERROR)
                );
            } else {
                remapped.add(f);
            }
        }
        return remapped;
    }

    /**
     * Same policy as {@link #remapSearchFailures} for catastrophic failure on {@link ActionListener#onFailure}.
     */
    static Exception maybeWrapCatastrophicFailure(boolean pitPagination, boolean pastKeepaliveDeadline, Exception failure) {
        if (failure == null || pitPagination == false || pastKeepaliveDeadline == false) {
            return failure;
        }
        if (ExceptionsHelper.unwrap(failure, SearchContextMissingException.class) == null) {
            return failure;
        }
        Throwable root = ExceptionsHelper.unwrapCause(failure);
        String message = root.getMessage();
        return new ElasticsearchStatusException(
            message != null ? message : "search context missing",
            RestStatus.INTERNAL_SERVER_ERROR,
            failure
        );
    }

    /**
     * Finish the request.
     *
     * @param failure if non null then the request failed catastrophically with this exception
     */
    protected void finishHim(Exception failure) {
        logger.debug(() -> "[" + task.getId() + "]: finishing with a catastrophic failure", failure);
        finishHim(failure, emptyList(), emptyList(), false);
    }

    /**
     * Finish the request.
     * @param failure if non null then the request failed catastrophically with this exception
     * @param indexingFailures any indexing failures accumulated during the request
     * @param searchFailures any search failures accumulated during the request
     * @param timedOut have any of the sub-requests timed out?
     */
    protected void finishHim(
        Exception failure,
        List<Failure> indexingFailures,
        List<PaginatedSearchFailure> searchFailures,
        boolean timedOut
    ) {
        logger.debug("[{}]: finishing without any catastrophic failures", task.getId());
        if (bulkByPaginatedSearchSearchContextMetrics != null
            && searchContextKeepaliveDeadline.shouldRecordKeepaliveExpiry(failure, searchFailures)) {
            bulkByPaginatedSearchSearchContextMetrics.recordKeepaliveExpiry(bulkByPaginatedSearchTaskKind, remoteBulkByPaginatedSearch);
            logger.warn(
                "[{}]: bulk-by-paginated-search [{}] ({}) likely failed because the {} keep-alive expired",
                task.getId(),
                bulkByPaginatedSearchTaskKind.attributeValue(),
                remoteBulkByPaginatedSearch
                    ? BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_REMOTE
                    : BulkByPaginatedSearchSearchContextMetrics.ATTRIBUTE_VALUE_SEARCH_SOURCE_LOCAL,
                paginatedHitSource instanceof PitPaginatedHitSource ? "point-in-time" : "scroll"
            );
        }
        final boolean pitPagination = paginatedHitSource instanceof PitPaginatedHitSource;
        final boolean pastKeepaliveDeadline = searchContextKeepaliveDeadline.isPastKeepaliveDeadline();
        final List<PaginatedSearchFailure> resolvedSearchFailures = remapSearchFailures(
            pitPagination,
            pastKeepaliveDeadline,
            searchFailures
        );
        final Exception resolvedFailure = maybeWrapCatastrophicFailure(pitPagination, pastKeepaliveDeadline, failure);
        requestFinishing.set(true);
        // Atomically claim the current response. If prepareBulkRequest already claimed it (null), this is a no-op.
        // If we win the CAS, we release any hits that were not yet consumed (i.e. from consumedOffset to end).
        // This covers: prepareBulkRequest hasn't run yet (consumedOffset == 0) and the maxDocs partial-batch case.
        PaginatedSearchConsumableHitsResponse toRelease = currentPaginatedSearchResponse.getAndSet(null);
        if (toRelease != null) {
            toRelease.releaseRemainingHits();
        }
        paginatedHitSource.close(threadPool.getThreadContext().preserveContext(() -> {
            if (resolvedFailure == null) {
                BulkByPaginatedSearchResponse response = buildResponse(
                    timeValueMillis(System.currentTimeMillis() - startTimeEpochMillis.get()),
                    indexingFailures,
                    resolvedSearchFailures,
                    timedOut
                );
                listener.onResponse(response);
            } else {
                listener.onFailure(resolvedFailure);
            }
        }));
    }

    /**
     * Get the backoff policy for use with retries.
     */
    BackoffPolicy buildBackoffPolicy() {
        return exponentialBackoff(mainRequest.getRetryBackoffInitialTime(), mainRequest.getMaxRetries());
    }

    /**
     * Add to the list of indices that were modified by this request. This is the list of indices refreshed at the end of the request if the
     * request asks for a refresh.
     */
    void addDestinationIndices(Collection<String> indices) {
        destinationIndices.addAll(indices);
    }

    /**
     * Set the last returned scrollId. Exists entirely for testing.
     */
    void setScroll(String scroll) {
        if (paginatedHitSource instanceof ScrollablePaginatedHitSource scrollable) {
            scrollable.setScrollId(scroll);
        }
    }

    /**
     * Set the search_after values for the next batch. Exists entirely for testing.
     */
    void setSearchAfterValues(Object[] searchAfterValues) {
        if (paginatedHitSource instanceof PitPaginatedHitSource pit) {
            pit.setSearchAfterValues(searchAfterValues);
        }
    }

    /**
     * Seeds {@link #currentPaginatedSearchResponse} for tests that need a specific response ref before {@link #prepareBulkRequest}
     * (e.g. partial-batch / terminal-finish scenarios). Exists entirely for testing.
     */
    void setCurrentPaginatedSearchResponseForTests(PaginatedSearchConsumableHitsResponse response) {
        currentPaginatedSearchResponse.set(response);
    }

    private static void releaseHits(List<? extends PaginatedHitSource.Hit> hits) {
        for (PaginatedHitSource.Hit hit : hits) {
            hit.release();
        }
    }

    private boolean tryReleaseCurrentResponse(PaginatedSearchConsumableHitsResponse expected) {
        if (currentPaginatedSearchResponse.compareAndSet(expected, null)) {
            expected.releaseRemainingHits();
            return true;
        }
        return false;
    }

    private void recordFailure(Failure failure, List<Failure> failures) {
        if (failure.getStatus() == CONFLICT) {
            worker.countVersionConflict();
            if (false == mainRequest.isAbortOnVersionConflict()) {
                return;
            }
        }
        failures.add(failure);
    }

    /**
     * Wrapper for the {@link DocWriteRequest} that are used in this action class.
     */
    public interface RequestWrapper<Self extends DocWriteRequest<Self>> {

        void setIndex(String index);

        String getIndex();

        void setId(String id);

        String getId();

        void setVersion(long version);

        long getVersion();

        void setVersionType(VersionType versionType);

        void setRouting(String routing);

        String getRouting();

        boolean isRoutingFromSlice();

        void setRoutingFromSlice(boolean routingFromSlice);

        void setSource(Map<String, Object> source);

        Map<String, Object> getSource();

        Self self();
    }

    /**
     * {@link RequestWrapper} for {@link IndexRequest}
     */
    public static class IndexRequestWrapper implements RequestWrapper<IndexRequest> {

        private final IndexRequest request;

        IndexRequestWrapper(IndexRequest request) {
            this.request = Objects.requireNonNull(request, "Wrapped IndexRequest can not be null");
        }

        @Override
        public void setIndex(String index) {
            request.index(index);
        }

        @Override
        public String getIndex() {
            return request.index();
        }

        @Override
        public void setId(String id) {
            request.id(id);
        }

        @Override
        public String getId() {
            return request.id();
        }

        @Override
        public void setVersion(long version) {
            request.version(version);
        }

        @Override
        public long getVersion() {
            return request.version();
        }

        @Override
        public void setVersionType(VersionType versionType) {
            request.versionType(versionType);
        }

        @Override
        public void setRouting(String routing) {
            request.routing(routing);
        }

        @Override
        public String getRouting() {
            return request.routing();
        }

        @Override
        public boolean isRoutingFromSlice() {
            return request.isRoutingFromSlice();
        }

        @Override
        public void setRoutingFromSlice(boolean routingFromSlice) {
            request.setRoutingFromSlice(routingFromSlice);
        }

        @Override
        public Map<String, Object> getSource() {
            return request.sourceAsMap();
        }

        @Override
        public void setSource(Map<String, Object> source) {
            // Write the source into small pages instead of one large byte array. Large arrays waste heap that the circuit breaker
            // does not account for, which can lead to an OOM on large documents.
            try (XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON, new BytesStreamOutput())) {
                request.source(BytesReference.bytes(builder.map(source)), XContentType.JSON);
            } catch (IOException e) {
                throw new ElasticsearchGenerationException("Failed to generate source", e);
            }
        }

        @Override
        public IndexRequest self() {
            return request;
        }
    }

    /**
     * Wraps a {@link IndexRequest} in a {@link RequestWrapper}
     */
    public static RequestWrapper<IndexRequest> wrap(IndexRequest request) {
        return new IndexRequestWrapper(request);
    }

    /**
     * {@link RequestWrapper} for {@link DeleteRequest}
     */
    public static class DeleteRequestWrapper implements RequestWrapper<DeleteRequest> {

        private final DeleteRequest request;

        DeleteRequestWrapper(DeleteRequest request) {
            this.request = Objects.requireNonNull(request, "Wrapped DeleteRequest can not be null");
        }

        @Override
        public void setIndex(String index) {
            request.index(index);
        }

        @Override
        public String getIndex() {
            return request.index();
        }

        @Override
        public void setId(String id) {
            request.id(id);
        }

        @Override
        public String getId() {
            return request.id();
        }

        @Override
        public void setVersion(long version) {
            request.version(version);
        }

        @Override
        public long getVersion() {
            return request.version();
        }

        @Override
        public void setVersionType(VersionType versionType) {
            request.versionType(versionType);
        }

        @Override
        public void setRouting(String routing) {
            request.routing(routing);
        }

        @Override
        public String getRouting() {
            return request.routing();
        }

        @Override
        public void setRoutingFromSlice(boolean routingFromSlice) {
            request.setRoutingFromSlice(routingFromSlice);
        }

        @Override
        public boolean isRoutingFromSlice() {
            return request.isRoutingFromSlice();
        }

        @Override
        public Map<String, Object> getSource() {
            throw new UnsupportedOperationException("unable to get source from action request [" + request.getClass() + "]");
        }

        @Override
        public void setSource(Map<String, Object> source) {
            throw new UnsupportedOperationException("unable to set [source] on action request [" + request.getClass() + "]");
        }

        @Override
        public DeleteRequest self() {
            return request;
        }
    }

    /**
     * Wraps a {@link DeleteRequest} in a {@link RequestWrapper}
     */
    public static RequestWrapper<DeleteRequest> wrap(DeleteRequest request) {
        return new DeleteRequestWrapper(request);
    }

    /**
     * Apply a {@link Script} to a {@link RequestWrapper}
     */
    public abstract static class ScriptApplier<T extends Metadata>
        implements
            BiFunction<RequestWrapper<?>, PaginatedHitSource.Hit, RequestWrapper<?>> {

        // "index" is the default operation
        protected static final String INDEX = "index";

        private final WorkerBulkByPaginatedSearchTaskState taskWorker;
        protected final ScriptService scriptService;
        protected final Script script;
        protected final Map<String, Object> params;
        protected final LongSupplier nowInMillisSupplier;

        public ScriptApplier(
            WorkerBulkByPaginatedSearchTaskState taskWorker,
            ScriptService scriptService,
            Script script,
            Map<String, Object> params,
            LongSupplier nowInMillisSupplier
        ) {
            this.taskWorker = taskWorker;
            this.scriptService = scriptService;
            this.script = script;
            this.params = params;
            this.nowInMillisSupplier = nowInMillisSupplier;
        }

        @Override
        public RequestWrapper<?> apply(RequestWrapper<?> request, PaginatedHitSource.Hit doc) {
            if (script == null) {
                return request;
            }

            CtxMap<T> ctxMap = execute(doc, request.getSource(), request.isRoutingFromSlice());

            T metadata = ctxMap.getMetadata();

            request.setSource(ctxMap.getSource());

            updateRequest(request, metadata);

            return requestFromOp(request, metadata.getOp());
        }

        /**
         * Run the script for {@code doc}; {@code routingFromSlice} is whether the request built for it is slice-routed.
         */
        protected abstract CtxMap<T> execute(PaginatedHitSource.Hit doc, Map<String, Object> source, boolean routingFromSlice);

        protected Runnable buildCancellationCheck() {
            BulkByPaginatedSearchTask task = taskWorker.getTask();
            return () -> { if (task.isCancelled()) throw new TaskCancelledException(task.getReasonCancelled()); };
        }

        protected abstract void updateRequest(RequestWrapper<?> request, T metadata);

        protected RequestWrapper<?> requestFromOp(RequestWrapper<?> request, String op) {
            switch (op) {
                case "noop" -> {
                    taskWorker.countNoop();
                    return null;
                }
                case "delete" -> {
                    RequestWrapper<DeleteRequest> delete = wrap(new DeleteRequest(request.getIndex(), request.getId()));
                    delete.setVersion(request.getVersion());
                    delete.setVersionType(VersionType.INTERNAL);
                    delete.setRouting(request.getRouting());
                    delete.setRoutingFromSlice(request.isRoutingFromSlice());
                    delete.self().setIfSeqNo(request.self().ifSeqNo());
                    delete.self().setIfPrimaryTerm(request.self().ifPrimaryTerm());
                    return delete;
                }
                case INDEX -> {
                    return request;
                }
                default -> throw new IllegalArgumentException("Unsupported operation type change from [" + INDEX + "] to [" + op + "]");
            }
        }
    }

    static class PaginatedSearchConsumableHitsResponse {
        private final PaginatedHitSource.AsyncResponse asyncResponse;
        private final List<? extends PaginatedHitSource.Hit> hits;
        /**
         * Volatile for cross-thread visibility when {@link #remainingHits()} / {@link #hasRemainingHits()}
         * are read while another thread updates this field. {@link #consumeHits} uses a non-atomic
         * read-then-add on this value; {@code volatile} does not make that sequence atomic—callers rely
         * on at most one thread executing {@code consumeHits} per response, coordinated by
         * {@link AbstractAsyncBulkByPaginatedSearchAction#currentPaginatedSearchResponse} CAS, not on this field alone.
         */
        private volatile int consumedOffset = 0;
        /**
         * The number of bulks sent for this page. Prepare steps for one page run one at a time, because each is scheduled by the bulk
         * before it completing, so the plain increment has one writer. Each step counts before handing its bulk to the send path,
         * because the next step can start as soon as that bulk completes. {@code volatile} makes the value visible to that next step
         * on another thread.
         */
        private volatile int bulksSent = 0;
        private final Releasable releaseRemainingHitsOnce;

        PaginatedSearchConsumableHitsResponse(PaginatedHitSource.AsyncResponse asyncResponse) {
            this.asyncResponse = asyncResponse;
            this.hits = asyncResponse.response().getHits();
            this.releaseRemainingHitsOnce = Releasables.releaseOnce(this::doReleaseRemainingHits);
        }

        PaginatedHitSource.Response response() {
            return asyncResponse.response();
        }

        /**
         * The next {@code max} unconsumed hits, or fewer if the page has fewer left, without consuming them.
         */
        List<? extends PaginatedHitSource.Hit> peekHits(int max) {
            return hits.subList(consumedOffset, consumedOffset + Math.min(max, remainingHits()));
        }

        List<? extends PaginatedHitSource.Hit> consumeHits(int numberOfHits) {
            if (numberOfHits < 0) {
                throw new IllegalArgumentException("Invalid number of hits to consume [" + numberOfHits + "]");
            }

            if (numberOfHits > remainingHits()) {
                throw new IllegalArgumentException(
                    "Unable to provide [" + numberOfHits + "] hits as there are only [" + remainingHits() + "] hits available"
                );
            }

            int start = consumedOffset;
            consumedOffset += numberOfHits;
            return hits.subList(start, consumedOffset);
        }

        boolean hasRemainingHits() {
            return remainingHits() > 0;
        }

        /**
         * Counts a bulk about to be sent for this page and returns how many have been sent so far, including this one.
         */
        int countBulkSent() {
            return ++bulksSent;
        }

        /**
         * The number of bulks sent for this page so far.
         */
        int bulksSent() {
            return bulksSent;
        }

        int remainingHits() {
            return hits.size() - consumedOffset;
        }

        /**
         * Release only the unconsumed hits (from consumedOffset to end). Safe to call from multiple
         * threads concurrently — only the first call releases; subsequent calls are no-ops. This
         * prevents double-release in the window where both prepareBulkRequest (via the requestFinishing
         * path) and finishHim can hold a reference to this response simultaneously.
         */
        void releaseRemainingHits() {
            releaseRemainingHitsOnce.close();
        }

        /**
         * Releases the breaker charge for the page once all its hits have been consumed. Hits left for a later bulk, because the page
         * was split by the bulk size or cut short by {@code maxDocs}, keep it charged. That bulk, or {@link #releaseRemainingHits()},
         * releases it.
         */
        void releaseChargeIfConsumed() {
            if (hasRemainingHits() == false) {
                asyncResponse.response().closeBodyReleasable();
            }
        }

        private void doReleaseRemainingHits() {
            for (; consumedOffset < hits.size(); consumedOffset++) {
                hits.get(consumedOffset).release();
            }
            asyncResponse.response().closeBodyReleasable();
        }

        void done(TimeValue extraKeepAlive) {
            asyncResponse.done(extraKeepAlive);
        }
    }
}
