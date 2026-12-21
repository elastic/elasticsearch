/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.io.stream.CountingStreamOutput;
import org.elasticsearch.common.io.stream.DelayableWriteable;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightField;
import org.elasticsearch.search.profile.SearchProfileResults;
import org.elasticsearch.search.suggest.Suggest;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.Text;

import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static org.elasticsearch.common.lucene.Lucene.writeExplanation;

public class TransportMultiSearchAction extends HandledTransportAction<MultiSearchRequest, MultiSearchResponse> {

    public static final String NAME = "indices:data/read/msearch";
    public static final ActionType<MultiSearchResponse> TYPE = new ActionType<>(NAME);
    private static final Logger logger = LogManager.getLogger(TransportMultiSearchAction.class);

    /** Breaker label for a buffered sub-search response; maps to {@link ChildMemoryCircuitBreaker#CATEGORY_MSEARCH}. */
    static final String MSEARCH_RESPONSE_BREAKER_LABEL = ChildMemoryCircuitBreaker.CATEGORY_MSEARCH + "[response]";

    /** Breaker label for bytes reserved for a buffered failure item; maps to {@link ChildMemoryCircuitBreaker#CATEGORY_MSEARCH}. */
    static final String MSEARCH_FAILURE_BREAKER_LABEL = ChildMemoryCircuitBreaker.CATEGORY_MSEARCH + "[failure]";

    /**
     * Fixed per-response overhead charged against the circuit breaker for every sub-search
     * response, regardless of the number of hits.
     * <p>
     * Covers the following objects (64-bit JVM, compressed oops):
     * <ul>
     *   <li>{@code SearchResponse} shell — 16 B header + ~10 reference fields ≈ 56 B</li>
     *   <li>{@code SearchHits} wrapper — 16 B header + hits array ref + 3 primitive fields ≈ 48 B</li>
     *   <li>{@code TotalHits} — 16 B header + long + enum ref ≈ 32 B</li>
     *   <li>{@code Clusters} metadata object + its internal maps ≈ 80 B</li>
     *   <li>Empty {@code ShardSearchFailure[]} array ≈ 16 B</li>
     *   <li>{@code SimpleRefCounted}, {@code LeakTracker} wrapper, and release-tracking lists ≈ 120 B</li>
     *   <li>Miscellaneous padding and amortised per-response allocations ≈ 140 B</li>
     * </ul>
     * Rounds to 512 B as a conservative upper bound; intentionally over-estimates the structural
     * shell to account for amortised per-response allocations not sized individually.
     */
    static final long BASE_RESPONSE_OVERHEAD = 512L;

    /**
     * Per-hit structural overhead charged against the circuit breaker for each {@link SearchHit},
     * excluding source bytes and field entries (both measured separately).
     * <p>
     * Covers the following objects (64-bit JVM, compressed oops):
     * <ul>
     *   <li>{@code SearchHit} shell — 16 B header + ~10 reference/primitive fields ≈ 96 B</li>
     *   <li>{@code _id} String object + its {@code char[]} backing array (avg 16-char id) ≈ 72 B</li>
     *   <li>{@code documentFields} {@code HashMap} shell + internal {@code Node[]} array ≈ 48 B</li>
     *   <li>{@code metaFields} {@code HashMap} shell + internal {@code Node[]} array ≈ 48 B</li>
     *   <li>{@code SearchShardTarget} + {@code ShardId} + index-name String (amortised) ≈ 96 B</li>
     *   <li>Miscellaneous per-hit padding ≈ 40 B</li>
     * </ul>
     * Source bytes are measured precisely via {@link SearchHit#rawSourceLength()}.
     * Field entries are counted separately via {@link #PER_FIELD_OVERHEAD}.
     * Sort values ({@link org.elasticsearch.search.SearchSortValues}) are charged separately in
     * {@link #estimateHitBytes} when present.
     * Matched queries ({@code matched_queries}) and nested identity ({@code _nested}) are not
     * estimated — both are typically small but represent known omissions.
     * Rounds to 400 B as a conservative upper bound for the shell components listed above.
     */
    static final long PER_HIT_OBJECT_OVERHEAD = 400L;

    /**
     * Per-field-entry structural overhead charged against the circuit breaker for each entry
     * across {@link SearchHit#getDocumentFields()} and {@link SearchHit#getMetadataFields()}.
     * Does not include the stored values inside the field (e.g. a large {@code keyword} value).
     * <p>
     * Covers the following objects (64-bit JVM, compressed oops):
     * <ul>
     *   <li>{@code HashMap.Node} shell — 16 B header + hash int + 3 refs ≈ 32 B</li>
     *   <li>Field-name {@code String} object + its {@code char[]} backing array (avg 16-char name) ≈ 72 B</li>
     *   <li>{@code DocumentField} shell — 16 B header + name ref + values ref ≈ 24 B</li>
     *   <li>{@code ArrayList} for values — 16 B header + elementData ref + size int ≈ 32 B</li>
     *   <li>Minimum {@code Object[]} backing array (capacity 1) ≈ 24 B</li>
     * </ul>
     * Rounds to 200 B as a conservative upper bound. Stored field values are sized separately
     * via {@link #estimateValueBytes} for each value in {@link DocumentField#getValues()}.
     */
    static final long PER_FIELD_OVERHEAD = 200L;

    /**
     * Multiplier applied to wire-serialised byte counts (from {@link #tryCountSerializedBytes})
     * to approximate coordinator heap for suggest, profile, CCS cluster metadata, and highlight
     * fields. These structures carry Java collection nodes and object shells beyond their wire
     * content. Using 2× is a conservative lower bound.
     * <p>
     * Shard failures are NOT sized with this factor; they use {@link #estimateExceptionBytes}
     * directly so that {@code StackTraceElement} depth and cause chains are measured structurally.
     */
    static final long SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR = 2L;

    /**
     * Heap cost of a single {@link StackTraceElement} (64-bit JVM, compressed oops), including
     * the object shell (~48 B on Java 9+ with classLoaderName/moduleName/moduleVersion fields)
     * plus the class-name {@code String} shell and backing array, sized conservatively as if the
     * string is <em>not</em> interned. Class names are often interned by the JVM bootstrap
     * class loader, but shard failures from hot-deploy plugins or OSGi bundles may hold
     * non-interned strings. Method and file-name strings are smaller and absorbed by the flat
     * constant.
     */
    static final long PER_STACK_FRAME_BYTES = 200L;

    /**
     * Fixed overhead per {@link ShardSearchFailure} entry: the failure object shell (~32 B),
     * its {@link org.elasticsearch.search.SearchShardTarget} reference and shell (~120 B), plus
     * padding. Does not include the exception or its stack trace (sized by
     * {@link #estimateExceptionBytes}) or the {@code reason()} string (sized separately as
     * {@code 32 + reason.length()}).
     */
    static final long PER_SHARD_FAILURE_OVERHEAD = 160L;

    /**
     * Wire-byte fallback returned by {@link #tryCountSerializedBytes} when serialisation fails.
     * Callers multiply by {@link #SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR}, so the effective heap
     * charge per failed component is {@code 2 × 1024 = 2 KiB}. This prevents the breaker from
     * being completely blind to a component whose true size is unknown.
     */
    static final long SERIALISED_BYTES_FAILURE_FALLBACK = 1024L;

    /** Fixed overhead for a failure {@code MultiSearchResponse.Item} shell plus its array slot. */
    static final long BASE_FAILURE_ITEM_OVERHEAD = 64L;

    private final int allocatedProcessors;
    private final ClusterService clusterService;
    private final LongSupplier relativeTimeProvider;
    private final NodeClient client;
    private final ProjectResolver projectResolver;
    private final CircuitBreaker circuitBreaker;

    @Inject
    public TransportMultiSearchAction(
        Settings settings,
        TransportService transportService,
        ClusterService clusterService,
        ActionFilters actionFilters,
        NodeClient client,
        ProjectResolver projectResolver,
        CircuitBreakerService circuitBreakerService
    ) {
        this(
            actionFilters,
            transportService,
            clusterService,
            EsExecutors.allocatedProcessors(settings),
            System::nanoTime,
            client,
            projectResolver,
            circuitBreakerService.getBreaker(CircuitBreaker.REQUEST)
        );
    }

    TransportMultiSearchAction(
        ActionFilters actionFilters,
        TransportService transportService,
        ClusterService clusterService,
        int allocatedProcessors,
        LongSupplier relativeTimeProvider,
        NodeClient client,
        ProjectResolver projectResolver,
        CircuitBreaker circuitBreaker
    ) {
        super(TYPE.name(), transportService, actionFilters, MultiSearchRequest::new, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.clusterService = clusterService;
        this.allocatedProcessors = allocatedProcessors;
        this.relativeTimeProvider = relativeTimeProvider;
        this.client = client;
        this.projectResolver = projectResolver;
        this.circuitBreaker = circuitBreaker;
    }

    @Override
    protected void doExecute(Task task, MultiSearchRequest request, ActionListener<MultiSearchResponse> listener) {
        final long relativeStartTime = relativeTimeProvider.getAsLong();

        ClusterState clusterState = clusterService.state();
        clusterState.blocks().globalBlockedRaiseException(projectResolver.getProjectId(), ClusterBlockLevel.READ);

        int maxConcurrentSearches = request.maxConcurrentSearchRequests();
        if (maxConcurrentSearches == MultiSearchRequest.MAX_CONCURRENT_SEARCH_REQUESTS_DEFAULT) {
            maxConcurrentSearches = defaultMaxConcurrentSearches(allocatedProcessors, clusterState);
        }

        Queue<SearchRequestSlot> searchRequestSlots = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < request.requests().size(); i++) {
            SearchRequest searchRequest = request.requests().get(i);
            searchRequest.setParentTask(client.getLocalNodeId(), task.getId());
            searchRequest.setBufferSubSearchResponseForMultiSearch(true);
            searchRequestSlots.add(new SearchRequestSlot(searchRequest, i));
        }

        int numRequests = request.requests().size();
        final AtomicArray<MultiSearchResponse.Item> responses = new AtomicArray<>(numRequests);
        final AtomicInteger responseCounter = new AtomicInteger(numRequests);
        // Each completed sub-search stays in {@code responses} until the last one finishes. Incremental bytes (hits,
        // suggest, etc.) and failure-item bytes are reserved here; query-phase aggregation bytes are handed off from
        // {@link QueryPhaseResultConsumer} and released together when the combined {@link MultiSearchResponse} is delivered.
        final MultiSearchBreakerAccounting breakerAccounting = new MultiSearchBreakerAccounting((CancellableTask) task);
        final ActionListener<MultiSearchResponse> breakerReleasingListener = ActionListener.runAfter(
            listener,
            breakerAccounting::releaseAll
        );
        int numConcurrentSearches = Math.min(numRequests, maxConcurrentSearches);
        for (int i = 0; i < numConcurrentSearches; i++) {
            executeSearch(searchRequestSlots, responses, responseCounter, breakerReleasingListener, relativeStartTime, breakerAccounting);
        }
    }

    /*
     * This is not perfect and makes a big assumption, that all nodes have the same thread pool size / have the number of processors and
     * that shard of the indices the search requests go to are more or less evenly distributed across all nodes in the cluster. But I think
     * it is a good enough default for most cases, if not then the default should be overwritten in the request itself.
     */
    public static int defaultMaxConcurrentSearches(final int allocatedProcessors, final ClusterState state) {
        int numDateNodes = state.getNodes().getDataNodes().size();
        // we bound the default concurrency to preserve some search thread pool capacity for other searches
        final int defaultSearchThreadPoolSize = Math.min(ThreadPool.searchOrGetThreadPoolSize(allocatedProcessors), 10);
        return Math.max(1, numDateNodes * defaultSearchThreadPoolSize);
    }

    /**
     * Estimates coordinator heap for a single sub-search {@link SearchResponse} while it is buffered in the msearch
     * {@link AtomicArray}. Used with {@link CircuitBreaker#REQUEST} in post-receipt reservation: the estimate is taken
     * when the response arrives, not from request metadata alone. {@link SearchResponseMerger} also uses it for the cluster
     * responses of a cross-cluster search while they wait to be merged.
     * <p>
     * Included:
     * <ul>
     *   <li>Response shell ({@link #BASE_RESPONSE_OVERHEAD}).</li>
     *   <li>Top-level and nested hits ({@link #estimateHitBytes}), unless the response holds the coordinating node's
     *       fetch charge for them ({@link SearchResponse#hasCoordinatorFetchCharge()}), which stays on the request
     *       breaker while the response is buffered.</li>
     *   <li>Merged aggregations when {@link SearchResponse#getQueryPhaseAggregationBreakerBytes()} is zero
     *       (no handoff from {@link QueryPhaseResultConsumer}), by the size they were read with off the wire if known, otherwise
     *       via {@link DelayableWriteable#getUncompressedSerializedSize}. When handoff bytes are non-zero, aggregations
     *       are already on the request breaker from query-phase reduce and are not counted again here.
     *       A {@code top_hits} aggregation embeds hits in the agg tree, so the same document bytes may be
     *       counted both there and in top-level hits — a known over-estimate.</li>
     *   <li>Shard failures — sized structurally via {@link #estimateExceptionBytes} per cause chain
     *       plus {@link #PER_SHARD_FAILURE_OVERHEAD} per entry, plus the {@code reason()} string
     *       ({@link ShardSearchFailure#reason()}, which holds the full formatted stack trace as
     *       {@link org.elasticsearch.ExceptionsHelper#stackTrace ExceptionsHelper.stackTrace}).
     *       This charges for {@code StackTraceElement} arrays proportional to actual stack depth
     *       and treats class-name strings as non-interned (conservative). Wire serialisation is
     *       not used here because wire bytes can be smaller than heap for deep stacks with
     *       non-interned strings (plugin/OSGi class loaders).</li>
     *   <li>Suggest results ({@link Suggest}), profile results ({@link SearchProfileResults}),
     *       CCS clusters metadata ({@link SearchResponse.Clusters}), highlight fragments
     *       ({@link HighlightField}), and explanations ({@link org.apache.lucene.search.Explanation})
     *       — each serialised via {@link CountingStreamOutput} then multiplied by
     *       {@link #SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR} to account for Java object overhead
     *       beyond wire bytes (collection nodes in suggest/profile structures, Text shells in
     *       highlights). Completion option hits are left out of the suggest results when the fetch phase charged them. A
     *       cross-cluster search that minimizes roundtrips doesn't run that phase for its remote clusters, so their option hits
     *       are counted here. If it also searched the local cluster, the local option hits are counted twice, since the merged
     *       response doesn't record which option hits its charge covers.
     *       CCS clusters are only counted when per-cluster tracking is active
     *       ({@link SearchResponse.Clusters#hasClusterObjects()} is true); for non-CCS searches the
     *       Clusters object holds only three integers already absorbed by {@link #BASE_RESPONSE_OVERHEAD}.
     *       For CCS, per-cluster {@link ShardSearchFailure} entries may overlap with top-level shard
     *       failures, resulting in a known over-estimate.</li>
     *   <li>Stored {@link DocumentField} values — sized via {@link #estimateValueBytes}
     *       per value per hit; complements the structural overhead in {@link #PER_FIELD_OVERHEAD}.</li>
     * </ul>
     * Estimates use stored {@link SearchHit#rawSourceLength()} and never call
     * {@link SearchHit#getSourceRef()}, which can decompress and mutate {@code _source}.
     * <p>
     * <strong>Post-materialization limitation:</strong> estimation runs after the sub-search
     * response has already been fully allocated on the coordinator heap. The breaker therefore
     * protects against unbounded <em>accumulation</em> across multiple buffered sub-responses
     * (each new response is checked against the running total before being added to the
     * {@link AtomicArray}), but it cannot prevent a single large response from consuming
     * significant heap before the check fires.
     * <p>
     * Cost scales with hit count, and with the aggregations when they weren't read off the wire; highlight, explanation and
     * aggregation serialisation dominate for rich responses.
     * This method runs on the response-handling thread.
     */
    public static long estimateActualBytes(SearchResponse response) {
        long bytes = BASE_RESPONSE_OVERHEAD;

        // One CountingStreamOutput for the entire estimation: reset() before each use.
        CountingStreamOutput counter = new CountingStreamOutput();
        counter.setTransportVersion(TransportVersion.current());

        if (response.hasCoordinatorFetchCharge() == false) {
            for (SearchHit hit : response.getHits().getHits()) {
                bytes += estimateHitBytes(hit, counter);
            }
        }

        // Aggregations the response already holds a charge for are not counted again.
        if (response.hasAggregations()
            && response.getQueryPhaseAggregationBreakerBytes() == 0
            && response.hasAggregationCharge() == false) {
            long serializedAggregations = response.serializedAggregationsBytes();
            if (serializedAggregations >= 0) {
                // The size the sender wrote, in its own version's format. At the current version it is what counting would give.
                bytes += serializedAggregations;
            } else {
                try {
                    bytes += DelayableWriteable.getUncompressedSerializedSize(response.getAggregations());
                } catch (Exception e) {
                    logger.warn("msearch circuit breaker: failed to estimate aggregation bytes", e);
                }
            }
        }

        bytes += estimateShardFailureBytes(response.getShardFailures());

        Suggest suggest = response.getSuggest();
        if (suggest != null) {
            // The fetch phase charges the completion options with the other hits. A cross-cluster search that minimizes roundtrips doesn't
            // fetch its remote clusters' hits here, so their option hits are counted. The local ones are counted too, even though they
            // are already charged.
            boolean optionHitsCharged = response.hasCoordinatorFetchCharge()
                && Boolean.TRUE.equals(response.getClusters().isCcsMinimizeRoundtrips()) == false;
            bytes += estimateSuggestBytes(counter, suggest, optionHitsCharged);
        }

        SearchProfileResults profileResults = response.getSearchProfileResults();
        if (profileResults != null) {
            bytes += SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * tryCountSerializedBytes(
                counter,
                profileResults,
                "msearch circuit breaker: failed to estimate profile bytes"
            );
        }

        // CCS only: for non-CCS responses the Clusters object holds just three integers, already
        // absorbed by BASE_RESPONSE_OVERHEAD. Only serialize when per-cluster tracking is active.
        SearchResponse.Clusters clusters = response.getClusters();
        if (clusters.hasClusterObjects()) {
            bytes += SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * tryCountSerializedBytes(
                counter,
                clusters,
                "msearch circuit breaker: failed to estimate cluster bytes"
            );
        }

        return bytes;
    }

    /**
     * Estimates the suggest results like {@link #tryCountSerializedBytes}, leaving out the completion option hits if
     * {@code optionHitsCharged}, since the coordinating node's fetch charge already covers them.
     */
    private static long estimateSuggestBytes(CountingStreamOutput counter, Suggest suggest, boolean optionHitsCharged) {
        // Counts the suggestion and its option hits in one try, so a hit that fails to count never subtracts the fallback.
        try {
            counter.reset();
            suggest.writeTo(counter);
            long bytes = counter.position();
            if (optionHitsCharged) {
                // Null when there are no completion option hits.
                List<SearchHit> optionHits = suggest.collectCompletionOptionHits(false);
                for (SearchHit hit : optionHits == null ? List.<SearchHit>of() : optionHits) {
                    counter.reset();
                    hit.writeTo(counter);
                    bytes -= counter.position();
                }
            }
            return SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * Math.max(0L, bytes);
        } catch (Exception e) {
            counter.reset();
            logger.warn("msearch circuit breaker: failed to estimate suggest bytes", e);
            return SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * SERIALISED_BYTES_FAILURE_FALLBACK;
        }
    }

    /**
     * Counts bytes that {@code writeable} would occupy when serialised to the transport wire format.
     * Resets {@code counter} before writing and reads {@link CountingStreamOutput#position()} after.
     * Returns {@link #SERIALISED_BYTES_FAILURE_FALLBACK} and logs a warning if serialisation raises
     * an unexpected exception; in that case {@code counter} is reset so the next call starts from a
     * clean state.
     * <p>
     * Callers must multiply the result by {@link #SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR} to convert
     * wire bytes to a heap estimate.
     */
    private static long tryCountSerializedBytes(CountingStreamOutput counter, Writeable writeable, String logMessage) {
        try {
            counter.reset();
            writeable.writeTo(counter);
            return counter.position();
        } catch (Exception e) {
            counter.reset();
            logger.warn(logMessage, e);
            return SERIALISED_BYTES_FAILURE_FALLBACK;
        }
    }

    /**
     * Estimates coordinator heap for a {@link Throwable} and its full cause/suppressed chain.
     * Covers the exception object shell, {@code StackTraceElement[]} array, per-frame cost
     * ({@link #PER_STACK_FRAME_BYTES}), and the unique message {@code String}.
     * <p>
     * Class-name strings in {@code StackTraceElement} are treated as <em>non-interned</em>
     * (conservative upper bound); in practice the JVM often interns them, so this over-estimates
     * for standard class-loader paths while correctly sizing failures from hot-deploy code.
     * The message string is always unique (never interned) and is charged at its character count.
     * <p>
     * Recursion is capped at 10 levels. Cause chains cannot be circular (the JVM's
     * {@code initCause} prevents it), but suppressed-exception graphs have no such guarantee:
     * {@code addSuppressed} only guards against self-suppression, so a two-node suppressed
     * cycle is legal Java. The depth cap prevents a pathological graph from causing a
     * {@link StackOverflowError}. Shard failure chains are typically 2–4 levels deep, so
     * the cap does not affect real-world accuracy.
     */
    static long estimateExceptionBytes(Throwable t) {
        return estimateExceptionBytes(t, 10);
    }

    private static long estimateExceptionBytes(Throwable t, int depthRemaining) {
        if (t == null || depthRemaining == 0) {
            return 0L;
        }
        long bytes = 96L; // exception object shell (header + fields + padding)
        StackTraceElement[] trace = t.getStackTrace();
        bytes += 16L + (long) trace.length * 4; // StackTraceElement[] array header + ref slots
        bytes += (long) trace.length * PER_STACK_FRAME_BYTES;
        String msg = t.getMessage();
        if (msg != null) {
            bytes += 32L + msg.length(); // unique message String shell + chars
        }
        bytes += estimateExceptionBytes(t.getCause(), depthRemaining - 1);
        for (Throwable suppressed : t.getSuppressed()) {
            bytes += estimateExceptionBytes(suppressed, depthRemaining - 1);
        }
        return bytes;
    }

    /**
     * Estimates coordinator heap for a {@link ShardSearchFailure} array, including
     * {@link ShardSearchFailure#reason()} — a distinct heap object duplicating the cause chain.
     */
    private static long estimateShardFailureBytes(List<ShardSearchFailure> failures) {
        long bytes = 0;
        for (ShardSearchFailure failure : failures) {
            bytes += PER_SHARD_FAILURE_OVERHEAD + estimateExceptionBytes(failure.getCause());
            String reason = failure.reason();
            if (reason != null) {
                bytes += RamUsageEstimator.sizeOf(reason);
            }
        }
        return bytes;
    }

    /**
     * Estimates coordinator heap for a failure {@link MultiSearchResponse.Item}: {@link #estimateExceptionBytes}
     * plus, for {@link SearchPhaseExecutionException}, its {@code shardFailures} — held in a distinct field
     * not reachable through the cause chain, so it must be walked explicitly via {@link #estimateShardFailureBytes}.
     */
    public static long estimateFailureBytes(Exception e) {
        long bytes = BASE_FAILURE_ITEM_OVERHEAD;
        bytes += estimateExceptionBytes(e);
        if (e instanceof SearchPhaseExecutionException spee) {
            bytes += estimateShardFailureBytes(spee.shardFailures());
        }
        return bytes;
    }

    /**
     * Estimates the heap cost of a single {@link SearchHit}, including its stored source bytes,
     * doc-value / stored field entry shells and their values, sort values, highlight fragments,
     * explanations, and any nested {@code inner_hits} (recursive).
     * Uses {@link SearchHit#getDocumentFields()} and {@link SearchHit#getMetadataFields()} rather than
     * {@link SearchHit#getFields()}, which allocates a new {@code HashMap} on every call.
     */
    static long estimateHitBytes(SearchHit hit, CountingStreamOutput counter) {
        long bytes = PER_HIT_OBJECT_OVERHEAD;
        bytes += hit.rawSourceLength();
        bytes += (long) (hit.getDocumentFields().size() + hit.getMetadataFields().size()) * PER_FIELD_OVERHEAD;
        for (DocumentField field : hit.getDocumentFields().values()) {
            for (Object value : field.getValues()) {
                bytes += estimateValueBytes(value);
            }
        }
        for (DocumentField field : hit.getMetadataFields().values()) {
            for (Object value : field.getValues()) {
                bytes += estimateValueBytes(value);
            }
        }
        Object[] sortVals = hit.getSortValues();
        if (sortVals.length > 0) {
            // SearchSortValues shell (~32 B) + two Object[] headers (16 B each) + ref slots (8 B per entry).
            // Both the formatted and raw arrays are iterated below; when DocValueFormat.RAW is used the two
            // arrays hold the same objects, so value bytes are charged twice — a known over-estimate.
            bytes += 64L + (long) sortVals.length * 8;
            for (Object sv : sortVals) {
                bytes += estimateValueBytes(sv);
            }
            for (Object sv : hit.getRawSortValues()) {
                bytes += estimateValueBytes(sv);
            }
        }
        Map<String, HighlightField> highlights = hit.getHighlightFields();
        if (highlights.isEmpty() == false) {
            bytes += SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * tryCountSerializedBytes(
                counter,
                out -> out.writeCollection(highlights.values()),
                "msearch circuit breaker: failed to estimate highlight bytes"
            );
        }
        if (hit.getExplanation() != null) {
            bytes += SERIALISED_BYTES_HEAP_OVERHEAD_FACTOR * tryCountSerializedBytes(
                counter,
                out -> writeExplanation(out, hit.getExplanation()),
                "msearch circuit breaker: failed to estimate explanation bytes"
            );
        }
        Map<String, SearchHits> innerHits = hit.getInnerHits();
        if (innerHits != null) {
            for (SearchHits innerHitsValue : innerHits.values()) {
                for (SearchHit innerHit : innerHitsValue.getHits()) {
                    bytes += estimateHitBytes(innerHit, counter);
                }
            }
        }
        return bytes;
    }

    /**
     * Estimates the heap cost of a single value stored in a {@link DocumentField}.
     * Uses type-based sizing rather than serialisation to avoid encoding overhead on
     * the response path.
     * <ul>
     *   <li>{@code String}: 32 B object shell + 1 B per char (accurate for Latin-1 compact strings;
     *       under-counts non-Latin-1 characters which cost 2 B each)</li>
     *   <li>{@code byte[]}: 16 B array header + the byte count</li>
     *   <li>{@link Text}: 32 B object shell (header + 2 refs + 2 ints); if the string form is cached,
     *       adds a {@code String} shell (32 B) plus char count; otherwise adds the underlying
     *       {@link org.elasticsearch.common.bytes.BytesReference} byte count</li>
     *   <li>{@code Number} ({@code Long}, {@code Double}, {@code Integer}, etc.): 24 B
     *       (over-counts small types like {@code Integer} at 16 B; {@code Long}/{@code Double} are 24 B)</li>
     *   <li>Other types ({@code Boolean}, {@code GeoPoint}, {@code ZonedDateTime}, {@code Map}, etc.):
     *       32 B conservative lower bound; complex objects may be significantly larger</li>
     * </ul>
     */
    static long estimateValueBytes(Object value) {
        if (value instanceof String s) {
            return 32L + s.length();
        }
        if (value instanceof byte[] b) {
            return 16L + b.length;
        }
        if (value instanceof Text t) {
            // 32 B for the Text object shell (header + bytes ref + string ref + 2 ints, padded);
            // then size the available form without forcing materialisation.
            return t.hasString() ? 32L + 32L + t.string().length() : 32L + t.bytes().length();
        }
        if (value instanceof Number) {
            // Long/Double pad to 24 B; use 24 B as a conservative upper bound for all numeric types.
            return 24L;
        }
        // Boolean singletons, GeoPoint, ZonedDateTime, Map, List, and other reference types:
        // 32 B is a conservative lower bound; complex objects may be significantly larger.
        return 32L;
    }

    /**
     * Executes a single request from the queue of requests. When a request finishes, another request is taken from the queue. When a
     * request is executed, a permit is taken on the specified semaphore, and released as each request completes.
     *
     * @param requests the queue of multi-search requests to execute
     * @param responses atomic array to hold the responses corresponding to each search request slot
     * @param responseCounter incremented on each response
     * @param listener the listener attached to the multi-search request
     */
    void executeSearch(
        final Queue<SearchRequestSlot> requests,
        final AtomicArray<MultiSearchResponse.Item> responses,
        final AtomicInteger responseCounter,
        final ActionListener<MultiSearchResponse> listener,
        final long relativeStartTime,
        final MultiSearchBreakerAccounting breakerAccounting
    ) {
        /*
         * The number of times that we poll an item from the queue here is the minimum of the number of requests and the maximum number
         * of concurrent requests. At first glance, it appears that we should never poll from the queue and not obtain a request given
         * that we only poll here no more times than the number of requests. However, this is not the only consumer of this queue as
         * earlier requests that have already completed will poll from the queue too, and they could complete before later polls are
         * invoked here. Thus, it can be the case that we poll here and the queue was empty.
         */
        SearchRequestSlot request = requests.poll();
        // If we have another request to execute, we execute it. If the execution forked #doExecuteSearch will return false and will
        // recursively call this method again eventually. If it did not fork and was able to execute the search right away #doExecuteSearch
        // will return true, in which case we continue and run the next search request here.
        while (request != null
            && doExecuteSearch(requests, responses, responseCounter, relativeStartTime, request, listener, breakerAccounting)) {
            request = requests.poll();
        }
    }

    private boolean doExecuteSearch(
        Queue<SearchRequestSlot> requests,
        AtomicArray<MultiSearchResponse.Item> responses,
        AtomicInteger responseCounter,
        long relativeStartTime,
        SearchRequestSlot request,
        ActionListener<MultiSearchResponse> listener,
        MultiSearchBreakerAccounting breakerAccounting
    ) {
        final SubscribableListener<MultiSearchResponse.Item> subscribeListener = new SubscribableListener<>();
        // Use map (not safeMap) so unexpected exceptions from estimation route to onFailure and still decrement
        // responseCounter. CircuitBreakingException is caught below and returned as a failure item without throwing.
        client.search(request.request, subscribeListener.map(searchResponse -> {
            long queryPhaseAggHandoff = searchResponse.getQueryPhaseAggregationBreakerBytes();
            if (breakerAccounting.isAborting()) {
                if (queryPhaseAggHandoff > 0) {
                    circuitBreaker.addWithoutBreaking(-queryPhaseAggHandoff);
                }
                return new MultiSearchResponse.Item(null, breakerAccounting.abortCause());
            }
            long bytes = 0;
            // addedToAccounting: breakerAccounting.add() was called — releaseAll() owns the release
            // of both incremental bytes and the handoff. If false, the outer catch releases the
            // handoff directly. The window between addEstimateBytesAndMaybeBreak succeeding and
            // breakerAccounting.add() being called contains only AtomicLong.addAndGet() calls that
            // cannot throw, so bytesReserved == addedToAccounting at any actual throw point.
            boolean addedToAccounting = false;
            try {
                bytes = estimateActualBytes(searchResponse);
                try {
                    circuitBreaker.addEstimateBytesAndMaybeBreak(bytes, MSEARCH_RESPONSE_BREAKER_LABEL);
                } catch (CircuitBreakingException e) {
                    if (queryPhaseAggHandoff > 0) {
                        circuitBreaker.addWithoutBreaking(-queryPhaseAggHandoff);
                    }
                    breakerAccounting.triggerAbort(e);
                    return new MultiSearchResponse.Item(null, e);
                }
                breakerAccounting.add(bytes, queryPhaseAggHandoff);
                addedToAccounting = true;
                searchResponse.mustIncRef();
                return new MultiSearchResponse.Item(searchResponse, null);
            } catch (Exception unexpected) {
                if (addedToAccounting == false && queryPhaseAggHandoff > 0) {
                    // releaseAll() covers everything once addedToAccounting is true;
                    // before that point only the handoff needs releasing.
                    circuitBreaker.addWithoutBreaking(-queryPhaseAggHandoff);
                }
                throw unexpected;
            }
        }));
        final ActionListener<MultiSearchResponse.Item> responseListener = new ActionListener<>() {
            @Override
            public void onResponse(final MultiSearchResponse.Item searchResponse) {
                handleResponse(request.responseSlot, searchResponse);
            }

            @Override
            public void onFailure(final Exception e) {
                if (ExceptionsHelper.status(e).getStatus() >= 500 && ExceptionsHelper.isNodeOrShardUnavailableTypeException(e) == false) {
                    logger.warn("TransportMultiSearchAction failure", e);
                }
                handleResponse(request.responseSlot, new MultiSearchResponse.Item(null, e));
            }

            private void handleResponse(final int responseSlot, MultiSearchResponse.Item item) {
                if (item.isFailure()) {
                    item = accountFailureItemOrAbort(breakerAccounting, item);
                }
                responses.set(responseSlot, item);
                if (responseCounter.decrementAndGet() == 0) {
                    assert requests.isEmpty();
                    finish();
                }
            }

            private void finish() {
                CircuitBreakingException abortCause = breakerAccounting.abortCause();
                if (abortCause != null) {
                    releaseBufferedResponses();
                    listener.onFailure(abortCause);
                    return;
                }
                ActionListener.respondAndRelease(
                    listener,
                    new MultiSearchResponse(responses.toArray(new MultiSearchResponse.Item[responses.length()]), buildTookInMillis())
                );
            }

            private void releaseBufferedResponses() {
                for (int i = 0; i < responses.length(); i++) {
                    MultiSearchResponse.Item item = responses.get(i);
                    if (item != null && item.getResponse() != null) {
                        item.getResponse().decRef();
                    }
                }
            }

            /**
             * Builds how long it took to execute the msearch.
             */
            private long buildTookInMillis() {
                return TimeUnit.NANOSECONDS.toMillis(relativeTimeProvider.getAsLong() - relativeStartTime);
            }
        };
        if (subscribeListener.isDone()) {
            subscribeListener.addListener(responseListener);
            return true;
        }
        // we went forked and have to check if there's more searches to execute after we're done with this search
        subscribeListener.addListener(
            ActionListener.runAfter(
                responseListener,
                () -> executeSearch(requests, responses, responseCounter, listener, relativeStartTime, breakerAccounting)
            )
        );
        return false;
    }

    /**
     * Reserves breaker bytes for a failure item. A failure item's size is unbounded, so a genuine trip aborts the whole
     * msearch rather than being force-added. Any other exception is a breaker bug, not a legitimate trip: it's logged
     * and the bytes are force-added so a defect here can't hang the msearch.
     */
    private MultiSearchResponse.Item accountFailureItemOrAbort(
        MultiSearchBreakerAccounting breakerAccounting,
        MultiSearchResponse.Item item
    ) {
        if (breakerAccounting.isAborting()) {
            return item;
        }
        long bytes = estimateFailureBytes(item.getFailure());
        try {
            circuitBreaker.addEstimateBytesAndMaybeBreak(bytes, MSEARCH_FAILURE_BREAKER_LABEL);
        } catch (CircuitBreakingException tripped) {
            breakerAccounting.triggerAbort(tripped);
            return item;
        } catch (Exception unexpected) {
            logger.warn("msearch circuit breaker: failed to reserve bytes for failure item", unexpected);
            circuitBreaker.addWithoutBreaking(bytes, MSEARCH_FAILURE_BREAKER_LABEL);
            breakerAccounting.add(bytes, 0);
            return item;
        }
        breakerAccounting.add(bytes, 0);
        return item;
    }

    record SearchRequestSlot(SearchRequest request, int responseSlot) {

    }

    /**
     * Tracks REQUEST breaker bytes reserved while sub-search responses are buffered: incremental estimates from
     * {@link #estimateActualBytes} plus query-phase aggregation bytes handed off from {@link QueryPhaseResultConsumer}.
     * Also owns the abort state: when a reservation genuinely trips the breaker the whole msearch is aborted rather than
     * force-adding unbounded bytes, ultimately failing with a single top-level 429 ({@link CircuitBreakingException}).
     */
    final class MultiSearchBreakerAccounting {
        private final AtomicLong incrementalBytes = new AtomicLong();
        private final AtomicLong queryPhaseAggregationHandoffBytes = new AtomicLong();
        private final AtomicReference<CircuitBreakingException> abortCause = new AtomicReference<>();
        private final CancellableTask task;

        MultiSearchBreakerAccounting(CancellableTask task) {
            this.task = task;
        }

        void add(long incremental, long queryPhaseAggregationHandoff) {
            incrementalBytes.addAndGet(incremental);
            queryPhaseAggregationHandoffBytes.addAndGet(queryPhaseAggregationHandoff);
        }

        void releaseAll() {
            // Release incremental estimates under a msearch label so they cancel the response/failure admits on the
            // per-category gauge (both msearch[response] and msearch[failure] map to the same msearch category). Handoff
            // bytes were admitted elsewhere (query-phase reduce) so they stay unlabeled.
            long incremental = incrementalBytes.get();
            if (incremental > 0) {
                circuitBreaker.addWithoutBreaking(-incremental, MSEARCH_RESPONSE_BREAKER_LABEL);
            }
            long handoff = queryPhaseAggregationHandoffBytes.get();
            if (handoff > 0) {
                circuitBreaker.addWithoutBreaking(-handoff);
            }
        }

        void triggerAbort(CircuitBreakingException cause) {
            if (abortCause.compareAndSet(null, cause)) {
                taskManager.cancelTaskAndDescendants(task, "msearch circuit breaker tripped", false, ActionListener.noop());
            }
        }

        boolean isAborting() {
            return abortCause.get() != null;
        }

        CircuitBreakingException abortCause() {
            return abortCause.get();
        }
    }
}
