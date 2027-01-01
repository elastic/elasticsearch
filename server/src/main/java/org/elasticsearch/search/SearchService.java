
/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.search.CanMatchNodeRequest;
import org.elasticsearch.action.search.CanMatchNodeResponse;
import org.elasticsearch.action.search.OnlinePrewarmingService;
import org.elasticsearch.action.search.SearchRequestAttributesExtractor;
import org.elasticsearch.action.search.SearchShardTask;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver.ResolvedExpression;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.DocValuesBatchPrefetcher;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.CoordinatorRewriteContextProvider;
import org.elasticsearch.index.query.InnerHitContextBuilder;
import org.elasticsearch.index.query.InnerHitsRewriteContext;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.search.stats.CoordinatorSearchLoad;
import org.elasticsearch.index.shard.GlobalCheckpointListeners;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.SearchOperationListener;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.indices.ExecutorSelector;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.cluster.IndexRemovalReason;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.script.FieldScript;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.search.aggregations.AggregationInitializationException;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.MultiBucketConsumerService;
import org.elasticsearch.search.aggregations.SearchContextAggregations;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.AggregationContext.ProductionAggregationContext;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.builder.SubSearchSourceBuilder;
import org.elasticsearch.search.collapse.CollapseContext;
import org.elasticsearch.search.dfs.DfsPhase;
import org.elasticsearch.search.dfs.DfsSearchResult;
import org.elasticsearch.search.fetch.FetchPhase;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.QueryFetchSearchResult;
import org.elasticsearch.search.fetch.ScrollQueryFetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchRequest;
import org.elasticsearch.search.fetch.chunk.FetchPhaseResponseChunk;
import org.elasticsearch.search.fetch.subphase.FetchDocValuesContext;
import org.elasticsearch.search.fetch.subphase.FetchFieldsContext;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.search.fetch.subphase.ScriptFieldsContext.ScriptField;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.InternalScrollSearchRequest;
import org.elasticsearch.search.internal.LegacyReaderContext;
import org.elasticsearch.search.internal.PitReaderContext;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.internal.SubSearchContext;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.profile.Profilers;
import org.elasticsearch.search.query.QueryPhase;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.ScrollQuerySearchResult;
import org.elasticsearch.search.query.SearchTimeoutException;
import org.elasticsearch.search.rank.feature.RankFeatureResult;
import org.elasticsearch.search.rank.feature.RankFeatureShardPhase;
import org.elasticsearch.search.rank.feature.RankFeatureShardRequest;
import org.elasticsearch.search.rescore.RescorerBuilder;
import org.elasticsearch.search.scheduling.CoordinatorQueryLoad;
import org.elasticsearch.search.scheduling.FailedSearchLoadHeader;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.search.scheduling.SearchMemoryMetrics;
import org.elasticsearch.search.searchafter.SearchAfterBuilder;
import org.elasticsearch.search.slice.SliceBuilder;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.MinAndMax;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.suggest.Suggest;
import org.elasticsearch.search.suggest.completion.CompletionSuggestion;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.CancelledChildRequestListener;
import org.elasticsearch.tasks.RemovedTaskListener;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.Scheduler.Cancellable;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPool.Names;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.Transports;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

import static org.elasticsearch.action.search.SearchRequestAttributesExtractor.TIME_RANGE_FILTER_FROM_ATTRIBUTE;
import static org.elasticsearch.common.Strings.format;
import static org.elasticsearch.core.TimeValue.timeValueHours;
import static org.elasticsearch.core.TimeValue.timeValueMillis;
import static org.elasticsearch.core.TimeValue.timeValueMinutes;
import static org.elasticsearch.index.IndexVersions.SHARD_OBLIVIOUS_SLICING;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.elasticsearch.search.rank.feature.RankFeatureShardPhase.EMPTY_RESULT;

public class SearchService extends AbstractLifecycleComponent implements IndexEventListener {
    private static final Logger logger = LogManager.getLogger(SearchService.class);

    // we can have 5 minutes here, since we make sure to clean with search requests and when shard/index closes
    public static final Setting<TimeValue> DEFAULT_KEEPALIVE_SETTING = Setting.positiveTimeSetting(
        "search.default_keep_alive",
        timeValueMinutes(5),
        Property.NodeScope,
        Property.Dynamic
    );
    public static final Setting<TimeValue> MAX_KEEPALIVE_SETTING = Setting.positiveTimeSetting(
        "search.max_keep_alive",
        timeValueHours(24),
        Property.NodeScope,
        Property.Dynamic
    );
    public static final Setting<TimeValue> KEEPALIVE_INTERVAL_SETTING = Setting.positiveTimeSetting(
        "search.keep_alive_interval",
        timeValueMinutes(1),
        Property.NodeScope
    );
    public static final Setting<Boolean> ALLOW_EXPENSIVE_QUERIES = Setting.boolSetting(
        "search.allow_expensive_queries",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    public static final Setting<Boolean> CCS_VERSION_CHECK_SETTING = Setting.boolSetting(
        "search.check_ccs_compatibility",
        false,
        Property.NodeScope
    );

    /**
     * Enables low-level, frequent search cancellation checks. Enabling low-level checks will make long running searches to react
     * to the cancellation request faster. It will produce more cancellation checks but benchmarking has shown these did not
     * noticeably slow down searches.
     */
    public static final Setting<Boolean> LOW_LEVEL_CANCELLATION_SETTING = Setting.boolSetting(
        "search.low_level_cancellation",
        true,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final TimeValue NO_TIMEOUT = timeValueMillis(-1);
    public static final Setting<TimeValue> DEFAULT_SEARCH_TIMEOUT_SETTING = Setting.timeSetting(
        "search.default_search_timeout",
        NO_TIMEOUT,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final boolean DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS = true;
    public static final Setting<Boolean> DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS_SETTING = Setting.boolSetting(
        "search.default_allow_partial_results",
        DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS,
        Property.Dynamic,
        Property.NodeScope
    );

    // This setting is only registered on tests to force concurrent search even when segments contains very few documents.
    public static final Setting<Integer> MINIMUM_DOCS_PER_SLICE = Setting.intSetting(
        "search.minimum_docs_per_slice",
        50_000,
        1,
        Property.NodeScope
    );

    public static final Setting<Boolean> SEARCH_WORKER_THREADS_ENABLED = Setting.boolSetting(
        "search.worker_threads_enabled",
        true,
        Property.NodeScope,
        Property.Dynamic,
        Property.DeprecatedWarning
    );

    public static final Setting<Boolean> QUERY_PHASE_PARALLEL_COLLECTION_ENABLED = Setting.boolSetting(
        "search.query_phase_parallel_collection_enabled",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    public static final Setting<Boolean> FETCH_PHASE_CHUNKED_ENABLED = Setting.boolSetting(
        "search.fetch_phase_chunked_enabled",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    public static final Setting<Integer> FETCH_PHASE_MAX_IN_FLIGHT_CHUNKS = Setting.intSetting(
        "search.fetch_phase_chunked_max_in_flight_chunks",
        3, // Conservative default: keeps a few chunk sends pipelined without allowing unbounded in-flight chunk memory.
        1,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<ByteSizeValue> FETCH_PHASE_CHUNKED_TARGET_CHUNK_BYTES = Setting.byteSizeSetting(
        "search.fetch_phase_chunked_target_chunk_bytes",
        ByteSizeValue.of(1, ByteSizeUnit.MB),
        ByteSizeValue.of(256, ByteSizeUnit.KB),
        ByteSizeValue.of(64, ByteSizeUnit.MB),
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Integer> MAX_OPEN_SCROLL_CONTEXT = Setting.intSetting(
        "search.max_open_scroll_context",
        500,
        0,
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * Most queries this node coordinates at once. A query it only serves as a data node does not count.
     * {@code -1} does not limit them.
     */
    public static final Setting<Integer> MAX_IN_FLIGHT_QUERIES = Setting.intSetting(
        "search.max_in_flight_queries",
        -1,
        -1,
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * Percentage of the heap available to this node that memory charged through query circuit breakers may reach.
     * Bytes charged straight to the node request breaker are not counted. A multi-search does that for the aggregation
     * bytes it keeps after each child search returns. {@code -1} does not limit them.
     */
    public static final Setting<Double> MAX_IN_FLIGHT_QUERY_MEMORY = Setting.doubleSetting(
        "search.max_in_flight_query_memory",
        -1,
        -1,
        100,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Boolean> ENABLE_REWRITE_AGGS_TO_FILTER_BY_FILTER = Setting.boolSetting(
        "search.aggs.rewrite_to_filter_by_filter",
        true,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<ByteSizeValue> MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING = Setting.byteSizeSetting(
        "search.max_async_search_response_size",
        ByteSizeValue.of(10, ByteSizeUnit.MB),
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * The default keep-alive for async search requests when none is specified by the caller. Applies to all four
     * async APIs: {@code _async_search}, EQL async search, ES|QL async query, and SQL async query.
     */
    public static final Setting<TimeValue> ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING = Setting.timeSetting(
        "async_search.default_keep_alive",
        TimeValue.timeValueDays(5),
        TimeValue.timeValueMinutes(1),
        TimeValue.MAX_VALUE,
        new AsyncKeepAliveValidator(),
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * The maximum allowed keep-alive for async search requests. A value of {@code -1} (the default) means
     * no maximum is enforced. When set, the limit applies at submit time and when extending results via GET.
     * Applies to all four async APIs. The check is inclusive: exactly equal to the maximum is permitted.
     */
    public static final Setting<TimeValue> ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING = Setting.timeSetting(
        "async_search.max_keep_alive",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        TimeValue.MAX_VALUE,
        new AsyncKeepAliveValidator(),
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * Validates the cross-setting constraint between {@link #ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING} and
     * {@link #ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING}: when {@code max} is non-negative (i.e., an actual limit is
     * configured), {@code default} must not exceed it.
     */
    static class AsyncKeepAliveValidator implements Setting.Validator<TimeValue> {
        @Override
        public void validate(TimeValue value) {}

        @Override
        public void validate(TimeValue value, Map<Setting<?>, Object> settings) {
            @SuppressWarnings("unchecked")
            TimeValue defaultKeepAlive = (TimeValue) settings.get(ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING);
            @SuppressWarnings("unchecked")
            TimeValue maxKeepAlive = (TimeValue) settings.get(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING);
            if (maxKeepAlive.millis() >= 0 && defaultKeepAlive.millis() > maxKeepAlive.millis()) {
                throw new IllegalArgumentException(
                    "async_search.default_keep_alive ["
                        + defaultKeepAlive
                        + "] must not exceed async_search.max_keep_alive ["
                        + maxKeepAlive
                        + "]"
                );
            }
        }

        @Override
        public Iterator<Setting<?>> settings() {
            List<Setting<?>> settings = List.of(ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING, ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING);
            return settings.iterator();
        }
    }

    public static final Setting<Boolean> CCS_COLLECT_TELEMETRY = Setting.boolSetting(
        "search.ccs.collect_telemetry",
        true,
        Property.Dynamic,
        Property.NodeScope
    );

    public static final Setting<Boolean> BATCHED_QUERY_PHASE = Setting.boolSetting(
        "search.batched_query_phase",
        true,
        Property.OperatorDynamic,
        Property.NodeScope
    );

    // This setting ensures that we skip online prewarming tasks if the queuing in the search thread pool
    // reaches the configured factor X number of max threads in the search thread pool, such that
    // the system has a chance to catch up and prewarming doesn't take over the network bandwidth
    public static final Setting<Integer> PREWARMING_THRESHOLD_THREADPOOL_SIZE_FACTOR_POOL_SIZE = Setting.intSetting(
        "search.online_prewarming_threshold_poolsize_factor",
        10, // we will only execute online prewarming if there are less than 10 queued up items/ search thread
        0, // 0 would mean we only execute online prewarming if there's no queuing in the search tp
        Setting.Property.NodeScope
    );

    public static final Setting<Boolean> PIT_RELOCATION_ENABLED = Setting.boolSetting(
        "search.pit_relocation_enabled",
        true,
        Property.OperatorDynamic,
        Property.NodeScope
    );

    /**
     * The size of the buffer used for memory accounting.
     * This buffer is used to locally track the memory accummulated during the execution of
     * a search request before submitting the accumulated value to the circuit breaker.
     */
    public static final Setting<ByteSizeValue> MEMORY_ACCOUNTING_BUFFER_SIZE = Setting.byteSizeSetting(
        "search.memory_accounting_buffer_size",
        ByteSizeValue.of(1, ByteSizeUnit.MB),
        ByteSizeValue.of(1, ByteSizeUnit.MB),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.Dynamic,
        Property.NodeScope
    );

    public static final int DEFAULT_SIZE = 10;
    public static final int DEFAULT_FROM = 0;
    private static final StackTraceElement[] EMPTY_STACK_TRACE_ARRAY = new StackTraceElement[0];

    private final ThreadPool threadPool;
    private final QueryScheduler queryScheduler;

    private final ClusterService clusterService;

    private final IndicesService indicesService;

    private final ScriptService scriptService;

    private final ExecutorSelector executorSelector;

    private final BigArrays bigArrays;

    private final FetchPhase fetchPhase;
    private final CircuitBreaker circuitBreaker;
    private final OnlinePrewarmingService onlinePrewarmingService;
    private final int prewarmingMaxPoolFactorThreshold;
    private volatile Executor searchExecutor;
    private volatile boolean enableQueryPhaseParallelCollection;
    private volatile boolean enableFetchPhaseChunked;
    private volatile int fetchPhaseMaxInFlightChunks;
    private volatile int fetchPhaseTargetChunkBytes;

    private volatile long defaultKeepAlive;

    private volatile long maxKeepAlive;

    private volatile TimeValue defaultSearchTimeout;

    private volatile boolean batchQueryPhase;

    private volatile boolean pitRelocationEnabled;

    private final int minimumDocsPerSlice;

    private volatile boolean defaultAllowPartialSearchResults;

    private volatile boolean lowLevelCancellation;

    private volatile int maxOpenScrollContext;

    private volatile boolean enableRewriteAggsToFilterByFilter;

    private volatile long memoryAccountingBufferSize;

    private final Cancellable keepAliveReaper;

    private final AtomicLong idGenerator = new AtomicLong();

    private final ActiveReaders activeReaders;

    private final MultiBucketConsumerService multiBucketConsumerService;

    private final AtomicInteger openScrollContexts = new AtomicInteger();
    private final String sessionId;

    private final TaskManager taskManager;

    private final Executor freeContextExecutor;

    /**
     * Reader contexts by the request that opened them, so that they can be freed if that request is cancelled, see
     * {@link #freeReaderContextsOpenedBy}.
     */
    private final Map<OpeningRequest, Set<ShardSearchContextId>> contextsByOpeningRequest = ConcurrentCollections.newConcurrentMap();

    private final CancelledChildRequestListener freeOnCancelledRequest = this::freeReaderContextsOpenedBy;
    private final RemovedTaskListener closeQueryParts;

    private record OpeningRequest(TaskId parentTaskId, long requestId) {}

    public SearchService(
        ClusterService clusterService,
        IndicesService indicesService,
        ThreadPool threadPool,
        ScriptService scriptService,
        BigArrays bigArrays,
        FetchPhase fetchPhase,
        CircuitBreakerService circuitBreakerService,
        ExecutorSelector executorSelector,
        OnlinePrewarmingService onlinePrewarmingService,
        TaskManager taskManager
    ) {
        Settings settings = clusterService.getSettings();
        this.sessionId = UUIDs.randomBase64UUID();
        this.activeReaders = new ActiveReaders(this.sessionId);
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.indicesService = indicesService;
        this.scriptService = scriptService;
        this.bigArrays = bigArrays;
        this.fetchPhase = fetchPhase;
        this.circuitBreaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        this.queryScheduler = new QueryScheduler(
            System::nanoTime,
            circuitBreaker,
            (command, delay) -> threadPool.schedule(command, delay, threadPool.generic()),
            taskId -> taskManager.getTask(taskId) != null
        );
        // a query is tracked on this node at most until the tasks that run it here are removed
        this.closeQueryParts = queryScheduler.removedTaskListener();
        this.multiBucketConsumerService = new MultiBucketConsumerService(clusterService, settings, circuitBreaker);
        this.executorSelector = executorSelector;
        this.taskManager = taskManager;
        this.freeContextExecutor = buildFreeContextExecutor(threadPool, settings);
        this.onlinePrewarmingService = onlinePrewarmingService;
        TimeValue keepAliveInterval = KEEPALIVE_INTERVAL_SETTING.get(settings);
        setKeepAlives(DEFAULT_KEEPALIVE_SETTING.get(settings), MAX_KEEPALIVE_SETTING.get(settings));

        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(
                DEFAULT_KEEPALIVE_SETTING,
                MAX_KEEPALIVE_SETTING,
                this::setKeepAlives,
                SearchService::validateKeepAlives
            );

        this.keepAliveReaper = threadPool.scheduleWithFixedDelay(new Reaper(), keepAliveInterval, threadPool.executor(Names.SEARCH));

        defaultSearchTimeout = DEFAULT_SEARCH_TIMEOUT_SETTING.get(settings);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(DEFAULT_SEARCH_TIMEOUT_SETTING, this::setDefaultSearchTimeout);

        minimumDocsPerSlice = MINIMUM_DOCS_PER_SLICE.get(settings);

        defaultAllowPartialSearchResults = DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS_SETTING.get(settings);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS_SETTING, this::setDefaultAllowPartialSearchResults);

        maxOpenScrollContext = MAX_OPEN_SCROLL_CONTEXT.get(settings);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(MAX_OPEN_SCROLL_CONTEXT, this::setMaxOpenScrollContext);
        queryScheduler.setMaxInFlightQueries(MAX_IN_FLIGHT_QUERIES.get(settings));
        clusterService.getClusterSettings().addSettingsUpdateConsumer(MAX_IN_FLIGHT_QUERIES, queryScheduler::setMaxInFlightQueries);
        queryScheduler.setMaxQueryMemoryPercent(MAX_IN_FLIGHT_QUERY_MEMORY.get(settings));
        clusterService.getClusterSettings().addSettingsUpdateConsumer(MAX_IN_FLIGHT_QUERY_MEMORY, queryScheduler::setMaxQueryMemoryPercent);

        lowLevelCancellation = LOW_LEVEL_CANCELLATION_SETTING.get(settings);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(LOW_LEVEL_CANCELLATION_SETTING, this::setLowLevelCancellation);

        enableRewriteAggsToFilterByFilter = ENABLE_REWRITE_AGGS_TO_FILTER_BY_FILTER.get(settings);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(ENABLE_REWRITE_AGGS_TO_FILTER_BY_FILTER, this::setEnableRewriteAggsToFilterByFilter);

        if (SEARCH_WORKER_THREADS_ENABLED.get(settings)) {
            searchExecutor = threadPool.executor(Names.SEARCH);
        }

        clusterService.getClusterSettings().addSettingsUpdateConsumer(SEARCH_WORKER_THREADS_ENABLED, this::setEnableSearchWorkerThreads);

        enableQueryPhaseParallelCollection = QUERY_PHASE_PARALLEL_COLLECTION_ENABLED.get(settings);
        batchQueryPhase = BATCHED_QUERY_PHASE.get(settings);
        enableFetchPhaseChunked = FETCH_PHASE_CHUNKED_ENABLED.get(settings);
        fetchPhaseMaxInFlightChunks = FETCH_PHASE_MAX_IN_FLIGHT_CHUNKS.get(settings);
        fetchPhaseTargetChunkBytes = Math.toIntExact(FETCH_PHASE_CHUNKED_TARGET_CHUNK_BYTES.get(settings).getBytes());
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(QUERY_PHASE_PARALLEL_COLLECTION_ENABLED, this::setEnableQueryPhaseParallelCollection);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(FETCH_PHASE_CHUNKED_ENABLED, this::setEnableFetchPhaseChunked);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(FETCH_PHASE_MAX_IN_FLIGHT_CHUNKS, this::setFetchPhaseMaxInFlightChunks);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(FETCH_PHASE_CHUNKED_TARGET_CHUNK_BYTES, this::setFetchPhaseTargetChunkBytes);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(BATCHED_QUERY_PHASE, bulkExecuteQueryPhase -> this.batchQueryPhase = bulkExecuteQueryPhase);
        clusterService.getClusterSettings()
            .initializeAndWatch(DocValuesBatchPrefetcher.BUDGET_SETTING, fetchPhase::setDocValuesPrefetchBudget);
        memoryAccountingBufferSize = MEMORY_ACCOUNTING_BUFFER_SIZE.get(settings).getBytes();
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(MEMORY_ACCOUNTING_BUFFER_SIZE, newValue -> this.memoryAccountingBufferSize = newValue.getBytes());
        prewarmingMaxPoolFactorThreshold = PREWARMING_THRESHOLD_THREADPOOL_SIZE_FACTOR_POOL_SIZE.get(settings);

        pitRelocationEnabled = PIT_RELOCATION_ENABLED.get(settings);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(PIT_RELOCATION_ENABLED, pitRelocationEnabled -> this.pitRelocationEnabled = pitRelocationEnabled);
    }

    public boolean isPitRelocationEnabled() {
        return pitRelocationEnabled;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public BigArrays getBigArrays() {
        return bigArrays;
    }

    private void setEnableSearchWorkerThreads(boolean enableSearchWorkerThreads) {
        if (enableSearchWorkerThreads) {
            searchExecutor = threadPool.executor(Names.SEARCH);
        } else {
            searchExecutor = null;
        }
    }

    private void setEnableQueryPhaseParallelCollection(boolean enableQueryPhaseParallelCollection) {
        this.enableQueryPhaseParallelCollection = enableQueryPhaseParallelCollection;
    }

    private void setEnableFetchPhaseChunked(boolean enableFetchPhaseChunked) {
        this.enableFetchPhaseChunked = enableFetchPhaseChunked;
    }

    public boolean fetchPhaseChunked() {
        return enableFetchPhaseChunked;
    }

    private void setFetchPhaseMaxInFlightChunks(int fetchPhaseMaxInFlightChunks) {
        this.fetchPhaseMaxInFlightChunks = fetchPhaseMaxInFlightChunks;
    }

    private void setFetchPhaseTargetChunkBytes(ByteSizeValue byteSizeValue) {
        this.fetchPhaseTargetChunkBytes = Math.toIntExact(byteSizeValue.getBytes());
    }

    private static void validateKeepAlives(TimeValue defaultKeepAlive, TimeValue maxKeepAlive) {
        if (defaultKeepAlive.millis() > maxKeepAlive.millis()) {
            throw new IllegalArgumentException(
                "Default keep alive setting for request ["
                    + DEFAULT_KEEPALIVE_SETTING.getKey()
                    + "]"
                    + " should be smaller than max keep alive ["
                    + MAX_KEEPALIVE_SETTING.getKey()
                    + "], "
                    + "was ("
                    + defaultKeepAlive
                    + " > "
                    + maxKeepAlive
                    + ")"
            );
        }
    }

    private void setKeepAlives(TimeValue defaultKeepAlive, TimeValue maxKeepAlive) {
        validateKeepAlives(defaultKeepAlive, maxKeepAlive);
        this.defaultKeepAlive = defaultKeepAlive.millis();
        this.maxKeepAlive = maxKeepAlive.millis();
    }

    private void setDefaultSearchTimeout(TimeValue defaultSearchTimeout) {
        this.defaultSearchTimeout = defaultSearchTimeout;
    }

    private void setDefaultAllowPartialSearchResults(boolean defaultAllowPartialSearchResults) {
        this.defaultAllowPartialSearchResults = defaultAllowPartialSearchResults;
    }

    public boolean defaultAllowPartialSearchResults() {
        return defaultAllowPartialSearchResults;
    }

    private void setMaxOpenScrollContext(int maxOpenScrollContext) {
        this.maxOpenScrollContext = maxOpenScrollContext;
    }

    private void setLowLevelCancellation(Boolean lowLevelCancellation) {
        this.lowLevelCancellation = lowLevelCancellation;
    }

    private void setEnableRewriteAggsToFilterByFilter(boolean enableRewriteAggsToFilterByFilter) {
        this.enableRewriteAggsToFilterByFilter = enableRewriteAggsToFilterByFilter;
    }

    public boolean batchQueryPhase() {
        return batchQueryPhase;
    }

    @Override
    public void beforeIndexRemoved(IndexService indexService, IndexRemovalReason reason) {
        // Runs before the shards close. engine.close waits on searchers held by in-flight phases, so they must be cancelled
        // first. Relocation and shutdown close shards without removing the index, and those searches must keep running.
        if (removalFreesSearchContexts(reason)) {
            final Index index = indexService.index();
            for (ReaderContext ctx : activeReaders.values()) {
                if (index.equals(ctx.indexShard().shardId().getIndex())) {
                    ctx.cancelInFlightSearches(taskManager, "index removed: " + index.getName());
                }
            }
        }
    }

    @Override
    public void afterIndexRemoved(Index index, IndexSettings indexSettings, IndexRemovalReason reason) {
        // once an index is removed due to deletion or closing, we can just clean up all the pending search context information
        // if we then close all the contexts we can get some search failures along the way which are not expected.
        // it's fine to keep the contexts open if the index is still "alive"
        // unfortunately we don't have a clear way to signal today why an index is closed.
        // to release memory and let references to the filesystem go etc.
        if (removalFreesSearchContexts(reason)) {
            freeAllContextForIndex(index);
        }
    }

    private static boolean removalFreesSearchContexts(IndexRemovalReason reason) {
        return reason == IndexRemovalReason.DELETED || reason == IndexRemovalReason.CLOSED || reason == IndexRemovalReason.REOPENED;
    }

    @Override
    public void beforeIndexShardCreated(ShardRouting routing, Settings indexSettings) {
        // if a shard is reassigned to a node where we still have searches against the same shard and it is not a relocate, we prefer
        // to stop searches to restore full availability as fast as possible. A known scenario here is that we lost connection to master
        // or master(s) were restarted.
        assert routing.initializing();
        if (routing.isRelocationTarget() == false && routing.recoverySource() != RecoverySource.EmptyStoreRecoverySource.INSTANCE) {
            freeAllContextsForShard(routing.shardId());
        }
    }

    protected void putReaderContext(ReaderContext context) {
        activeReaders.put(context);
        // ensure that if we race against afterIndexRemoved, we remove the context from the active list.
        // this is important to ensure store can be cleaned up, in particular if the search is a scroll with a long timeout.
        final Index index = context.indexShard().shardId().getIndex();
        if (indicesService.hasIndex(index) == false) {
            removeReaderContext(context.id(), "index not found during putReaderContext");
            throw new IndexNotFoundException(index);
        }
    }

    protected ReaderContext removeReaderContext(ShardSearchContextId id) {
        return activeReaders.remove(id);
    }

    private ReaderContext removeReaderContext(ShardSearchContextId id, String reason) {
        final ReaderContext removed = removeReaderContext(id);
        if (logger.isDebugEnabled()) {
            logger.debug(
                "removing reader context [{}] kind [{}] creator_task [{}] reason [{}]",
                id,
                removed != null ? contextKind(removed) : "unknown",
                removed != null ? formatCreatorTaskId(removed) : "unknown",
                reason != null ? reason : "n/a"
            );
        }
        return removed;
    }

    private static String contextKind(ReaderContext context) {
        if (context.scrollContext() != null) {
            return "scroll";
        }
        return context.singleSession() ? "single" : "pit";
    }

    private String formatCreatorTaskId(ReaderContext context) {
        final long id = context.creatorTaskId();
        return id == 0L ? "unknown" : clusterService.localNode().getId() + ":" + id;
    }

    private static long creatorTaskIdOf(Task task) {
        return task == null ? 0L : task.getId();
    }

    /**
     * Records the request that opened {@code readerContext}, so that {@link #freeReaderContextsOpenedBy} can free it.
     */
    private void trackOpeningRequest(ShardSearchRequest request, ReaderContext readerContext) {
        if (request.getParentTask().isSet() == false || request.getRequestId() <= 0) {
            return;
        }
        final OpeningRequest openingRequest = new OpeningRequest(request.getParentTask(), request.getRequestId());
        final ShardSearchContextId contextId = readerContext.id();
        contextsByOpeningRequest.compute(openingRequest, (k, contextIds) -> {
            final Set<ShardSearchContextId> ids = contextIds == null ? new HashSet<>() : contextIds;
            ids.add(contextId);
            return ids;
        });
        readerContext.addOnClose(() -> contextsByOpeningRequest.computeIfPresent(openingRequest, (k, contextIds) -> {
            contextIds.remove(contextId);
            return contextIds.isEmpty() ? null : contextIds;
        }));
    }

    /**
     * Frees the contexts opened by a request its parent has cancelled. The parent only cancels a request it treats as failed, so it won't
     * use the context ids in the response, for example because it couldn't read the response.
     */
    private void freeReaderContextsOpenedBy(TaskId parentTaskId, long requestId) {
        final Set<ShardSearchContextId> contextIds = contextsByOpeningRequest.remove(new OpeningRequest(parentTaskId, requestId));
        if (contextIds == null) {
            return;
        }
        // Usually called on a transport thread, and closing a reader may do IO.
        freeContextExecutor.execute(() -> {
            for (ShardSearchContextId contextId : contextIds) {
                try {
                    freeReaderContext(contextId, "opening request cancelled");
                } catch (Exception e) {
                    logger.warn(
                        () -> format(
                            "failed to free reader context [%s] opened by cancelled request [%d] of parent task [%s]",
                            contextId,
                            requestId,
                            parentTaskId
                        ),
                        e
                    );
                }
            }
        });
    }

    /**
     * Frees reader contexts on the generic pool, at most half as many at once as there are processors, since freeing may do IO. The
     * {@code free_context} handlers and the cleanup of cancelled requests share it, so that together they stay within that limit.
     */
    public Executor getFreeContextExecutor() {
        return freeContextExecutor;
    }

    // package-private for testing
    static int freeContextConcurrency(Settings settings) {
        return Math.max(1, EsExecutors.allocatedProcessors(settings) / 2);
    }

    private static Executor buildFreeContextExecutor(ThreadPool threadPool, Settings settings) {
        final ThrottledTaskRunner throttledTaskRunner = new ThrottledTaskRunner(
            "free_context",
            freeContextConcurrency(settings),
            threadPool.generic()
        );
        return r -> throttledTaskRunner.enqueueTask(new ActionListener<>() {
            @Override
            public void onResponse(Releasable releasable) {
                try (releasable) {
                    r.run();
                }
            }

            @Override
            public void onFailure(Exception e) {
                if (r instanceof AbstractRunnable abstractRunnable) {
                    abstractRunnable.onFailure(e);
                }
                // should be impossible, GENERIC pool doesn't reject anything
                logger.error("unexpected failure running " + r, e);
                assert false : new AssertionError("unexpected failure running " + r, e);
            }
        });
    }

    @Override
    protected void doStart() {
        taskManager.registerCancelledChildRequestListener(freeOnCancelledRequest);
        taskManager.registerRemovedTaskListener(closeQueryParts);
    }

    @Override
    protected void doStop() {
        taskManager.unregisterCancelledChildRequestListener(freeOnCancelledRequest);
        taskManager.unregisterRemovedTaskListener(closeQueryParts);
        queryScheduler.close();
        for (final ReaderContext context : activeReaders.values()) {
            freeReaderContext(context.id(), "search service stopping");
        }
    }

    @Override
    protected void doClose() {
        doStop();
        keepAliveReaper.cancel();
    }

    /**
     * Wraps the listener to ensure errors are logged and to avoid sending
     * StackTraces back to the coordinating node if the `error_trace` header is
     * set to {@code false}. Upon reading, we default to {@code true} to maintain
     * the same behavior as before the change, due to older nodes not being able
     * to specify whether they need stack traces.
     *
     * @param <T>            the type of the response
     * @param listener       the action listener to be wrapped
     * @param version        channel version of the request
     * @param nodeId         id of the current node
     * @param shardId        id of the shard being searched
     * @param taskId         id of the task being executed
     * @param threadPool     with context where to write the new header
     * @param lifecycle      the lifecycle of the service that wraps the listener.
     *                       If the service is stopped or closed it will always log as debug
     * @return the wrapped action listener
     */
    static <T> ActionListener<T> wrapListenerForErrorHandling(
        ActionListener<T> listener,
        TransportVersion version,
        String nodeId,
        ShardId shardId,
        long taskId,
        ThreadPool threadPool,
        Lifecycle lifecycle
    ) {
        return wrapListenerForErrorHandling(listener, version, nodeId, shardId, taskId, threadPool, lifecycle, index -> true);
    }

    /**
     * @param indexExists tells whether the index of the shard still exists in this node's cluster state. A server-side failure of a
     *                    shard whose index no longer exists is reported as an {@link IndexNotFoundException}, as the index was most
     *                    likely deleted while the shard was being searched.
     */
    static <T> ActionListener<T> wrapListenerForErrorHandling(
        ActionListener<T> listener,
        TransportVersion version,
        String nodeId,
        ShardId shardId,
        long taskId,
        ThreadPool threadPool,
        Lifecycle lifecycle,
        Predicate<Index> indexExists
    ) {
        final boolean header = threadPool.getThreadContext() == null || getErrorTraceHeader(threadPool);
        return listener.delegateResponse((l, original) -> {
            final Exception e = indexNotFoundIfIndexDeleted(badRequestIfPatternTooComplex(original), shardId, indexExists);
            org.apache.logging.log4j.util.Supplier<String> messageSupplier = () -> format(
                "[%s]%s: failed to execute search request for task [%d]",
                nodeId,
                shardId,
                taskId
            );
            // Keep this logic aligned with that of SUPPRESSED_ERROR_LOGGER in RestResponse.
            // Besides, log at DEBUG level when the service is stopped or closed, as at that point the HttpServerTransport
            // will already be closed and thus any error will not be reported or seen by the REST layer
            if (ExceptionsHelper.status(e).getStatus() < 500
                || ExceptionsHelper.isNodeOrShardUnavailableTypeException(e)
                || lifecycle.stoppedOrClosed()) {
                logger.debug(messageSupplier, e);
            } else {
                logger.warn(messageSupplier, e);
            }

            if (header == false) {
                ExceptionsHelper.unwrapCausesAndSuppressed(e, err -> {
                    err.setStackTrace(EMPTY_STACK_TRACE_ARRAY);
                    return false;
                });
            }

            l.onFailure(e);
        });
    }

    /**
     * Search only compiles automata from patterns in the request, so failing to determinize one is a client error
     * regardless of which phase or component compiled it.
     */
    static Exception badRequestIfPatternTooComplex(Exception e) {
        if (ExceptionsHelper.status(e).getStatus() >= 500 && ExceptionsHelper.unwrap(e, TooComplexToDeterminizeException.class) != null) {
            return new IllegalArgumentException("Pattern was too complex to determinize", e);
        }
        return e;
    }

    static Exception indexNotFoundIfIndexDeleted(Exception e, ShardId shardId, Predicate<Index> indexExists) {
        if (ExceptionsHelper.status(e).getStatus() < 500 || indexExists.test(shardId.getIndex())) {
            return e;
        }
        final var indexNotFound = new IndexNotFoundException(shardId.getIndex(), e);
        indexNotFound.addMetadata(INDEX_DELETED_METADATA_KEY, "true");
        return indexNotFound;
    }

    public static final String INDEX_DELETED_METADATA_KEY = "es.index_deleted";

    public static boolean isIndexDeletedFailure(Throwable e) {
        return ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException infe
            && infe.getMetadata(INDEX_DELETED_METADATA_KEY) != null;
    }

    private boolean indexExistsInClusterState(Index index) {
        return indexExists(clusterService.state(), index);
    }

    static boolean indexExists(ClusterState state, Index index) {
        return state.metadata().lookupProject(index).isPresent();
    }

    private static <T> ActionListener<T> badRequestIfPatternTooComplex(ActionListener<T> listener) {
        return listener.delegateResponse((l, e) -> l.onFailure(badRequestIfPatternTooComplex(e)));
    }

    private static boolean getErrorTraceHeader(ThreadPool threadPool) {
        return Booleans.parseBoolean(threadPool.getThreadContext().getHeaderOrDefault("error_trace", "false"));
    }

    public void executeDfsPhase(ShardSearchRequest request, SearchShardTask task, ActionListener<SearchPhaseResult> listener) {
        listener = wrapListenerForErrorHandling(
            listener,
            request.getChannelVersion(),
            clusterService.localNode().getId(),
            request.shardId(),
            task.getId(),
            threadPool,
            lifecycle,
            this::indexExistsInClusterState
        );
        final IndexShard shard = getShard(request);
        rewriteAndFetchShardRequest(shard, request, task, listener.delegateFailure((l, rewritten) -> {
            // fork the execution in the search thread pool
            ensureAfterSeqNoRefreshed(shard, request, task, () -> executeDfsPhase(request, task), l);
        }));
    }

    private DfsSearchResult executeDfsPhase(ShardSearchRequest request, SearchShardTask task) throws IOException {
        final Supplier<DirectoryMetrics> metricsDelta = directoryMetricsDelta();
        ReaderContext readerContext = createOrGetReaderContext(request, task);
        try (
            Releasable ignored = readerContext.markAsUsed(getKeepAlive(request));
            SearchContext context = createContext(readerContext, request, task, ResultsType.DFS, false)
        ) {
            final long beforeQueryTime = System.nanoTime();
            var opsListener = context.indexShard().getSearchOperationListener();
            opsListener.onPreDfsPhase(context);
            try {
                DfsPhase.execute(context);
                opsListener.onDfsPhase(context, System.nanoTime() - beforeQueryTime);
                opsListener = null;
            } finally {
                if (opsListener != null) {
                    opsListener.onFailedDfsPhase(context);
                }
            }
            DfsSearchResult result = context.dfsResult();
            setDirectoryMetrics(result, metricsDelta, context);
            return result;
        } catch (Exception e) {
            logger.trace("Dfs phase failed", e);
            processFailure(readerContext, e);
            throw e;
        }
    }

    /**
     * Try to load the query results from the cache or execute the query phase directly if the cache cannot be used.
     */
    private void loadOrExecuteQueryPhase(final ShardSearchRequest request, final SearchContext context) throws Exception {
        final boolean canCache = IndicesService.canCache(request, context);
        context.getSearchExecutionContext().freezeContext();
        if (canCache) {
            CancellableTask task = context.getTask();
            Consumer<Runnable> cancellationRegistrar = null;
            if (task != null) {
                cancellationRegistrar = cancellationCallback -> { task.addListener(cancellationCallback::run); };
            }
            indicesService.loadIntoContext(request, context, cancellationRegistrar);
        } else {
            QueryPhase.execute(context);
        }
    }

    public void executeQueryPhase(ShardSearchRequest request, CancellableTask task, ActionListener<SearchPhaseResult> listener) {
        executeQueryPhase(request, task, listener, this::writeFailedLoad);
    }

    /**
     * Runs the query phase of {@code request}. If it fails, the search load it was charged so far goes to {@code failedLoad}, on
     * the thread that then fails {@code listener}, as the failure cannot carry it.
     */
    public void executeQueryPhase(
        ShardSearchRequest request,
        CancellableTask task,
        ActionListener<SearchPhaseResult> listener,
        Consumer<SearchLoadMetrics> failedLoad
    ) {
        assert request.canReturnNullResponseIfMatchNoDocs() == false || request.numberOfShards() > 1
            : "empty responses require more than one shard";
        final IndexShard shard = getShard(request);

        ActionListener<SearchPhaseResult> wrappedListener = releaseCircuitBreakerOnResponse(
            listener,
            result -> result instanceof QueryFetchSearchResult qfr ? qfr.fetchResult() : null
        );

        rewriteAndFetchShardRequest(
            shard,
            request,
            task,
            wrapListenerForErrorHandling(
                wrappedListener,
                request.getChannelVersion(),
                clusterService.localNode().getId(),
                request.shardId(),
                task.getId(),
                threadPool,
                lifecycle,
                this::indexExistsInClusterState
            ).delegateFailure((l, orig) -> {
                // check if we can shortcut the query phase entirely.
                if (orig.canReturnNullResponseIfMatchNoDocs()) {
                    assert orig.scroll() == null;
                    ShardSearchRequest clone = new ShardSearchRequest(orig);
                    CanMatchContext canMatchContext = createCanMatchContext(clone);
                    CanMatchShardResponse canMatchResp = canMatch(canMatchContext, false);
                    if (canMatchResp.canMatch() == false) {
                        l.onResponse(QuerySearchResult.nullInstance());
                        return;
                    }
                }
                // TODO: i think it makes sense to always do a canMatch here and
                // return an empty response (not null response) in case canMatch is false?
                executeQueryPhaseAsync(shard, orig, task, l, failedLoad);
            })
        );
    }

    private void executeQueryPhaseAsync(
        IndexShard shard,
        ShardSearchRequest request,
        CancellableTask task,
        ActionListener<SearchPhaseResult> listener,
        Consumer<SearchLoadMetrics> failedLoad
    ) {
        // wrapFailureListener requires readerContext and markAsUsed, but those are created inside the supplier
        // lambda below. The ActionListener.wrap callbacks are constructed (before the supplier runs) and must
        // therefore read the listener indirectly. completionListenerRef starts as the plain listener so that any
        // failure before the supplier runs is still forwarded. Once the supplier sets it to the wrapped version,
        // the ActionListener.wrap callbacks will invoke the one that handles readerContext cleanup on failure.
        final var completionListenerRef = new AtomicReference<>(listener);
        ensureAfterSeqNoRefreshed(shard, request, task, () -> {
            final ReaderContext readerContext = createOrGetReaderContext(request, task);
            final Releasable markAsUsed = readerContext.markAsUsed(getKeepAlive(request));
            completionListenerRef.set(wrapFailureListener(listener, readerContext, markAsUsed));
            return executeQueryPhase(request, task, readerContext);
        },
            ActionListener.wrap(result -> completionListenerRef.get().onResponse(result), e -> completionListenerRef.get().onFailure(e)),
            failedLoad
        );
    }

    private <T extends RefCounted> void ensureAfterSeqNoRefreshed(
        IndexShard shard,
        ShardSearchRequest request,
        Task task,
        CheckedSupplier<T, Exception> executable,
        ActionListener<T> listener
    ) {
        ensureAfterSeqNoRefreshed(shard, request, task, executable, listener, this::writeFailedLoad);
    }

    private <T extends RefCounted> void ensureAfterSeqNoRefreshed(
        IndexShard shard,
        ShardSearchRequest request,
        Task task,
        CheckedSupplier<T, Exception> executable,
        ActionListener<T> listener,
        Consumer<SearchLoadMetrics> failedLoad
    ) {
        final long waitForCheckpoint = request.waitForCheckpoint();
        final Executor executor = getExecutor(shard);
        final AtomicBoolean isDone = new AtomicBoolean(false);
        try {
            if (waitForCheckpoint <= UNASSIGNED_SEQ_NO) {
                runAsync(shard, task, executable, listener, failedLoad);
                // we successfully submitted the async task to the search pool so let's prewarm the shard
                if (isExecutorQueuedBeyondPrewarmingFactor(executor, prewarmingMaxPoolFactorThreshold) == false) {
                    onlinePrewarmingService.prewarm(shard);
                }
                return;
            }
            if (shard.indexSettings().getRefreshInterval().getMillis() <= 0) {
                listener.onFailure(new IllegalArgumentException("Cannot use wait_for_checkpoints with [index.refresh_interval=-1]"));
                return;
            }

            final TimeValue timeout = request.getWaitForCheckpointsTimeout();
            // The timeout is scheduled after the listener is registered, so that failures reported synchronously during registration
            // (e.g. an unissued checkpoint) cannot lose a race against it.
            final AtomicReference<Scheduler.ScheduledCancellable> timeoutTask = new AtomicReference<>();

            // allow waiting for not-yet-issued sequence number if shard isn't promotable to primary and the timeout is less than or equal
            // to 30s
            final boolean allowWaitForNotYetIssued = shard.routingEntry().isPromotableToPrimary() == false
                && NO_TIMEOUT.equals(timeout) == false
                && timeout.getSeconds() <= 30L;
            shard.addRefreshListener(waitForCheckpoint, allowWaitForNotYetIssued, new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    // We must check that the sequence number is smaller than or equal to the global checkpoint. If it is not,
                    // it is possible that a stale shard could return uncommitted documents.
                    if (shard.getLastKnownGlobalCheckpoint() >= waitForCheckpoint) {
                        searchReady();
                        return;
                    }
                    // no timeout here, since the timeout task below handles a finite one and NO_TIMEOUT must wait for the global checkpoint
                    shard.addGlobalCheckpointListener(waitForCheckpoint, new GlobalCheckpointListeners.GlobalCheckpointListener() {
                        @Override
                        public Executor executor() {
                            return EsExecutors.DIRECT_EXECUTOR_SERVICE;
                        }

                        @Override
                        public void accept(long g, Exception e) {
                            if (g != UNASSIGNED_SEQ_NO) {
                                assert waitForCheckpoint <= g
                                    : shard.shardId() + " only advanced to [" + g + "] while waiting for [" + waitForCheckpoint + "]";
                                searchReady();
                            } else {
                                assert e instanceof IndexShardClosedException : e;
                                onFailure(e);
                            }
                        }
                    }, null);
                }

                @Override
                public void onFailure(Exception e) {
                    if (isDone.compareAndSet(false, true)) {
                        cancelTimeout();
                        listener.onFailure(e);
                    }
                }

                private void cancelTimeout() {
                    final Scheduler.ScheduledCancellable scheduled = timeoutTask.get();
                    if (scheduled != null) {
                        scheduled.cancel();
                    }
                }

                private void searchReady() {
                    if (isDone.compareAndSet(false, true)) {
                        cancelTimeout();
                        runAsync(shard, task, executable, listener, failedLoad);
                        // we successfully submitted the async task to the search pool so let's prewarm the shard
                        if (isExecutorQueuedBeyondPrewarmingFactor(executor, prewarmingMaxPoolFactorThreshold) == false) {
                            onlinePrewarmingService.prewarm(shard);
                        }
                    }
                }
            });

            // TODO: this logic should be improved, the timeout should be handled in a way that removes the listener from the logic in the
            // index shard on timeout so that a timed-out listener does not use up any listener slots.
            if (NO_TIMEOUT.equals(timeout) == false && isDone.get() == false) {
                timeoutTask.set(threadPool.schedule(() -> {
                    if (isDone.compareAndSet(false, true)) {
                        var shardTarget = new SearchShardTarget(
                            shard.routingEntry().currentNodeId(),
                            shard.shardId(),
                            request.getClusterAlias()
                        );
                        var message = LoggerMessageFormat.format(
                            "Wait for seq_no [{}] refreshed timed out [{}]",
                            waitForCheckpoint,
                            timeout
                        );
                        listener.onFailure(new SearchTimeoutException(shardTarget, message));
                    }
                }, timeout, EsExecutors.DIRECT_EXECUTOR_SERVICE));
                if (isDone.get()) {
                    // the listener completed before the task was set, so it could not cancel it
                    timeoutTask.get().cancel();
                }
            }
        } catch (Exception e) {
            // the refresh listener may already be registered and complete the listener, so only fail it if nothing else has
            if (isDone.compareAndSet(false, true)) {
                listener.onFailure(e);
            }
        }
    }

    /**
     * Checks if the executor is queued beyond the prewarming factor threshold, relative to the
     * number of threads in the pool.
     * This is used to determine if we should prewarm the shard - i.e. if the executor doesn't
     * contain queued tasks beyond the prewarming factor threshold X max pool size.
     *
     * @param searchOperationsExecutor the executor that executes the search operations
     * @param prewarmingMaxPoolFactorThreshold maximum number of queued up items / thread in the search pool
     */
    // visible for testing
    static boolean isExecutorQueuedBeyondPrewarmingFactor(Executor searchOperationsExecutor, int prewarmingMaxPoolFactorThreshold) {
        if (searchOperationsExecutor instanceof ThreadPoolExecutor tpe) {
            return (tpe.getMaximumPoolSize() * prewarmingMaxPoolFactorThreshold) < tpe.getQueue().size();
        } else {
            logger.trace(
                "received executor [{}] that we can't inspect for queueing. allowing online prewarming for all searches",
                searchOperationsExecutor
            );
            return false;
        }
    }

    private IndexShard getShard(ShardSearchRequest request) {
        final ShardSearchContextId contextId = request.readerId();
        if (contextId != null && sessionId.equals(contextId.getSessionId())) {
            final ReaderContext readerContext = activeReaders.get(contextId);
            if (readerContext != null && readerContext.isRelocating() == false) {
                return readerContext.indexShard();
            }
        }
        return indicesService.indexServiceSafe(request.shardId().getIndex()).getShard(request.shardId().id());
    }

    /**
     * Runs {@code executable} on the pool of {@code shard} through the {@link QueryScheduler}, as a task of {@code shard}, so
     * its time is the search load of the shard. The phase reports its load with its result.
     */
    private <T extends RefCounted> void runAsync(
        IndexShard shard,
        Task task,
        CheckedSupplier<T, Exception> executable,
        ActionListener<T> listener
    ) {
        runAsync(shard, task, executable, listener, this::writeFailedLoad);
    }

    /**
     * As {@link #runAsync(IndexShard, Task, CheckedSupplier, ActionListener)}, and if the phase fails, gives the load it was
     * charged so far to {@code failedLoad} before failing {@code listener}.
     */
    private <T extends RefCounted> void runAsync(
        IndexShard shard,
        Task task,
        CheckedSupplier<T, Exception> executable,
        ActionListener<T> listener,
        Consumer<SearchLoadMetrics> failedLoad
    ) {
        QueryLoad load = new QueryLoad();
        QueryLoad.Charging searchLoad = load.charging(shard.shardSearchStats().searchLoadTarget());
        listener = listener.delegateResponse((l, e) -> {
            reportFailedLoad(load, searchLoad, failedLoad);
            l.onFailure(e);
        });
        shardExecutor(shard, task, load).execute(ActionRunnable.supplyAndDecRef(listener, () -> {
            TaskLoadAttribution.attribute(searchLoad);
            return executable.get();
        }));
    }

    /**
     * Gives the load of a phase that failed to {@code failedLoad}, after charging the running task so far. The pool charges the
     * rest of the task when it completes, after the failure is sent.
     */
    /**
     * Sends the load of a phase that failed back with the failure, see {@link FailedSearchLoadHeader}.
     */
    private void writeFailedLoad(SearchLoadMetrics load) {
        FailedSearchLoadHeader.write(threadPool.getThreadContext(), load);
    }

    private static void reportFailedLoad(QueryLoad load, QueryLoad.Charging searchLoad, Consumer<SearchLoadMetrics> failedLoad) {
        try {
            TaskLoadAttribution.chargeSoFar(searchLoad, System.nanoTime());
            SearchLoadMetrics snapshot = load.snapshot();
            if (snapshot.equals(SearchLoadMetrics.EMPTY) == false) {
                failedLoad.accept(snapshot);
            }
        } catch (Exception e) {
            assert false : e;
            logger.debug("failed to report the load of a failed search phase", e);
        }
    }

    /**
     * The pool of {@code shard} for the tasks of {@code task}, through the {@link QueryScheduler}. Their waiting goes to
     * {@code load}.
     */
    private Executor shardExecutor(IndexShard shard, Task task, QueryLoad load) {
        return queryScheduler.executor(queryId(task), getExecutor(shard), shard, load);
    }

    /**
     * The query of a shard task: its parent, the coordinator's task, or the task itself if it has no parent.
     */
    private TaskId queryId(Task task) {
        TaskId parent = task.getParentTaskId();
        return parent != null && parent.isSet() ? parent : new TaskId(clusterService.localNode().getId(), task.getId());
    }

    /**
     * The returned {@link SearchPhaseResult} will have had its ref count incremented by this method.
     * It is the responsibility of the caller to ensure that the ref count is correctly decremented
     * when the object is no longer needed.
     */
    private SearchPhaseResult executeQueryPhase(ShardSearchRequest request, CancellableTask task, ReaderContext readerContext)
        throws Exception {
        final Supplier<DirectoryMetrics> metricsDelta = directoryMetricsDelta();
        try (SearchContext context = createContext(readerContext, request, task, ResultsType.QUERY, true)) {
            final long afterQueryTime;
            final long beforeQueryTime = System.nanoTime();
            var opsListener = context.indexShard().getSearchOperationListener();
            opsListener.onPreQueryPhase(context);
            try {
                loadOrExecuteQueryPhase(request, context);
                if (context.queryResult().hasSearchContext() == false && readerContext.singleSession()) {
                    freeReaderContext(readerContext.id(), "query phase produced no search context (single session)");
                }
                afterQueryTime = System.nanoTime();
                opsListener.onQueryPhase(context, afterQueryTime - beforeQueryTime);
                opsListener = null;
            } finally {
                if (opsListener != null) {
                    opsListener.onFailedQueryPhase(context);
                }
            }
            if (request.numberOfShards() == 1 && (request.source() == null || request.source().rankBuilder() == null)) {
                // we already have query results, but we can run fetch at the same time
                // in this case we reuse the search context across search and fetch phase, hence we need to clear the cancellation
                // checks that were applied by the query phase before running fetch. Note that the timeout checks are not applied
                // to the fetch phase, while the cancellation checks are.
                context.searcher().clearQueryCancellations();
                if (context.lowLevelCancellation()) {
                    context.searcher().addQueryCancellation(() -> {
                        if (task != null) {
                            task.ensureNotCancelled();
                        }
                    });
                }
                context.addFetchResult();
                QueryFetchSearchResult result = executeFetchPhase(readerContext, context, afterQueryTime);
                setDirectoryMetrics(result, metricsDelta, context);
                return result;
            } else {
                // Pass the rescoreDocIds to the queryResult to send them the coordinating node and receive them back in the fetch phase.
                // We also pass the rescoreDocIds to the LegacyReaderContext in case the search state needs to stay in the data node.
                final RescoreDocIds rescoreDocIds = context.rescoreDocIds();
                context.queryResult().setRescoreDocIds(rescoreDocIds);
                readerContext.setRescoreDocIds(rescoreDocIds);
                // inc-ref query result because we close the SearchContext that references it in this try-with-resources block
                context.queryResult().incRef();
                setDirectoryMetrics(context.queryResult(), metricsDelta, context);
                return context.queryResult();
            }
        } catch (Exception e) {
            // execution exception can happen while loading the cache, strip it
            if (e instanceof ExecutionException) {
                e = (e.getCause() == null || e.getCause() instanceof Exception)
                    ? (Exception) e.getCause()
                    : new ElasticsearchException(e.getCause());
            }
            logger.trace("Query phase failed", e);
            throw e;
        }
    }

    private Supplier<DirectoryMetrics> directoryMetricsDelta() {
        return indicesService.directoryMetricsDelta();
    }

    private static void setDirectoryMetrics(SearchPhaseResult result, Supplier<DirectoryMetrics> metricsDelta, SearchContext context) {
        result.setDirectoryMetrics(chargeAndAddQueryMetrics(metricsDelta.get().merge(context.getWorkerThreadsMetrics()), context));
    }

    private static void setFetchDirectoryMetrics(SearchPhaseResult result, SearchContext context) {
        result.setDirectoryMetrics(
            chargeAndAddQueryMetrics(context.getFetchThreadsMetrics().merge(context.getWorkerThreadsMetrics()), context)
        );
    }

    /**
     * Adds the load of the phase to its result, after charging the running task so far, and the peak memory of the query
     * on this node.
     */
    private static DirectoryMetrics chargeAndAddQueryMetrics(DirectoryMetrics metrics, SearchContext context) {
        QueryScheduler.QueryPart queryPart = context.queryPart();
        if (queryPart != null) {
            metrics = metrics.merge(SearchMemoryMetrics.directoryMetricsOf(queryPart));
        }
        QueryLoad.Charging searchLoad = context.searchLoad();
        if (searchLoad == null) {
            return metrics;
        }
        TaskLoadAttribution.chargeSoFar(searchLoad, System.nanoTime());
        return metrics.merge(SearchLoadMetrics.directoryMetricsOf(searchLoad.load()));
    }

    public void executeRankFeaturePhase(RankFeatureShardRequest request, SearchShardTask task, ActionListener<RankFeatureResult> listener) {
        final ShardSearchRequest suppliedShardSearchRequest = request.getShardSearchRequest();
        final ReaderContext readerContext = findReaderContext(
            request.contextId(),
            request,
            suppliedShardSearchRequest == null ? null : suppliedShardSearchRequest.shardId()
        );
        final ShardSearchRequest shardSearchRequest = readerContext.getShardSearchRequest(request.getShardSearchRequest());
        listener = wrapListenerForErrorHandling(
            listener,
            shardSearchRequest.getChannelVersion(),
            clusterService.localNode().getId(),
            shardSearchRequest.shardId(),
            task.getId(),
            threadPool,
            lifecycle,
            this::indexExistsInClusterState
        );
        final Releasable markAsUsed = readerContext.markAsUsed(getKeepAlive(shardSearchRequest));
        runAsync(readerContext.indexShard(), task, () -> {
            final Supplier<DirectoryMetrics> metricsDelta = directoryMetricsDelta();
            try (SearchContext searchContext = createContext(readerContext, shardSearchRequest, task, ResultsType.RANK_FEATURE, false)) {
                int[] docIds = request.getDocIds();
                if (docIds == null || docIds.length == 0) {
                    searchContext.rankFeatureResult().shardResult(EMPTY_RESULT);
                    searchContext.rankFeatureResult().incRef();
                    setDirectoryMetrics(searchContext.rankFeatureResult(), metricsDelta, searchContext);
                    return searchContext.rankFeatureResult();
                }
                RankFeatureShardPhase.prepareForFetch(searchContext, request);
                fetchPhase.execute(searchContext, docIds, null);
                try {
                    RankFeatureShardPhase.processFetch(searchContext);
                } finally {
                    searchContext.fetchResult().releaseCircuitBreakerBytes();
                }
                var rankFeatureResult = searchContext.rankFeatureResult();
                rankFeatureResult.incRef();
                setDirectoryMetrics(rankFeatureResult, metricsDelta, searchContext);
                return rankFeatureResult;
            } catch (Exception e) {
                assert TransportActions.isShardNotAvailableException(e) == false : new AssertionError(e);
                // we handle the failure in the failure listener below
                throw e;
            }
        }, wrapFailureListener(listener, readerContext, markAsUsed));
    }

    private QueryFetchSearchResult executeFetchPhase(ReaderContext reader, SearchContext context, long afterQueryTime) {
        var opsListener = context.indexShard().getSearchOperationListener();
        try {
            opsListener.onPreFetchPhase(context);
            fetchPhase.execute(context, shortcutDocIdsToLoad(context), null);
            if (reader.singleSession()) {
                freeReaderContext(reader.id(), "fetch phase complete (single session)");
            }
            opsListener.onFetchPhase(context, System.nanoTime() - afterQueryTime);
            opsListener = null;
        } finally {
            if (opsListener != null) {
                opsListener.onFailedFetchPhase(context);
            }
        }
        // This will incRef the QuerySearchResult when it gets created
        return QueryFetchSearchResult.of(context.queryResult(), context.fetchResult());
    }

    /*
     * Fetch phase lifecycle overview:
     *
     * 1. Fetch build phase:
     *    - Executes fetch sub-phases and builds hits
     *    - Signals success/failure via buildListener
     *    - Records stats and releases shard search context
     *
     * 2. Final completion phase:
     *    - For streaming responses, waits for all chunk ACKs
     *    - Completes the request listener
     */
    public void executeFetchPhase(
        ShardFetchRequest request,
        CancellableTask task,
        FetchPhaseResponseChunk.Writer writer,
        ActionListener<FetchSearchResult> listener
    ) {
        final ActionListener<FetchSearchResult> releaseListener = releaseCircuitBreakerOnResponse(
            badRequestIfPatternTooComplex(listener),
            result -> result
        );
        final ShardSearchRequest suppliedShardSearchRequest = request.getShardSearchRequest();
        final ReaderContext readerContext = findReaderContext(
            request.contextId(),
            request,
            suppliedShardSearchRequest == null ? null : suppliedShardSearchRequest.shardId()
        );
        final ShardSearchRequest shardSearchRequest = readerContext.getShardSearchRequest(request.getShardSearchRequest());
        final Releasable markAsUsed = readerContext.markAsUsed(getKeepAlive(shardSearchRequest));

        // FetchPhase.execute() completes asynchronously: immediately for non-streaming, after all chunk ACKs for streaming
        rewriteAndFetchShardRequest(
            readerContext.indexShard(),
            shardSearchRequest,
            task,
            ActionListener.wrap(
                rewritten -> doFetchPhase(request, readerContext, rewritten, task, markAsUsed, writer, releaseListener),
                e -> {
                    Releasables.close(markAsUsed);
                    releaseListener.onFailure(e);
                }
            )
        );
    }

    /**
     * Submits the fetch phase work to the search thread pool. Invoked after the shard request has been rewritten.
     */
    private void doFetchPhase(
        ShardFetchRequest request,
        ReaderContext readerContext,
        ShardSearchRequest rewritten,
        CancellableTask task,
        Releasable markAsUsed,
        FetchPhaseResponseChunk.Writer writer,
        ActionListener<FetchSearchResult> listener
    ) {
        // the chunks produced after the first one queue for the shard and are its tasks too
        final QueryLoad load = new QueryLoad();
        final Executor searchExecutor = TaskLoadAttribution.charging(
            shardExecutor(readerContext.indexShard(), task, load),
            load.charging(readerContext.indexShard().shardSearchStats().searchLoadTarget())
        );
        searchExecutor.execute(new AbstractRunnable() {
            private volatile SearchContext searchContext;

            private final Releasable closeOnce = Releasables.releaseOnce(Releasables.wrap(() -> {
                if (readerContext.singleSession()) freeReaderContext(request.contextId(), "fetch phase finalize (single session)");
            }, () -> Releasables.close(searchContext), markAsUsed));

            @Override
            protected void doRun() throws Exception {
                final long startTime;
                final SearchOperationListener opsListener;
                this.searchContext = createContext(readerContext, rewritten, task, ResultsType.FETCH, false);
                startTime = System.nanoTime();
                opsListener = searchContext.indexShard().getSearchOperationListener();
                opsListener.onPreFetchPhase(searchContext);

                final FetchSearchResult fetchResult = searchContext.fetchResult();
                fetchResult.incRef();

                try {
                    prepareFetchContext(request, readerContext, searchContext);

                    fetchPhase.execute(
                        searchContext,
                        request.docIds(),
                        request.getRankDocks(),
                        null,
                        writer,
                        fetchPhaseMaxInFlightChunks,
                        fetchPhaseTargetChunkBytes,
                        searchExecutor,
                        newFetchBuildListener(opsListener, searchContext, startTime, fetchResult, closeOnce),
                        newFetchCompletionListener(listener, fetchResult)
                    );
                } catch (Exception e) {
                    try {
                        opsListener.onFailedFetchPhase(searchContext);
                    } finally {
                        Releasables.close(closeOnce, fetchResult::decRef);
                    }
                    throw e;
                }
            }

            @Override
            public void onFailure(Exception e) {
                assert TransportActions.isShardNotAvailableException(e) == false : new AssertionError(e);
                Releasables.close(closeOnce);
                listener.onFailure(e);
            }
        });
    }

    private static void prepareFetchContext(ShardFetchRequest request, ReaderContext readerContext, SearchContext searchContext) {
        if (request.lastEmittedDoc() != null) {
            searchContext.scrollContext().lastEmittedDoc = request.lastEmittedDoc();
        }
        searchContext.assignRescoreDocIds(readerContext.getRescoreDocIds(request.getRescoreDocIds()));
        searchContext.searcher().setAggregatedDfs(readerContext.getAggregatedDfs(request.getAggregatedDfs()));
    }

    /**
     * Creates a listener that records fetch phase timing/failure stats, resolves directory metrics,
     * and releases the SearchContext and shard resources once the fetch build completes (hits assembled or failed).
     */
    private static ActionListener<Void> newFetchBuildListener(
        SearchOperationListener opsListener,
        SearchContext searchContext,
        long startTime,
        FetchSearchResult fetchResult,
        Releasable closeOnce
    ) {
        return ActionListener.runAfter(ActionListener.wrap(ignored -> {
            setFetchDirectoryMetrics(fetchResult, searchContext);
            opsListener.onFetchPhase(searchContext, System.nanoTime() - startTime);
        }, e -> opsListener.onFailedFetchPhase(searchContext)), closeOnce::close);
    }

    /**
     * Creates a listener that forwards the {@link FetchSearchResult} to the caller and manages the result's ref count.
     * For streaming, this fires only after all response chunks have been ACKed.
     */
    private static ActionListener<Void> newFetchCompletionListener(
        ActionListener<FetchSearchResult> listener,
        FetchSearchResult fetchResult
    ) {
        return ActionListener.releaseAfter(listener.map(ignored -> fetchResult), fetchResult::decRef);
    }

    public void executeQueryPhase(
        InternalScrollSearchRequest request,
        SearchShardTask task,
        ActionListener<ScrollQuerySearchResult> listener,
        TransportVersion version
    ) {
        final LegacyReaderContext readerContext = (LegacyReaderContext) findReaderContext(request.contextId(), request, null);
        listener = wrapListenerForErrorHandling(
            listener,
            version,
            clusterService.localNode().getId(),
            readerContext.indexShard().shardId(),
            task.getId(),
            threadPool,
            lifecycle,
            this::indexExistsInClusterState
        );
        final Releasable markAsUsed;
        try {
            markAsUsed = readerContext.markAsUsed(getScrollKeepAlive(request.scroll()));
        } catch (Exception e) {
            // We need to release the reader context of the scroll when we hit any exception (here the keep_alive can be too large)
            freeReaderContext(readerContext.id(), "scroll query phase keep-alive markAsUsed failed: " + e.getClass().getSimpleName());
            throw e;
        }
        runAsync(readerContext.indexShard(), task, () -> {
            final Supplier<DirectoryMetrics> metricsDelta = directoryMetricsDelta();
            final ShardSearchRequest shardSearchRequest = readerContext.getShardSearchRequest(null);
            try (SearchContext searchContext = createContext(readerContext, shardSearchRequest, task, ResultsType.QUERY, false);) {
                var opsListener = searchContext.indexShard().getSearchOperationListener();
                final long beforeQueryTime = System.nanoTime();
                opsListener.onPreQueryPhase(searchContext);
                try {
                    searchContext.searcher().setAggregatedDfs(readerContext.getAggregatedDfs(null));
                    processScroll(request, searchContext);
                    QueryPhase.execute(searchContext);
                    opsListener.onQueryPhase(searchContext, System.nanoTime() - beforeQueryTime);
                    opsListener = null;
                } finally {
                    if (opsListener != null) {
                        opsListener.onFailedQueryPhase(searchContext);
                    }
                }
                readerContext.setRescoreDocIds(searchContext.rescoreDocIds());
                // ScrollQuerySearchResult will incRef the QuerySearchResult when it gets constructed.
                ScrollQuerySearchResult result = new ScrollQuerySearchResult(searchContext.queryResult(), searchContext.shardTarget());
                setDirectoryMetrics(result, metricsDelta, searchContext);
                return result;
            } catch (Exception e) {
                logger.trace("Query phase failed", e);
                // we handle the failure in the failure listener below
                throw e;
            }
        }, wrapFailureListener(listener, markAsUsed, e -> processScrollContinuationFailure(readerContext, e)));
        // we successfully submitted the async task to the search pool so let's prewarm the shard
        if (isExecutorQueuedBeyondPrewarmingFactor(getExecutor(readerContext.indexShard()), prewarmingMaxPoolFactorThreshold) == false) {
            onlinePrewarmingService.prewarm(readerContext.indexShard());
        }
    }

    /**
     * The returned {@link SearchPhaseResult} will have had its ref count incremented by this method.
     * It is the responsibility of the caller to ensure that the ref count is correctly decremented
     * when the object is no longer needed.
     */
    public void executeQueryPhase(
        QuerySearchRequest request,
        SearchShardTask task,
        ActionListener<QuerySearchResult> listener,
        TransportVersion version
    ) {
        final ShardSearchRequest suppliedShardSearchRequest = request.shardSearchRequest();
        final ReaderContext readerContext = findReaderContext(
            request.contextId(),
            suppliedShardSearchRequest,
            suppliedShardSearchRequest == null ? null : suppliedShardSearchRequest.shardId()
        );
        final ShardSearchRequest shardSearchRequest = readerContext.getShardSearchRequest(request.shardSearchRequest());
        listener = wrapListenerForErrorHandling(
            listener,
            version,
            clusterService.localNode().getId(),
            shardSearchRequest.shardId(),
            task.getId(),
            threadPool,
            lifecycle,
            this::indexExistsInClusterState
        );
        final Releasable markAsUsed = readerContext.markAsUsed(getKeepAlive(shardSearchRequest));
        rewriteAndFetchShardRequest(readerContext.indexShard(), shardSearchRequest, task, listener.delegateFailure((l, rewritten) -> {
            // fork the execution in the search thread pool
            runAsync(readerContext.indexShard(), task, () -> {
                final Supplier<DirectoryMetrics> metricsDelta = directoryMetricsDelta();
                readerContext.setAggregatedDfs(request.dfs());
                try (SearchContext searchContext = createContext(readerContext, shardSearchRequest, task, ResultsType.QUERY, true);) {
                    final QuerySearchResult queryResult;
                    var opsListener = searchContext.indexShard().getSearchOperationListener();
                    final long before = System.nanoTime();
                    opsListener.onPreQueryPhase(searchContext);
                    try {
                        searchContext.searcher().setAggregatedDfs(request.dfs());
                        QueryPhase.execute(searchContext);
                        queryResult = searchContext.queryResult();
                        if (queryResult.hasSearchContext() == false && readerContext.singleSession()) {
                            // no hits, we can release the context since there will be no fetch phase
                            freeReaderContext(readerContext.id(), "query phase produced no hits (single session)");
                        }
                        opsListener.onQueryPhase(searchContext, System.nanoTime() - before);
                        opsListener = null;
                    } finally {
                        if (opsListener != null) {
                            opsListener.onFailedQueryPhase(searchContext);
                        }
                    }
                    // Pass the rescoreDocIds to the queryResult to send them the coordinating node
                    // and receive them back in the fetch phase.
                    // We also pass the rescoreDocIds to the LegacyReaderContext in case the search state needs to stay in the data node.
                    final RescoreDocIds rescoreDocIds = searchContext.rescoreDocIds();
                    queryResult.setRescoreDocIds(rescoreDocIds);
                    readerContext.setRescoreDocIds(rescoreDocIds);
                    // inc-ref query result because we close the SearchContext that references it in this try-with-resources block
                    queryResult.incRef();
                    setDirectoryMetrics(queryResult, metricsDelta, searchContext);
                    return queryResult;
                } catch (Exception e) {
                    assert TransportActions.isShardNotAvailableException(e) == false : new AssertionError(e);
                    logger.trace("Query phase failed", e);
                    // we handle the failure in the failure listener below
                    throw e;
                }
            }, wrapFailureListener(l, readerContext, markAsUsed));
            // we successfully submitted the async task to the search pool so let's prewarm the shard
            if (isExecutorQueuedBeyondPrewarmingFactor(
                getExecutor(readerContext.indexShard()),
                prewarmingMaxPoolFactorThreshold
            ) == false) {
                onlinePrewarmingService.prewarm(readerContext.indexShard());
            }
        }));
    }

    private Executor getExecutor(IndexShard indexShard) {
        assert indexShard != null;
        final String executorName;
        if (indexShard.isSystem()) {
            executorName = executorSelector.executorForSearch(indexShard.shardId().getIndexName());
        } else {
            executorName = Names.SEARCH;
        }
        return threadPool.executor(executorName);
    }

    public void executeFetchPhase(
        InternalScrollSearchRequest request,
        SearchShardTask task,
        ActionListener<ScrollQueryFetchSearchResult> listener
    ) {
        final LegacyReaderContext readerContext = (LegacyReaderContext) findReaderContext(request.contextId(), request, null);
        final Releasable markAsUsed;
        try {
            markAsUsed = readerContext.markAsUsed(getScrollKeepAlive(request.scroll()));
        } catch (Exception e) {
            // We need to release the reader context of the scroll when we hit any exception (here the keep_alive can be too large)
            freeReaderContext(readerContext.id(), "scroll fetch phase keep-alive markAsUsed failed: " + e.getClass().getSimpleName());
            throw e;
        }

        runAsync(readerContext.indexShard(), task, () -> {
            final Supplier<DirectoryMetrics> metricsDelta = directoryMetricsDelta();
            final ShardSearchRequest shardSearchRequest = readerContext.getShardSearchRequest(null);
            try (SearchContext searchContext = createContext(readerContext, shardSearchRequest, task, ResultsType.FETCH, false);) {
                var opsListener = readerContext.indexShard().getSearchOperationListener();
                final long beforeQueryTime = System.nanoTime();
                final long afterQueryTime;
                try {
                    opsListener.onPreQueryPhase(searchContext);
                    searchContext.assignRescoreDocIds(readerContext.getRescoreDocIds(null));
                    searchContext.searcher().setAggregatedDfs(readerContext.getAggregatedDfs(null));
                    processScroll(request, searchContext);
                    searchContext.addQueryResult();
                    QueryPhase.execute(searchContext);
                    afterQueryTime = System.nanoTime();
                    opsListener.onQueryPhase(searchContext, afterQueryTime - beforeQueryTime);
                    opsListener = null;
                } finally {
                    if (opsListener != null) {
                        opsListener.onFailedQueryPhase(searchContext);
                    }
                }
                QueryFetchSearchResult fetchSearchResult = executeFetchPhase(readerContext, searchContext, afterQueryTime);
                ScrollQueryFetchSearchResult result = new ScrollQueryFetchSearchResult(fetchSearchResult, searchContext.shardTarget());
                setDirectoryMetrics(result, metricsDelta, searchContext);
                return result;
            } catch (Exception e) {
                assert TransportActions.isShardNotAvailableException(e) == false : new AssertionError(e);
                logger.trace("Fetch phase failed", e);
                // we handle the failure in the failure listener below
                throw e;
            }
        },
            wrapFailureListener(
                releaseCircuitBreakerOnResponse(badRequestIfPatternTooComplex(listener), result -> result.result().fetchResult()),
                markAsUsed,
                e -> processScrollContinuationFailure(readerContext, e)
            )
        );
    }

    protected void checkCancelled(CancellableTask task) {
        // check cancellation as early as possible, as it avoids opening up a Lucene reader on FrozenEngine
        try {
            task.ensureNotCancelled();
        } catch (TaskCancelledException e) {
            logger.trace("task cancelled [id: {}, action: {}]", task.getId(), task.getAction());
            throw e;
        }
    }

    /**
     * Looks up a registered reader context by id. When {@code expectedShard} is given, the context must belong to that
     * shard. {@link SearchOperationListener#validateReaderContext} then runs, so listeners such as the security listener
     * can reject the caller. Their exceptions propagate. A rejection frees the context only if it serves a single
     * search or a scroll.
     *
     * @throws SearchContextMissingException if no context has this id
     * @throws IllegalArgumentException if the id has no session id, or the context belongs to another shard
     */
    public ReaderContext findReaderContext(ShardSearchContextId id, TransportRequest request, @Nullable ShardId expectedShard)
        throws SearchContextMissingException {
        if (id.getSessionId().isEmpty()) {
            throw new IllegalArgumentException("Session id must be specified");
        }
        final ReaderContext reader = activeReaders.get(id);
        if (reader == null) {
            throw new SearchContextMissingException(id);
        }
        // The context-id must resolve to a reader for the expected shard.
        // If these don't match it's a sign that the input (e.g. supplied PIT id) was corrupted or tampered with.
        if (expectedShard != null) {
            ensureReaderContextMatchesShard(id, reader, expectedShard);
        }

        try {
            reader.validate(request);
        } catch (Exception exc) {
            processFailure(reader, exc);
            throw exc;
        }
        return reader;
    }

    private void ensureReaderContextMatchesShard(ShardSearchContextId id, ReaderContext reader, ShardId expectedShard) {
        if (expectedShard.equals(reader.indexShard().shardId()) == false) {
            logger.info(
                "Rejecting search context id {} because it does not match expected shard {}; reader context is on shard {}",
                id,
                expectedShard,
                reader.indexShard().shardId()
            );
            throw new IllegalArgumentException("search context id is not valid");
        }
    }

    /**
     * Returns the reader context that {@code request} names, or registers a new one for its shard. A new context serves a
     * single search: {@link #findReaderContext} finds it, and completing the search, removing the index, or stopping the node frees it.
     * <p>
     * The reaper will clean it up if none of those things happen in time, which is needed in the case of a client executing a scroll search
     * which crashes before it reaches the last page. The reaper also defends against bugs within Elasticsearch which prevent a search from
     * completing, but such bugs should still be reported and fixed.
     * <p>
     * Its keep-alive is the one of the request, or {@code search.default_keep_alive}.
     * <p>
     * Callers outside the search phases free it with {@link #freeReaderContext}.
     *
     * @param task the task that opens the context, logged when the context opens and closes. May be {@code null}.
     */
    public final ReaderContext createOrGetReaderContext(ShardSearchRequest request, @Nullable Task task) {
        ShardSearchContextId contextId = request.readerId();
        final long keepAliveInMillis = getKeepAlive(request);
        if (contextId != null) {
            try {
                return findReaderContext(contextId, request, request.shardId());
            } catch (SearchContextMissingException e) {
                logger.debug("failed to find active reader context [id: {}]", contextId);
                if (contextId.isRetryable() == false) {
                    throw e;
                }
                // We retry creating a ReaderContext on this node if we can get a searcher with same searcher id as in the original
                // PIT context. This is currently possible for e.g. ReadOnlyEngine and its child FrozenEngine where a commitId is
                // calculated from the ids of the underlying segments of an index commit
                final IndexService indexService = indicesService.indexServiceSafe(request.shardId().getIndex());
                final IndexShard shard = indexService.getShard(request.shardId().id());
                final Engine.SearcherSupplier searcherSupplier = shard.acquireExternalSearcherSupplier(request.getSplitShardCountSummary());
                if (contextId.sameSearcherIdsAs(searcherSupplier.getSearcherId()) == false) {
                    searcherSupplier.close();
                    throw e;
                }
                ReaderContext readerContext = null;
                // don't handle contexts originating from the current SearchService session, they get added as normal temporary contexts
                if (pitRelocationEnabled && sessionId.equals(contextId.getSessionId()) == false) {
                    readerContext = createAndPutRelocatedPitContext(
                        contextId,
                        indexService,
                        shard,
                        searcherSupplier,
                        getDefaultKeepAliveInMillis(),
                        // We assume that resharding metadata is irrelevant in this context because:
                        // 1. Resharding is currently a stateless-only feature (meaning tied to IndexEngine)
                        // 2. Even if it was implemented in stateful, it makes little sense to perform
                        // resharding on a shard using ReadOnlyEngine or FrozenEngine since the data is static.
                        // We assume that before e.g. moving index to frozen tier the system will ensure that
                        // all resharding operations are complete.
                        null,
                        SplitShardCountSummary.IRRELEVANT
                    );
                    if (logger.isDebugEnabled()) {
                        logger.debug(
                            "Recreated reader context [{}] kind [{}] creator_task [{}]",
                            readerContext.id(),
                            contextKind(readerContext),
                            formatCreatorTaskId(readerContext)
                        );
                    }
                } else {
                    readerContext = createAndPutReaderContext(request, indexService, shard, searcherSupplier, defaultKeepAlive, task);
                }
                return readerContext;
            }
        }
        final IndexService indexService = indicesService.indexServiceSafe(request.shardId().getIndex());
        final IndexShard shard = indexService.getShard(request.shardId().id());
        return createAndPutReaderContext(
            request,
            indexService,
            shard,
            shard.acquireExternalSearcherSupplier(request.getSplitShardCountSummary()),
            keepAliveInMillis,
            task
        );
    }

    private void logOpened(ReaderContext readerContext) {
        if (logger.isDebugEnabled()) {
            logger.debug(
                "opened reader context [{}] kind [{}] creator_task [{}]",
                readerContext.id(),
                contextKind(readerContext),
                formatCreatorTaskId(readerContext)
            );
        }
    }

    final ReaderContext createAndPutReaderContext(
        ShardSearchRequest request,
        IndexService indexService,
        IndexShard shard,
        Engine.SearcherSupplier reader,
        long keepAliveInMillis,
        Task task
    ) {
        ReaderContext readerContext = null;
        Releasable decreaseScrollContexts = null;
        try {
            final long creatorTaskId = creatorTaskIdOf(task);
            if (request.scroll() != null) {
                final ShardSearchContextId id = new ShardSearchContextId(sessionId, idGenerator.incrementAndGet());
                decreaseScrollContexts = openScrollContexts::decrementAndGet;
                if (openScrollContexts.incrementAndGet() > maxOpenScrollContext) {
                    throw new TooManyScrollContextsException(maxOpenScrollContext, MAX_OPEN_SCROLL_CONTEXT.getKey());
                }
                readerContext = new LegacyReaderContext(id, indexService, shard, reader, request, keepAliveInMillis, creatorTaskId);
                readerContext.addOnClose(decreaseScrollContexts);
                decreaseScrollContexts = null;
            } else {
                final ShardSearchContextId id = new ShardSearchContextId(sessionId, idGenerator.incrementAndGet(), reader.getSearcherId());
                readerContext = new ReaderContext(id, indexService, shard, reader, keepAliveInMillis, true, creatorTaskId);
            }
            reader = null;
            final ReaderContext finalReaderContext = readerContext;
            final SearchOperationListener searchOperationListener = shard.getSearchOperationListener();
            searchOperationListener.onNewReaderContext(finalReaderContext);
            if (finalReaderContext.scrollContext() != null) {
                searchOperationListener.onNewScrollContext(finalReaderContext);
                readerContext.addOnClose(() -> searchOperationListener.onFreeScrollContext(finalReaderContext));
            }
            readerContext.addOnClose(() -> searchOperationListener.onFreeReaderContext(finalReaderContext));
            // Also tracks a context re-created for a retryable PIT, since its new id is only in the response too.
            trackOpeningRequest(request, finalReaderContext);
            putReaderContext(finalReaderContext);
            readerContext = null;
            logOpened(finalReaderContext);
            return finalReaderContext;
        } finally {
            Releasables.close(reader, readerContext, decreaseScrollContexts);
        }
    }

    public final ReaderContext createAndPutRelocatedPitContext(
        ShardSearchContextId contextId,
        IndexService indexService,
        IndexShard shard,
        Engine.SearcherSupplier reader,
        long keepAliveInMillis,
        IndexReshardingMetadata relocatedReshardingMetadata,
        SplitShardCountSummary relocatedSplitShardCountSummary
    ) {
        PitReaderContext readerContext = null;
        try {
            long newKey = idGenerator.incrementAndGet();

            readerContext = new PitReaderContext(
                contextId,
                indexService,
                shard,
                reader,
                keepAliveInMillis,
                relocatedReshardingMetadata,
                relocatedSplitShardCountSummary,
                0L
            );
            reader = null;
            final ReaderContext finalReaderContext = readerContext;
            final SearchOperationListener searchOperationListener = shard.getSearchOperationListener();
            searchOperationListener.onNewReaderContext(finalReaderContext);
            readerContext.addOnClose(() -> searchOperationListener.onFreeReaderContext(finalReaderContext));
            putRelocatedReaderContext(newKey, readerContext);

            // Check that we don't already have a relocation mapping for this context id
            final Long previous = activeReaders.generateRelocationMapping(contextId, newKey);
            if (previous != null) {
                // Another thread already mapped this context id. The map is not shard-specific, so do not reuse that reader
                // when it belongs to a different shard than the one this call is relocating onto.
                ReaderContext removed = removeReaderContext(new ShardSearchContextId(sessionId, newKey));
                removed.close();
                readerContext = null;
                final ReaderContext existing = activeReaders.get(contextId);
                if (existing != null) {
                    ensureReaderContextMatchesShard(contextId, existing, shard.shardId());
                }
                return existing;
            }
            readerContext = null;
            return finalReaderContext;
        } finally {
            Releasables.close(reader, readerContext);
        }
    }

    protected void putRelocatedReaderContext(Long mappingKey, PitReaderContext context) {
        activeReaders.putRelocatedReader(mappingKey, context);
        final Index index = context.indexShard().shardId().getIndex();
        if (indicesService.hasIndex(index) == false) {
            // The relocation mapping has not been created yet at this point, so we must remove
            // by the local key rather than by context.id() (which would look up via relocationMap).
            removeReaderContext(new ShardSearchContextId(sessionId, mappingKey), "index not found during putRelocatedReaderContext");
            throw new IndexNotFoundException(index);
        }
    }

    /**
     * Opens the reader context for given shardId. The newly opened reader context is expected to be explicitly closed by the caller (which
     * may ultimately be an external REST client) but we also impose a {@code keepAlive} timeout to defend against client crashes, network
     * failures which prevent delivering the context ID to the caller, and caller bugs.
     */
    public void openReaderContext(
        ShardId shardId,
        TimeValue keepAlive,
        SplitShardCountSummary splitShardCountSummary,
        ActionListener<ShardSearchContextId> listener
    ) {
        openReaderContext(shardId, keepAlive, null, splitShardCountSummary, listener);
    }

    /**
     * Opens the reader context for given shardId. The newly opened reader context is expected to be explicitly closed by the caller (which
     * may ultimately be an external REST client) but we also impose a {@code keepAlive} timeout to defend against client crashes, network
     * failures which prevent delivering the context ID to the caller, and caller bugs.
     */
    public void openReaderContext(
        ShardId shardId,
        TimeValue keepAlive,
        Task task,
        SplitShardCountSummary splitShardCountSummary,
        ActionListener<ShardSearchContextId> listener
    ) {
        checkKeepAliveLimit(keepAlive.millis());
        final IndexService indexService = indicesService.indexServiceSafe(shardId.getIndex());
        final IndexShard shard = indexService.getShard(shardId.id());
        final SearchOperationListener searchOperationListener = shard.getSearchOperationListener();
        final long creatorTaskId = creatorTaskIdOf(task);
        shard.ensureShardSearchActive(threadPool.executor(Names.SEARCH), ignored -> {
            Engine.SearcherSupplier searcherSupplier = null;
            ReaderContext readerContext = null;
            try {
                // Note that resharding metadata obtained here is not necessarily identical
                // to what will be used when deciding to apply search filters in `acquireExternalSearcherSupplier` just below.
                // That is not a problem since it can only move "forward" and that is non-breaking.
                //
                // If `splitShardCountSummary` is older we'll never apply filters and the only change could be the move
                // to READY_FOR_CLEANUP which would fail this request anyway.
                //
                // If `splitShardCountSummary` is current we'll apply filters unless the shard is DONE
                // (this applies to both source and target).
                // It is possible that we don't see DONE in this instance but the search filters logic will.
                // That is also okay since we'll just apply noop filters when this PIT gets relocated.
                //
                // If resharding metadata "appears" right after we obtain it here it's idential to the older summary case.
                //
                // If resharding metadata gets removed, then again we may apply noop filters
                // when PIT is relocated but there is no correctness issues.
                IndexReshardingMetadata reshardingMetadataForContext = shard.indexSettings().getIndexMetadata().getReshardingMetadata();

                searcherSupplier = shard.acquireExternalSearcherSupplier(splitShardCountSummary);
                final ShardSearchContextId id = new ShardSearchContextId(
                    sessionId,
                    idGenerator.incrementAndGet(),
                    searcherSupplier.getSearcherId()
                );
                readerContext = new PitReaderContext(
                    id,
                    indexService,
                    shard,
                    searcherSupplier,
                    keepAlive.millis(),
                    reshardingMetadataForContext,
                    splitShardCountSummary,
                    creatorTaskId
                );
                final ReaderContext finalReaderContext = readerContext;
                searcherSupplier = null; // transfer ownership to reader context
                searchOperationListener.onNewReaderContext(readerContext);
                readerContext.addOnClose(() -> searchOperationListener.onFreeReaderContext(finalReaderContext));
                if (logger.isDebugEnabled()) {
                    logger.debug(
                        "Opening new reader context [{}] on node [{}] kind [{}] creator_task [{}]",
                        readerContext.id(),
                        clusterService.state().nodes().getLocalNode(),
                        contextKind(readerContext),
                        formatCreatorTaskId(readerContext)
                    );
                }
                putReaderContext(readerContext);
                readerContext = null;
                listener.onResponse(finalReaderContext.id());
            } catch (Exception exc) {
                Releasables.closeWhileHandlingException(searcherSupplier, readerContext);
                listener.onFailure(exc);
            }
        });
    }

    protected SearchContext createContext(
        ReaderContext readerContext,
        ShardSearchRequest request,
        CancellableTask task,
        ResultsType resultsType,
        boolean includeAggregations
    ) throws IOException {
        checkCancelled(task);
        // the context charges the query's breaker and keeps the query tracked until it closes
        QueryScheduler.QueryPart part = queryPart(task);
        final DefaultSearchContext context;
        try {
            context = createSearchContext(readerContext, request, defaultSearchTimeout, resultsType, part.breaker());
        } catch (Exception e) {
            part.close();
            throw e;
        }
        // slices are charged to the phase that creates the context
        QueryLoad.Charging searchLoad = QueryLoad.Charging.running();
        if (searchLoad != null) {
            context.searchLoad(searchLoad);
        }

        context.queryPart(part);

        // Release the memory used for query construction once the search context is closed, before its part.
        context.addReleasable(context.getSearchExecutionContext()::releaseQueryConstructionMemory);
        context.addReleasable(part);
        resultsType.addResultsObject(context);

        try {
            if (request.scroll() != null) {
                context.scrollContext().scroll = request.scroll();
            }
            parseSource(context, request.source(), includeAggregations, part.bigArrays(bigArrays));

            // if the from and size are still not set, default them
            if (context.from() == -1) {
                context.from(DEFAULT_FROM);
            }
            if (context.size() == -1) {
                context.size(DEFAULT_SIZE);
            }
            context.setTask(task);

            context.preProcess();
        } catch (Exception e) {
            context.close();
            throw e;
        }

        if (readerContext.scrollContext() != null) {
            // Freed readers close only after in-flight phases release them. Registering the task lets index removal cancel
            // a scroll phase blocked inside its SearchContext try-with-resources so it can exit and close that context.
            // Only scroll is tracked: that is the case that leaked (#161316), and other searches keep today's behavior.
            readerContext.addInFlightSearch(task, context);
            // Registration happens before this check, and cancellation publishes its reason before sweeping the registered
            // tasks, so a phase that missed the sweep is rejected here.
            final String cancelReason = readerContext.inFlightCancelReason();
            if (cancelReason != null) {
                context.close();
                throw new TaskCancelledException(cancelReason);
            }
        }

        return context;
    }

    public SearchContext createSearchContext(ShardSearchRequest request, TimeValue timeout) throws IOException {
        return createSearchContext(request, timeout, null);
    }

    /**
     * Like {@link #createSearchContext(ShardSearchRequest, TimeValue)}, but the context charges the breaker of
     * {@code part} if given. The context closes {@code part}, also when it fails to open.
     */
    public SearchContext createSearchContext(ShardSearchRequest request, TimeValue timeout, @Nullable QueryScheduler.QueryPart part)
        throws IOException {
        try {
            final IndexService indexService = indicesService.indexServiceSafe(request.shardId().getIndex());
            final IndexShard indexShard = indexService.getShard(request.shardId().getId());
            final Engine.SearcherSupplier reader = indexShard.acquireExternalSearcherSupplier(request.getSplitShardCountSummary());
            final ShardSearchContextId id = new ShardSearchContextId(sessionId, idGenerator.incrementAndGet(), reader.getSearcherId());
            try (ReaderContext readerContext = new ReaderContext(id, indexService, indexShard, reader, -1L, true, 0L)) {
                // Use ResultsType.QUERY so that the created search context can execute queries correctly.
                DefaultSearchContext searchContext = createSearchContext(readerContext, request, timeout, ResultsType.QUERY, breaker(part));
                searchContext.addReleasable(readerContext.markAsUsed(0L));
                searchContext.addReleasable(searchContext.getSearchExecutionContext()::releaseQueryConstructionMemory);
                if (part != null) {
                    searchContext.addReleasable(part);
                }
                return searchContext;
            }
        } catch (Exception e) {
            Releasables.close(part);
            throw e;
        }
    }

    /**
     * Creates a search context on an existing reader context, for example one from {@link #createOrGetReaderContext}. The
     * search context can execute queries and load fields. While it is open, the reader context cannot expire or close
     * its reader. Closing the search context does not free the reader context.
     *
     * @throws SearchContextMissingException if the reader context is already closed
     */
    public SearchContext createSearchContext(ReaderContext readerContext, ShardSearchRequest request, TimeValue timeout)
        throws IOException {
        return createSearchContext(readerContext, request, timeout, null);
    }

    /**
     * Like {@link #createSearchContext(ReaderContext, ShardSearchRequest, TimeValue)}, but the context charges the
     * breaker of {@code part} if given. The context closes {@code part}, also when it fails to open.
     */
    public SearchContext createSearchContext(
        ReaderContext readerContext,
        ShardSearchRequest request,
        TimeValue timeout,
        @Nullable QueryScheduler.QueryPart part
    ) throws IOException {
        final DefaultSearchContext searchContext;
        // pin the reader before the search context acquires a searcher, so a concurrent free cannot close it in between
        final Releasable pin;
        try {
            pin = readerContext.markAsUsed(-1L);
        } catch (Exception e) {
            Releasables.close(part);
            throw e;
        }
        try {
            searchContext = createSearchContext(readerContext, request, timeout, ResultsType.QUERY, breaker(part));
        } catch (Exception e) {
            Releasables.close(pin, part);
            throw e;
        }
        searchContext.addReleasable(pin);
        searchContext.addReleasable(searchContext.getSearchExecutionContext()::releaseQueryConstructionMemory);
        if (part != null) {
            searchContext.addReleasable(part);
        }
        return searchContext;
    }

    private CircuitBreaker breaker(@Nullable QueryScheduler.QueryPart part) {
        return part == null ? circuitBreaker : part.breaker();
    }

    @SuppressWarnings("unchecked")
    private DefaultSearchContext createSearchContext(
        ReaderContext reader,
        ShardSearchRequest request,
        TimeValue timeout,
        ResultsType resultsType,
        CircuitBreaker breaker
    ) throws IOException {
        boolean success = false;
        DefaultSearchContext searchContext = null;
        try {
            SearchShardTarget shardTarget = new SearchShardTarget(
                clusterService.localNode().getId(),
                reader.indexShard().shardId(),
                request.getClusterAlias()
            );
            searchContext = new DefaultSearchContext(
                reader,
                request,
                shardTarget,
                threadPool.relativeTimeInMillisSupplier(),
                timeout,
                fetchPhase,
                lowLevelCancellation,
                searchExecutor,
                resultsType,
                enableQueryPhaseParallelCollection,
                minimumDocsPerSlice,
                memoryAccountingBufferSize,
                breaker,
                this::directoryMetricsDelta
            );
            // we clone the query shard context here just for rewriting otherwise we
            // might end up with incorrect state since we are using now() or script services
            // during rewrite and normalized / evaluate templates etc.
            SearchExecutionContext context = new SearchExecutionContext(searchContext.getSearchExecutionContext());

            Rewriteable.rewrite(request.getRewriteable(), context, true);
            assert context.getQueryConstructionMemoryUsed() == 0 && context.hasQueryConstructionReleasables() == false
                : "rewrite phase should not build queries; found "
                    + context.getQueryConstructionMemoryUsed()
                    + " bytes tracked, releasables registered: "
                    + context.hasQueryConstructionReleasables();

            if (context.getTimeRangeFilterFromMillis() != null) {
                // range queries may get rewritten to match_all or a range with open bounds. Rewriting in that case is the only place
                // where we parse the date and set it to the context. We need to propagate it back from the clone into the original context
                searchContext.getSearchExecutionContext().setTimeRangeFilterFromMillis(context.getTimeRangeFilterFromMillis());
            }

            assert searchContext.getSearchExecutionContext().isCacheable();
            success = true;
        } finally {
            if (success == false) {
                // we handle the case where `IndicesService#indexServiceSafe`or `IndexService#getShard`, or the DefaultSearchContext
                // constructor throws an exception since we would otherwise leak a searcher and this can have severe implications
                // (unable to obtain shard lock exceptions).
                IOUtils.closeWhileHandlingException(searchContext);
            }
        }
        return searchContext;
    }

    private void freeAllContextForIndex(Index index) {
        assert index != null;
        for (ReaderContext ctx : activeReaders.values()) {
            if (index.equals(ctx.indexShard().shardId().getIndex())) {
                freeReaderContext(ctx.id(), "index removed: " + index.getName());
            }
        }
    }

    private void freeAllContextsForShard(ShardId shardId) {
        assert shardId != null;
        for (ReaderContext ctx : activeReaders.values()) {
            if (shardId.equals(ctx.indexShard().shardId())) {
                freeReaderContext(ctx.id(), "shard removed: " + shardId);
            }
        }
    }

    public boolean freeReaderContext(ShardSearchContextId contextId) {
        return freeReaderContext(contextId, "explicit free request");
    }

    /**
     * Marks the reader context for the given {@code contextId} as relocating, so the background
     * Reaper will expire it gracefully once all in-flight {@code markAsUsed} references are
     * released (plus a short grace period). This avoids the race where an immediate
     * {@link #freeReaderContext} call closes underlying resources in the phase-transition gap
     * between search phases when no reference is held.
     *
     * @return {@code true} if a context was found and marked, {@code false} if no active context
     *         exists for the given id (already freed or never created on this node)
     */
    public boolean markContextAsRelocating(ShardSearchContextId contextId) {
        final ReaderContext context = activeReaders.get(contextId);
        if (context == null) {
            return false;
        }
        context.relocate();
        return true;
    }

    /**
     * Renews a point in time reader as a search on it does, and rejects a reader that isn't on {@code shardId} the same way.
     * Scroll readers are left alone, since this doesn't check their owner.
     *
     * @return whether it was renewed, which it isn't if it's gone or relocating
     */
    public boolean renewPointInTimeReader(ShardId shardId, ShardSearchContextId contextId, TimeValue keepAlive) {
        checkKeepAliveLimit(keepAlive.millis());
        if (activeReaders.get(contextId) instanceof PitReaderContext reader) {
            ensureReaderContextMatchesShard(contextId, reader, shardId);
            try (Releasable ignored = reader.markAsUsed(keepAlive.millis())) {
                return reader.isRelocating() == false;
            } catch (SearchContextMissingException e) {
                // freed since the lookup
                return false;
            }
        }
        return false;
    }

    private boolean freeReaderContext(ShardSearchContextId contextId, String reason) {
        try (ReaderContext context = removeReaderContext(contextId, reason)) {
            return context != null;
        }
    }

    public void freeAllScrollContexts() {
        for (ReaderContext readerContext : activeReaders.values()) {
            if (readerContext.scrollContext() != null) {
                freeReaderContext(readerContext.id(), "free all scroll contexts");
            }
        }
    }

    private long getKeepAlive(ShardSearchRequest request) {
        return getKeepAlive(request, defaultKeepAlive, maxKeepAlive);
    }

    private static long getKeepAlive(ShardSearchRequest request, long defaultKeepAlive, long maxKeepAlive) {
        if (request.scroll() != null) {
            return getScrollKeepAlive(request.scroll(), defaultKeepAlive, maxKeepAlive);
        } else if (request.keepAlive() != null) {
            checkKeepAliveLimit(request.keepAlive().millis(), maxKeepAlive);
            return request.keepAlive().getMillis();
        } else {
            return request.readerId() == null ? defaultKeepAlive : -1;
        }
    }

    private long getScrollKeepAlive(TimeValue keepAlive) {
        return getScrollKeepAlive(keepAlive, defaultKeepAlive, maxKeepAlive);
    }

    private static long getScrollKeepAlive(TimeValue keepAlive, long defaultKeepAlive, long maxKeepAlive) {
        if (keepAlive != null) {
            checkKeepAliveLimit(keepAlive.millis(), maxKeepAlive);
            return keepAlive.getMillis();
        }
        return defaultKeepAlive;
    }

    private void checkKeepAliveLimit(long keepAlive) {
        checkKeepAliveLimit(keepAlive, maxKeepAlive);
    }

    private static void checkKeepAliveLimit(long keepAlive, long maxKeepAlive) {
        if (keepAlive > maxKeepAlive) {
            // QuerySnapshots in ES|QL parses this message to learn the cap. Keep them in sync.
            throw new IllegalArgumentException(
                "Keep alive for request ("
                    + TimeValue.timeValueMillis(keepAlive)
                    + ") is too large. "
                    + "It must be less than ("
                    + TimeValue.timeValueMillis(maxKeepAlive)
                    + "). "
                    + "This limit can be set by changing the ["
                    + MAX_KEEPALIVE_SETTING.getKey()
                    + "] cluster level setting."
            );
        }
    }

    /**
     * Wraps a listener to release circuit breaker bytes from a FetchSearchResult after the response is sent.
     * The fetchResultExtractor function extracts the FetchSearchResult from the response type.
     * Visible for testing.
     */
    static <T> ActionListener<T> releaseCircuitBreakerOnResponse(
        ActionListener<T> listener,
        Function<T, FetchSearchResult> fetchResultExtractor
    ) {
        return new ActionListener<>() {
            @Override
            public void onResponse(T response) {
                try {
                    listener.onResponse(response);
                } finally {
                    // Release bytes after the response handler completes, even if it throws.
                    // Exceptions are intentionally allowed to propagate so that wrapFailureListener
                    // can observe them and free the reader context via processFailure.
                    FetchSearchResult fetchResult = fetchResultExtractor.apply(response);
                    if (fetchResult != null) {
                        fetchResult.releaseCircuitBreakerBytes();
                    }
                }
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        };
    }

    private <T> ActionListener<T> wrapFailureListener(ActionListener<T> listener, ReaderContext context, Releasable releasable) {
        return wrapFailureListener(listener, releasable, e -> processFailure(context, e));
    }

    /**
     * Returns a listener that guarantees {@code releasable} is closed and {@code listener}
     * is notified, regardless of whether the operation succeeds or fails.
     *
     * {@code releasable} is closed before the wrapped listener is invoked so that
     * cleanup doesn't run while refcounts are still held.
     *
     * Visible for testing.
     */
    static <T> ActionListener<T> wrapFailureListener(
        ActionListener<T> listener,
        Releasable releasable,
        Consumer<Exception> onFailureCleanup
    ) {
        return new ActionListener<>() {
            @Override
            public void onResponse(T response) {
                Releasables.close(releasable);
                listener.onResponse(response);
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    onFailureCleanup.accept(e);
                } finally {
                    try {
                        Releasables.close(releasable);
                    } finally {
                        listener.onFailure(e);
                    }
                }
            }
        };
    }

    private static boolean isScrollContext(ReaderContext context) {
        return context instanceof LegacyReaderContext && context.singleSession() == false;
    }

    /**
     * Whether the failure is a transient search-thread-pool rejection (queue full) rather than
     * a rejection caused by executor shutdown.
     * Visible for testing.
     */
    static boolean isTransientRejection(Exception exc) {
        Throwable rejected = ExceptionsHelper.unwrap(exc, EsRejectedExecutionException.class);
        return rejected instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown() == false;
    }

    /**
     * Failure handler for scroll continuation ({@link InternalScrollSearchRequest}) query/fetch paths.
     * Keeps the reader context on transient search-thread-pool rejection so the client can retry with
     * the same {@code scroll_id}; otherwise delegates to {@link #processFailure}.
     */
    private void processScrollContinuationFailure(ReaderContext context, Exception exc) {
        if (isTransientRejection(exc)) {
            // Rejection is raised at executor submission, before the task body runs, so
            // ScrollContext.lastEmittedDoc is unchanged and a client retry is safe.
            logger.trace(() -> format("keeping scroll context [%s] after transient rejected execution", context.id()));
            return;
        }
        processFailure(context, exc);
    }

    private void processFailure(ReaderContext context, Exception exc) {
        if (context.singleSession() || isScrollContext(context)) {
            // we release the reader on failure if the request is a normal search or a scroll
            freeReaderContext(context.id(), "search execution failure: " + exc.getClass().getSimpleName());
        }
        try {
            if (Lucene.isCorruptionException(exc)) {
                context.indexShard().failShard("search execution corruption failure", exc);
            }
        } catch (Exception inner) {
            inner.addSuppressed(exc);
            logger.warn("failed to process shard failure to (potentially) send back shard failure on corruption", inner);
        }
    }

    @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
    private void parseSource(DefaultSearchContext context, SearchSourceBuilder source, boolean includeAggregations, BigArrays bigArrays)
        throws IOException {
        // nothing to parse...
        if (source == null) {
            return;
        }
        SearchShardTarget shardTarget = context.shardTarget();
        SearchExecutionContext searchExecutionContext = context.getSearchExecutionContext();
        context.from(source.from());
        context.size(source.size());
        Map<String, InnerHitContextBuilder> innerHitBuilders = new HashMap<>();
        QueryBuilder query = source.query();
        InnerHitsRewriteContext innerHitsRewriteContext = new InnerHitsRewriteContext(
            context.getSearchExecutionContext().getParserConfig(),
            context::getRelativeTimeInMillis
        );
        if (query != null) {
            QueryBuilder rewrittenForInnerHits = Rewriteable.rewrite(query, innerHitsRewriteContext, true);
            if (false == source.skipInnerHits()) {
                InnerHitContextBuilder.extractInnerHits(rewrittenForInnerHits, innerHitBuilders);
            }
            searchExecutionContext.setAliasFilter(context.request().getAliasFilter().getQueryBuilder());
            context.parsedQuery(searchExecutionContext.toQuery(query));
        }
        if (source.postFilter() != null) {
            QueryBuilder rewrittenForInnerHits = Rewriteable.rewrite(source.postFilter(), innerHitsRewriteContext, true);
            if (false == source.skipInnerHits()) {
                InnerHitContextBuilder.extractInnerHits(rewrittenForInnerHits, innerHitBuilders);
            }
            context.parsedPostFilter(searchExecutionContext.toQuery(source.postFilter()));
        }
        if (innerHitBuilders.size() > 0) {
            for (Map.Entry<String, InnerHitContextBuilder> entry : innerHitBuilders.entrySet()) {
                try {
                    entry.getValue().build(context, context.innerHits());
                } catch (IOException e) {
                    throw new SearchException(shardTarget, "failed to build inner_hits", e);
                }
            }
        }
        if (source.sorts() != null) {
            try {
                Optional<SortAndFormats> optionalSort = SortBuilder.buildSort(source.sorts(), context.getSearchExecutionContext());
                if (optionalSort.isPresent()) {
                    context.sort(optionalSort.get());
                }
            } catch (IOException e) {
                throw new SearchException(shardTarget, "failed to create sort elements", e);
            }
        }
        context.trackScores(source.trackScores());
        if (source.trackTotalHitsUpTo() != null) {
            context.trackTotalHitsUpTo(source.trackTotalHitsUpTo());
        }
        if (source.minScore() != null) {
            context.minimumScore(source.minScore());
        }
        if (source.profile()) {
            context.setProfilers(new Profilers(context.searcher()));
        }
        if (source.timeout() != null) {
            context.timeout(source.timeout());
        }
        context.terminateAfter(source.terminateAfter());
        if (source.aggregations() != null && includeAggregations) {
            AggregationContext aggContext = new ProductionAggregationContext(
                indicesService.getAnalysis(),
                context.getSearchExecutionContext(),
                bigArrays,
                clusterService.getClusterSettings(),
                source.aggregations().bytesToPreallocate(),
                /*
                 * The query on the search context right now doesn't include
                 * the filter for nested documents or slicing so we have to
                 * delay reading it until the aggs ask for it.
                 */
                () -> context.rewrittenQuery() == null ? Queries.ALL_DOCS_INSTANCE : context.rewrittenQuery(),
                context.getProfilers() == null ? null : context.getProfilers().getAggregationProfiler(),
                multiBucketConsumerService.getLimit(),
                () -> new SubSearchContext(context).parsedQuery(context.parsedQuery()).fetchFieldsContext(context.fetchFieldsContext()),
                context.bitsetFilterCache(),
                context.indexShard().shardId().hashCode(),
                context::getRelativeTimeInMillis,
                context::isCancelled,
                context::buildFilteredQuery,
                enableRewriteAggsToFilterByFilter,
                source.aggregations().isInSortOrderExecutionRequired()
            );
            context.addAggregationContext(aggContext);
            try {
                final AggregatorFactories factories = source.aggregations().build(aggContext, null);
                context.aggregations(
                    new SearchContextAggregations(factories, () -> aggReduceContextBuilder(context::isCancelled, source.aggregations()))
                );
            } catch (IOException e) {
                throw new AggregationInitializationException("Failed to create aggregators", e);
            } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
                throw new IllegalArgumentException("The aggregations are too deeply nested to build");
            }
        }
        if (source.suggest() != null) {
            try {
                context.suggest(source.suggest().build(searchExecutionContext));
            } catch (IOException e) {
                throw new SearchException(shardTarget, "failed to create SuggestionSearchContext", e);
            }
        }
        if (source.rescores() != null) {
            try {
                for (RescorerBuilder<?> rescore : source.rescores()) {
                    context.addRescore(rescore.buildContext(searchExecutionContext));
                }
            } catch (IOException e) {
                throw new SearchException(shardTarget, "failed to create RescoreSearchContext", e);
            }
        }
        if (source.explain() != null) {
            context.explain(source.explain());
        }
        if (source.fetchSource() != null) {
            context.fetchSourceContext(source.fetchSource());
        }
        if (source.docValueFields() != null) {
            FetchDocValuesContext docValuesContext = new FetchDocValuesContext(
                context.getSearchExecutionContext(),
                source.docValueFields()
            );
            context.docValuesContext(docValuesContext);
        }
        if (source.fetchFields() != null) {
            FetchFieldsContext fetchFieldsContext = new FetchFieldsContext(source.fetchFields());
            context.fetchFieldsContext(fetchFieldsContext);
        }
        if (source.fetchEmbeddingsFields().isEmpty() == false) {
            List<FieldAndFormat> fields = new ArrayList<>();
            for (Map.Entry<String, VectorType> embeddingsField : source.fetchEmbeddingsFields().entrySet()) {
                MappedFieldType fieldType = searchExecutionContext.getFieldType(embeddingsField.getKey());
                if (fieldType == null) {
                    // Unmapped on this shard — skip, consistent with how the `fields` option treats unmapped fields.
                    continue;
                }
                fields.add(fieldType.embeddingsFieldAndFormat(embeddingsField.getValue()));
            }

            if (fields.isEmpty() == false) {
                FetchFieldsContext existingFetchFieldsContext = context.fetchFieldsContext();
                if (existingFetchFieldsContext != null && existingFetchFieldsContext.fields() != null) {
                    fields.addAll(existingFetchFieldsContext.fields());
                }
                context.fetchFieldsContext(new FetchFieldsContext(fields));
            }
        }
        if (source.highlighter() != null) {
            HighlightBuilder highlightBuilder = source.highlighter();
            try {
                context.highlight(highlightBuilder.build(searchExecutionContext));
            } catch (IOException e) {
                throw new SearchException(shardTarget, "failed to create SearchContextHighlighter", e);
            }
        }
        if (source.scriptFields() != null && source.size() != 0) {
            int maxAllowedScriptFields = searchExecutionContext.getIndexSettings().getMaxScriptFields();
            if (source.scriptFields().size() > maxAllowedScriptFields) {
                throw new IllegalArgumentException(
                    "Trying to retrieve too many script_fields. Must be less than or equal to: ["
                        + maxAllowedScriptFields
                        + "] but was ["
                        + source.scriptFields().size()
                        + "]. This limit can be set by changing the ["
                        + IndexSettings.MAX_SCRIPT_FIELDS_SETTING.getKey()
                        + "] index level setting."
                );
            }
            for (org.elasticsearch.search.builder.SearchSourceBuilder.ScriptField field : source.scriptFields()) {
                FieldScript.Factory factory = scriptService.compile(field.script(), FieldScript.CONTEXT);
                SearchLookup lookup = context.getSearchExecutionContext().lookup();
                // TODO delay this construction until the FetchPhase is executed so that we can
                // use the more efficient lookup built there
                FieldScript.LeafFactory searchScript = factory.newFactory(field.script().getParams(), lookup);
                context.scriptFields().add(new ScriptField(field.fieldName(), searchScript, field.ignoreFailure()));
            }
        }
        if (source.ext() != null) {
            for (SearchExtBuilder searchExtBuilder : source.ext()) {
                context.addSearchExt(searchExtBuilder);
            }
        }
        if (source.version() != null) {
            context.version(source.version());
        }

        if (source.seqNoAndPrimaryTerm() != null) {
            context.seqNoAndPrimaryTerm(source.seqNoAndPrimaryTerm());
        }

        if (source.stats() != null) {
            context.groupStats(source.stats());
        }
        if (CollectionUtils.isEmpty(source.searchAfter()) == false) {
            String collapseField = source.collapse() != null ? source.collapse().getField() : null;
            FieldDoc fieldDoc = SearchAfterBuilder.buildFieldDoc(
                context.sort(),
                source.searchAfter(),
                collapseField,
                field -> searchExecutionContext.isFieldMapped(field) == false
            );
            context.searchAfter(fieldDoc);
        }

        if (source.slice() != null) {
            // Slices of indices created prior to SHARD_OBLIVIOUS_SLICING always slice based on shard
            // but this only works if the number of shards doesn't change between slices. Since resharding breaks
            // that assumption, resharding is gated on a SHARD_OBLIVIOUS_SLICING index version, after which
            // we disable shard-based slicing for scrolls. We keep it on for PITs since those are documented
            // to require sharing across slices for consistency*.
            // *Reindex with manual slicing has switched to PITs with separate PITs per slice, but it takes care
            // of disabling the optimization itself in that case.
            if (searchExecutionContext.indexVersionCreated().before(SHARD_OBLIVIOUS_SLICING)) {
                context.sliceBuilder(SliceBuilder.withShardOptimization(source.slice()));
            } else {
                context.sliceBuilder(
                    context.request().scroll() != null ? SliceBuilder.withoutShardOptimization(source.slice()) : source.slice()
                );
            }
        }

        if (source.storedFields() != null) {
            context.storedFieldsContext(source.storedFields());
        }

        if (source.collapse() != null) {
            final CollapseContext collapseContext = source.collapse().build(searchExecutionContext);
            context.collapse(collapseContext);
        }

        if (source.rankBuilder() != null) {
            List<Query> queries = new ArrayList<>();
            for (SubSearchSourceBuilder subSearchSourceBuilder : source.subSearches()) {
                queries.add(subSearchSourceBuilder.toSearchQuery(context.getSearchExecutionContext()));
            }
            context.queryPhaseRankShardContext(source.rankBuilder().buildQueryPhaseShardContext(queries, context.from()));
        }
    }

    /**
     * Shortcut ids to load, we load only "from" and up to "size". The phase controller
     * handles this as well since the result is always size * shards for Q_T_F
     */
    private static int[] shortcutDocIdsToLoad(SearchContext context) {
        final int[] docIdsToLoad;
        int docsOffset = 0;
        final Suggest suggest = context.queryResult().suggest();
        int numSuggestDocs = 0;
        final List<CompletionSuggestion> completionSuggestions;
        if (suggest != null && suggest.hasScoreDocs()) {
            completionSuggestions = suggest.filter(CompletionSuggestion.class);
            for (CompletionSuggestion completionSuggestion : completionSuggestions) {
                numSuggestDocs += completionSuggestion.getOptions().size();
            }
        } else {
            completionSuggestions = Collections.emptyList();
        }
        if (context.request().scroll() != null) {
            TopDocs topDocs = context.queryResult().topDocs().topDocs;
            docIdsToLoad = new int[topDocs.scoreDocs.length + numSuggestDocs];
            for (int i = 0; i < topDocs.scoreDocs.length; i++) {
                docIdsToLoad[docsOffset++] = topDocs.scoreDocs[i].doc;
            }
        } else {
            TopDocs topDocs = context.queryResult().topDocs().topDocs;
            if (topDocs.scoreDocs.length < context.from()) {
                // no more docs...
                docIdsToLoad = new int[numSuggestDocs];
            } else {
                int totalSize = context.from() + context.size();
                docIdsToLoad = new int[Math.min(topDocs.scoreDocs.length - context.from(), context.size()) + numSuggestDocs];
                for (int i = context.from(); i < Math.min(totalSize, topDocs.scoreDocs.length); i++) {
                    docIdsToLoad[docsOffset++] = topDocs.scoreDocs[i].doc;
                }
            }
        }
        for (CompletionSuggestion completionSuggestion : completionSuggestions) {
            for (CompletionSuggestion.Entry.Option option : completionSuggestion.getOptions()) {
                docIdsToLoad[docsOffset++] = option.getDoc().doc;
            }
        }
        return docIdsToLoad;
    }

    private static void processScroll(InternalScrollSearchRequest request, SearchContext context) {
        // process scroll
        context.from(context.from() + context.size());
        context.scrollContext().scroll = request.scroll();
    }

    /**
     * Returns the number of active contexts in this
     * SearchService
     */
    public int getActiveContexts() {
        return this.activeReaders.size();
    }

    public long getActivePITContexts() {
        return this.activeReaders.values().stream().filter(c -> c instanceof PitReaderContext).count();
    }

    public List<PitReaderContext> getActivePITContexts(ShardId shardId) {
        return this.activeReaders.values()
            .stream()
            .filter(c -> c instanceof PitReaderContext)
            .filter(c -> c.indexShard().shardId().equals(shardId))
            .map(c -> (PitReaderContext) c)
            .collect(Collectors.toList());
    }

    /**
     * Returns the number of relocated context mappings in this SearchService
     */
    int getRelocationMapSize() {
        return this.activeReaders.relocationMapSize();
    }

    /**
     * Returns the number of requests whose opened contexts this SearchService tracks, for testing
     */
    int getOpeningRequestCount() {
        return contextsByOpeningRequest.size();
    }

    /**
     * Returns the number of scroll contexts opened on the node
     */
    public int getOpenScrollContexts() {
        return openScrollContexts.get();
    }

    public long getDefaultKeepAliveInMillis() {
        return defaultKeepAlive;
    }

    /**
     * Used to indicate which result object should be instantiated when creating a search context
     */
    protected enum ResultsType {
        DFS {
            @Override
            void addResultsObject(SearchContext context) {
                context.addDfsResult();
            }
        },
        QUERY {
            @Override
            void addResultsObject(SearchContext context) {
                context.addQueryResult();
            }
        },
        RANK_FEATURE {
            @Override
            void addResultsObject(SearchContext context) {
                context.addRankFeatureResult();
            }
        },
        FETCH {
            @Override
            void addResultsObject(SearchContext context) {
                context.addFetchResult();
            }
        },
        /**
         * None is intended for use in testing, when we might not progress all the way to generating results
         */
        NONE {
            @Override
            void addResultsObject(SearchContext context) {
                // this space intentionally left blank
            }
        };

        abstract void addResultsObject(SearchContext context);
    }

    class Reaper extends AbstractRunnable {
        @Override
        protected void doRun() {
            assert Transports.assertNotTransportThread("closing contexts may do IO, e.g. deleting dangling files")
                && ThreadPool.assertNotScheduleThread("closing contexts may do IO, e.g. deleting dangling files");
            for (ReaderContext context : activeReaders.values()) {
                if (context.isExpired()) {
                    freeReaderContext(context.id(), "keep-alive expired");
                }
            }
        }

        @Override
        public void onFailure(Exception e) {
            logger.error("unexpected error when freeing search contexts", e);
            assert false : e;
        }

        @Override
        public void onRejection(Exception e) {
            if (e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown()) {
                logger.debug("rejected execution when freeing search contexts");
            } else {
                onFailure(e);
            }
        }

        @Override
        public boolean isForceExecution() {
            // mustn't reject this task even if the queue is full
            return true;
        }
    }

    public AliasFilter buildAliasFilter(ProjectState state, String index, Set<ResolvedExpression> resolvedExpressions) {
        return indicesService.buildAliasFilter(state, index, resolvedExpressions);
    }

    public void canMatch(CanMatchNodeRequest request, ActionListener<CanMatchNodeResponse> listener) {
        var shardLevelRequests = request.getShardLevelRequests();
        final List<CanMatchNodeResponse.ResponseOrFailure> responses = new ArrayList<>(shardLevelRequests.size());
        Map<String, Object> searchRequestAttributes = null;
        for (var shardLevelRequest : shardLevelRequests) {
            long shardCanMatchStartTimeInNanos = System.nanoTime();
            ShardSearchRequest shardSearchRequest = request.createShardSearchRequest(shardLevelRequest);
            final IndexService indexService = indicesService.indexServiceSafe(shardSearchRequest.shardId().getIndex());
            final IndexShard indexShard = indexService.getShard(shardSearchRequest.shardId().id());
            try {
                // TODO remove the exception handling as it's now in canMatch itself - the failure no longer needs to be serialized
                CanMatchContext canMatchContext = createCanMatchContext(shardSearchRequest);
                CanMatchShardResponse canMatchShardResponse = canMatch(canMatchContext, true);
                responses.add(new CanMatchNodeResponse.ResponseOrFailure(canMatchShardResponse));

                // search metrics leave out system indices
                if (indexService.getMetadata().isSystem() == false) {
                    if (searchRequestAttributes == null) {
                        // Do an initial extraction of the search request attributes which should mostly be the same across shards
                        searchRequestAttributes = SearchRequestAttributesExtractor.extractAttributes(
                            shardSearchRequest,
                            canMatchContext.getTimeRangeFilterFromMillis(),
                            shardSearchRequest.nowInMillis()
                        );
                    } else {
                        // The shards of a node can belong to different indices
                        SearchRequestAttributesExtractor.addTargetAttribute(
                            shardSearchRequest.shardId().getIndexName(),
                            searchRequestAttributes
                        );
                        if (canMatchContext.getTimeRangeFilterFromMillis() != null
                            && searchRequestAttributes.containsKey(TIME_RANGE_FILTER_FROM_ATTRIBUTE) == false) {
                            // Add in the time_range_filter_from attribute if it was missing before due to skipped empty shards
                            SearchRequestAttributesExtractor.addTimeRangeAttribute(
                                canMatchContext.getTimeRangeFilterFromMillis(),
                                shardSearchRequest.nowInMillis(),
                                searchRequestAttributes
                            );
                        }
                    }

                    indexShard.getSearchOperationListener()
                        .onCanMatchPhase(searchRequestAttributes, System.nanoTime() - shardCanMatchStartTimeInNanos);
                }
            } catch (Exception e) {
                responses.add(new CanMatchNodeResponse.ResponseOrFailure(e));
            }
        }
        listener.onResponse(new CanMatchNodeResponse(responses));
    }

    /**
     * This method uses a lightweight searcher without wrapping (i.e., not open a full reader on frozen indices) to rewrite the query
     * to check if the query can match any documents. This method can have false positives while if it returns {@code false} the query
     * won't match any documents on the current shard. Exceptions are handled within the method, and never re-thrown.
     */
    public CanMatchShardResponse canMatch(ShardSearchRequest request) {
        CanMatchContext canMatchContext = createCanMatchContext(request);
        return canMatch(canMatchContext, true);
    }

    CanMatchContext createCanMatchContext(ShardSearchRequest request) {
        return new CanMatchContext(request, indicesService::indexServiceSafe, this::findReaderContext, defaultKeepAlive, maxKeepAlive);
    }

    static class CanMatchContext {
        private final ShardSearchRequest request;
        private final Function<Index, IndexService> indexServiceLookup;
        private final TriFunction<ShardSearchContextId, TransportRequest, ShardId, ReaderContext> findReaderContext;
        private final long defaultKeepAlive;
        private final long maxKeepAlive;

        private IndexService indexService;

        private Long timeRangeFilterFromMillis;

        CanMatchContext(
            ShardSearchRequest request,
            Function<Index, IndexService> indexServiceLookup,
            TriFunction<ShardSearchContextId, TransportRequest, ShardId, ReaderContext> findReaderContext,
            long defaultKeepAlive,
            long maxKeepAlive
        ) {
            this.request = request;
            this.indexServiceLookup = indexServiceLookup;
            this.findReaderContext = findReaderContext;
            this.defaultKeepAlive = defaultKeepAlive;
            this.maxKeepAlive = maxKeepAlive;
        }

        long getKeepAlive() {
            return SearchService.getKeepAlive(request, defaultKeepAlive, maxKeepAlive);
        }

        ReaderContext findReaderContext() {
            return findReaderContext.apply(request.readerId(), request, request.shardId());
        }

        QueryRewriteContext getQueryRewriteContext(IndexService indexService) {
            return indexService.newQueryRewriteContext(request::nowInMillis, request.getRuntimeMappings(), request.getClusterAlias());
        }

        SearchExecutionContext getSearchExecutionContext(Engine.Searcher searcher) {
            return getIndexService().newSearchExecutionContext(
                request.shardId().id(),
                0,
                searcher,
                request::nowInMillis,
                request.getClusterAlias(),
                request.getRuntimeMappings(),
                null,
                null
            );
        }

        IndexShard getShard() {
            return getIndexService().getShard(request.shardId().getId());
        }

        IndexService getIndexService() {
            if (this.indexService == null) {
                this.indexService = indexServiceLookup.apply(request.shardId().getIndex());
            }
            return this.indexService;
        }

        void setTimeRangeFilterFromMillis(Long timeRangeFilterFromMillis) {
            this.timeRangeFilterFromMillis = timeRangeFilterFromMillis;
        }

        Long getTimeRangeFilterFromMillis() {
            return timeRangeFilterFromMillis;
        }
    }

    static CanMatchShardResponse canMatch(CanMatchContext canMatchContext, boolean checkRefreshPending) {
        assert canMatchContext.request.searchType() == SearchType.QUERY_THEN_FETCH
            : "unexpected search type: " + canMatchContext.request.searchType();
        Releasable releasable = null;
        QueryRewriteContext queryRewriteContext = null;
        try {
            IndexService indexService;
            final boolean hasRefreshPending;
            final Engine.Searcher canMatchSearcher;
            if (canMatchContext.request.readerId() != null) {
                hasRefreshPending = false;
                ReaderContext readerContext;
                Engine.Searcher searcher;
                try {
                    readerContext = canMatchContext.findReaderContext();
                    releasable = readerContext.markAsUsed(canMatchContext.getKeepAlive());
                    indexService = readerContext.indexService();
                    queryRewriteContext = canMatchContext.getQueryRewriteContext(indexService);
                    if (queryStillMatchesAfterRewrite(canMatchContext.request, queryRewriteContext) == false) {
                        return new CanMatchShardResponse(false, null);
                    }
                    searcher = readerContext.acquireSearcher(Engine.CAN_MATCH_SEARCH_SOURCE);
                } catch (SearchContextMissingException e) {
                    if (canMatchContext.request.readerId().isRetryable() == false) {
                        return new CanMatchShardResponse(true, null);
                    }
                    queryRewriteContext = canMatchContext.getQueryRewriteContext(canMatchContext.getIndexService());
                    if (queryStillMatchesAfterRewrite(canMatchContext.request, queryRewriteContext) == false) {
                        return new CanMatchShardResponse(false, null);
                    }
                    final Engine.SearcherSupplier searcherSupplier = canMatchContext.getShard()
                        .acquireExternalSearcherSupplier(canMatchContext.request.getSplitShardCountSummary());
                    if (canMatchContext.request.readerId().sameSearcherIdsAs(searcherSupplier.getSearcherId()) == false) {
                        searcherSupplier.close();
                        return new CanMatchShardResponse(true, null);
                    }
                    releasable = searcherSupplier;
                    searcher = searcherSupplier.acquireSearcher(Engine.CAN_MATCH_SEARCH_SOURCE);
                }
                canMatchSearcher = searcher;
            } else {
                queryRewriteContext = canMatchContext.getQueryRewriteContext(canMatchContext.getIndexService());
                if (queryStillMatchesAfterRewrite(canMatchContext.request, queryRewriteContext) == false) {
                    return new CanMatchShardResponse(false, null);
                }
                boolean needsWaitForRefresh = canMatchContext.request.waitForCheckpoint() != UNASSIGNED_SEQ_NO;
                // If this request wait_for_refresh behavior, it is safest to assume a refresh is pending. Theoretically,
                // this can be improved in the future by manually checking that the requested checkpoint has already been refresh.
                // However, this will request modifying the engine to surface that information.
                IndexShard indexShard = canMatchContext.getShard();
                hasRefreshPending = needsWaitForRefresh || (indexShard.hasRefreshPending() && checkRefreshPending);
                canMatchSearcher = indexShard.acquireSearcher(Engine.CAN_MATCH_SEARCH_SOURCE);
            }
            try (canMatchSearcher) {
                SearchExecutionContext context = canMatchContext.getSearchExecutionContext(canMatchSearcher);
                queryRewriteContext = context;
                final boolean canMatch = queryStillMatchesAfterRewrite(canMatchContext.request, context);
                if (canMatch || hasRefreshPending) {
                    FieldSortBuilder sortBuilder = FieldSortBuilder.getPrimaryFieldSortOrNull(canMatchContext.request.source());
                    final MinAndMax<?> minMax = sortBuilder != null ? FieldSortBuilder.getMinMaxOrNull(context, sortBuilder) : null;
                    return new CanMatchShardResponse(true, minMax);
                }
                return new CanMatchShardResponse(false, null);
            }
        } catch (Exception e) {
            return new CanMatchShardResponse(true, null);
        } finally {
            if (queryRewriteContext != null) {
                canMatchContext.setTimeRangeFilterFromMillis(queryRewriteContext.getTimeRangeFilterFromMillis());
            }
            Releasables.close(releasable);
        }
    }

    /**
     * This method tries to rewrite a query without using a {@link SearchExecutionContext}. It takes advantage of the fact that
     * we can skip some shards in the query phase because we have enough information in the index mapping to decide the 'can match'
     * outcome. One such example is a term based query against a constant keyword field. This queries can rewrite themselves to a
     * {@link MatchNoneQueryBuilder}. This allows us to avoid extra work for example making the shard search active and waiting for
     * refreshes.
     */
    @SuppressWarnings("unchecked")
    public static boolean queryStillMatchesAfterRewrite(ShardSearchRequest request, QueryRewriteContext context) throws IOException {
        Rewriteable.rewrite(request.getRewriteable(), context, false);
        if (request.getAliasFilter().getQueryBuilder() instanceof MatchNoneQueryBuilder) {
            return false;
        }
        final var source = request.source();
        return canRewriteToMatchNone(source) == false
            || source.subSearches().stream().anyMatch(sqwb -> sqwb.getQueryBuilder() instanceof MatchNoneQueryBuilder == false);
    }

    /**
     * Returns true iff the given search source builder can be early terminated by rewriting to a match none query. Or in other words
     * if the execution of the search request can be early terminated without executing it. This is for instance not possible if
     * a global aggregation is part of this request or if there is a suggest builder present.
     */
    public static boolean canRewriteToMatchNone(SearchSourceBuilder source) {
        if (source == null || source.suggest() != null) {
            return false;
        }
        if (source.subSearches().isEmpty()
            || source.subSearches().stream().anyMatch(sqwb -> sqwb.getQueryBuilder() instanceof MatchAllQueryBuilder)) {
            return false;
        }
        AggregatorFactories.Builder aggregations = source.aggregations();
        return aggregations == null || aggregations.mustVisitAllDocs() == false;
    }

    @SuppressWarnings("unchecked")
    private void rewriteAndFetchShardRequest(
        IndexShard shard,
        ShardSearchRequest request,
        CancellableTask searchTask,
        ActionListener<ShardSearchRequest> listener
    ) {
        // we also do rewrite on the coordinating node (TransportSearchService) but we also need to do it here.
        // AliasFilters and other things may need to be rewritten on the data node, but not per individual shard.
        // These are uncommon-cases, but we are very efficient doing the rewrite here.
        Rewriteable.rewriteAndFetch(
            request.getRewriteable(),
            indicesService.getDataRewriteContext(request::nowInMillis),
            threadPool.executor(Names.SEARCH),
            request.readerId() == null ? listener.delegateFailureAndWrap((delegate, r) -> {
                // If the shard is already search-ready, skip the gate and the task-cancellation listener
                // wiring entirely.
                if (shard.isReadAllowed()) {
                    shard.ensureShardSearchActive(threadPool.executor(Names.SEARCH), b -> delegate.onResponse(request));
                    return;
                }
                // notifyOnce guards against double-completion: both the task cancellation listener
                // and the waitForSearchReady callback can complete the listener, but only the first wins.
                // The slot handle returned from waitForSearchReady is closed on cancellation so the gate's
                // pending counter is decremented immediately, instead of remaining held until the gate
                // eventually fires on shard ready or close, potentially much later for a slow-recovering shard.
                var l = ActionListener.notifyOnce(delegate);
                @SuppressWarnings("resource")
                Releasable slot = shard.waitForSearchReady(
                    l.delegateFailureAndWrap(
                        (l2, v) -> shard.ensureShardSearchActive(threadPool.executor(Names.SEARCH), b -> l2.onResponse(request))
                    )
                );
                searchTask.addListener(() -> {
                    slot.close();
                    l.onFailure(new TaskCancelledException("task cancelled [" + searchTask.getReasonCancelled() + "]"));
                });
            }) : listener.safeMap(r -> request)
        );
    }

    /**
     * Returns a new {@link QueryRewriteContext} with the given {@code now} provider
     */
    public QueryRewriteContext getRewriteContext(
        LongSupplier nowInMillis,
        TransportVersion minTransportVersion,
        String clusterAlias,
        ResolvedIndices resolvedIndices,
        PointInTimeBuilder pit,
        final Boolean ccsMinimizeRoundTrips
    ) {
        return getRewriteContext(
            nowInMillis,
            minTransportVersion,
            clusterAlias,
            resolvedIndices,
            pit,
            ccsMinimizeRoundTrips,
            false,
            false,
            DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS
        );
    }

    /**
     * Returns a new {@link QueryRewriteContext} with the given {@code now} provider
     */
    public QueryRewriteContext getRewriteContext(
        LongSupplier nowInMillis,
        TransportVersion minTransportVersion,
        String clusterAlias,
        ResolvedIndices resolvedIndices,
        PointInTimeBuilder pit,
        final Boolean ccsMinimizeRoundTrips,
        final boolean isExplain,
        final boolean isProfile,
        final boolean allowPartialSearchResults
    ) {
        return indicesService.getRewriteContext(
            nowInMillis,
            minTransportVersion,
            clusterAlias,
            resolvedIndices,
            pit,
            ccsMinimizeRoundTrips,
            isExplain,
            isProfile,
            allowPartialSearchResults
        );
    }

    public CoordinatorRewriteContextProvider getCoordinatorRewriteContextProvider(LongSupplier nowInMillis) {
        return indicesService.getCoordinatorRewriteContextProvider(nowInMillis);
    }

    public IndicesService getIndicesService() {
        return indicesService;
    }

    /**
     * An executor on {@code delegate} for the coordination work of the query of {@code task}. The time the query waits for it goes to
     * {@code load}, and the shard tasks of the query on this node do not report it again.
     */
    public Executor coordinatorExecutor(Task task, Executor delegate, CoordinatorQueryLoad load) {
        return queryScheduler.executor(new TaskId(clusterService.localNode().getId(), task.getId()), delegate, load, new QueryLoad());
    }

    public CoordinatorSearchLoad coordinatorSearchLoad() {
        return indicesService.coordinatorSearchLoad();
    }

    /**
     * Charges the time of tasks equally to those of {@code shardIds} on this node.
     */
    public TaskLoadAttribution.Target searchLoad(List<ShardId> shardIds) {
        return indicesService.searchLoad(shardIds);
    }

    /**
     * Charges the time of tasks to those of {@code shardIds} on this node by how much their {@code total} grew since the previous
     * task, see {@link IndicesService#searchLoad(List, ToLongFunction)}.
     */
    public TaskLoadAttribution.Target searchLoad(List<ShardId> shardIds, ToLongFunction<ShardId> total) {
        return indicesService.searchLoad(shardIds, total);
    }

    /**
     * Returns a builder for {@link AggregationReduceContext}.
     */
    public AggregationReduceContext.Builder aggReduceContextBuilder(Supplier<Boolean> isCanceled, AggregatorFactories.Builder aggs) {
        return new AggregationReduceContext.Builder() {
            @Override
            public AggregationReduceContext forPartialReduction(@Nullable Collection<SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForPartial(
                    bigArrays,
                    scriptService,
                    isCanceled,
                    aggs,
                    multiBucketConsumerService.createForPartial(),
                    topHitsToRelease
                );
            }

            @Override
            public AggregationReduceContext forFinalReduction(@Nullable Collection<SearchHits> topHitsToRelease) {
                return new AggregationReduceContext.ForFinal(
                    bigArrays,
                    scriptService,
                    isCanceled,
                    aggs,
                    multiBucketConsumerService.createForFinal(),
                    topHitsToRelease
                );
            }
        };
    }

    /**
     * Opens a part of the query that {@code task} runs for. It closes at the latest when {@code task} is removed.
     */
    public QueryScheduler.QueryPart queryPart(Task task) {
        return queryScheduler.part(queryId(task), task.getId());
    }

    /**
     * Opens a part of the query {@code queryId}. It closes at the latest when {@code owner} is removed.
     */
    public QueryScheduler.QueryPart queryPart(TaskId queryId, Task owner) {
        return queryScheduler.part(queryId, owner.getId());
    }

    /**
     * Opens the coordination part of the query that {@code task} coordinates. Coordinating actions open it at the
     * start of the request, so the query is tracked through rewrite and can-match. It closes when the action
     * listener completes, and at the latest when {@code task} is removed.
     * <p>
     * A query with no tracked ancestor on this node is rejected when this node already coordinates
     * {@link #MAX_IN_FLIGHT_QUERIES}, or when memory charged through the query circuit breakers already holds
     * {@link #MAX_IN_FLIGHT_QUERY_MEMORY} of the heap available to this node. Both default to no limit. A query under a
     * tracked ancestor skips that check and is still counted, so the count can pass the limit.
     */
    public QueryScheduler.QueryPart coordinate(Task task) {
        String localNodeId = clusterService.localNode().getId();
        TaskId queryId = new TaskId(localNodeId, task.getId());
        if (hasTrackedLocalAncestor(task)) {
            return queryScheduler.coordinate(queryId, task.getId());
        }
        return queryScheduler.admit(queryId, task);
    }

    /**
     * Whether a local ancestor of {@code task} is already a query tracked on this node. Ancestors coordinated on
     * another node do not count: their searches are new queries here.
     */
    private boolean hasTrackedLocalAncestor(Task task) {
        String localNodeId = clusterService.localNode().getId();
        TaskId parentId = task.getParentTaskId();
        Set<Long> seen = new HashSet<>();
        while (parentId.isSet() && localNodeId.equals(parentId.getNodeId()) && seen.add(parentId.getId())) {
            if (queryScheduler.tracks(new TaskId(localNodeId, parentId.getId()))) {
                return true;
            }
            Task parent = taskManager.getTask(parentId.getId());
            if (parent == null) {
                return false;
            }
            parentId = parent.getParentTaskId();
        }
        return false;
    }

    /**
     * The {@link QueryScheduler} of this node.
     */
    public QueryScheduler queryScheduler() {
        return queryScheduler;
    }
}
