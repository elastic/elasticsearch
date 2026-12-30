/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.metadata.ViewMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockFactoryBuilder;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.read.FetchDocsSourceOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperatorStatus;
import org.elasticsearch.compute.operator.AbstractPageMappingOperator;
import org.elasticsearch.compute.operator.AbstractPageMappingToIteratorOperator;
import org.elasticsearch.compute.operator.AggregationOperator;
import org.elasticsearch.compute.operator.AsyncOperator;
import org.elasticsearch.compute.operator.ComputeExecutor;
import org.elasticsearch.compute.operator.DriverStatus;
import org.elasticsearch.compute.operator.EvalOperator;
import org.elasticsearch.compute.operator.GroupedLimitOperator;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.LimitOperator;
import org.elasticsearch.compute.operator.MMROperator;
import org.elasticsearch.compute.operator.MetricsInfoOperator;
import org.elasticsearch.compute.operator.MvExpandOperator;
import org.elasticsearch.compute.operator.ParallelHashAggregationOperator;
import org.elasticsearch.compute.operator.SampleOperator;
import org.elasticsearch.compute.operator.TsInfoOperator;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkOperator;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceOperator;
import org.elasticsearch.compute.operator.fuse.LinearScoreEvalOperator;
import org.elasticsearch.compute.operator.lookup.EnrichQuerySourceOperator;
import org.elasticsearch.compute.operator.lookup.LookupQueryOperator;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperatorStatus;
import org.elasticsearch.compute.operator.topn.TopNOperatorStatus;
import org.elasticsearch.compute.spill.QueryScopeRegistry;
import org.elasticsearch.compute.spill.spi.SpillStore;
import org.elasticsearch.compute.spill.spi.SpillStoreProvider;
import org.elasticsearch.compute.spill.spi.SpillStoreServices;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.node.PluginComponentBinding;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.plugins.ShutdownAwarePlugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.plugins.spi.SPIClassIterator;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.action.XPackInfoFeatureAction;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureAction;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamInternalQueryAction;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.encryption.spi.EncryptionServiceRegistry;
import org.elasticsearch.xpack.esql.EsqlInfoTransportAction;
import org.elasticsearch.xpack.esql.EsqlUsageTransportAction;
import org.elasticsearch.xpack.esql.action.EsqlAsyncGetResultAction;
import org.elasticsearch.xpack.esql.action.EsqlAsyncStopAction;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlGetQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlIntoDestinationAction;
import org.elasticsearch.xpack.esql.action.EsqlIntoReplaceDestinationAction;
import org.elasticsearch.xpack.esql.action.EsqlListQueriesAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequestBuilder;
import org.elasticsearch.xpack.esql.action.EsqlResolveDatasetAction;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsAction;
import org.elasticsearch.xpack.esql.action.EsqlResolveViewAction;
import org.elasticsearch.xpack.esql.action.EsqlSearchShardsAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamDeleteAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamGetResultAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.PreparedEsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.RestEsqlAsyncQueryAction;
import org.elasticsearch.xpack.esql.action.RestEsqlDeleteAsyncResultAction;
import org.elasticsearch.xpack.esql.action.RestEsqlDeleteStreamResultAction;
import org.elasticsearch.xpack.esql.action.RestEsqlGetAsyncResultAction;
import org.elasticsearch.xpack.esql.action.RestEsqlGetStreamResultAction;
import org.elasticsearch.xpack.esql.action.RestEsqlListQueriesAction;
import org.elasticsearch.xpack.esql.action.RestEsqlQueryAction;
import org.elasticsearch.xpack.esql.action.RestEsqlStopAsyncAction;
import org.elasticsearch.xpack.esql.action.RestEsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.analysis.AnalyzerSettings;
import org.elasticsearch.xpack.esql.analysis.PlanCheckerProvider;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.async.AsyncTaskManagementService;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.DataSourceCapabilities;
import org.elasticsearch.xpack.esql.datasources.DataSourceCredentials;
import org.elasticsearch.xpack.esql.datasources.DataSourceInventoryCounters;
import org.elasticsearch.xpack.esql.datasources.DataSourceInventoryMetrics;
import org.elasticsearch.xpack.esql.datasources.DataSourceModule;
import org.elasticsearch.xpack.esql.datasources.DatasetListingService;
import org.elasticsearch.xpack.esql.datasources.DatasetWarmingService;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.FederationLicense;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.LocalFileAccess;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.RecentUseHintStore;
import org.elasticsearch.xpack.esql.datasources.dataset.CloseDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.DatasetService;
import org.elasticsearch.xpack.esql.datasources.dataset.DeleteDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.GetDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.OpenDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.RestCloseDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.RestDeleteDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.RestGetDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.RestOpenDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.RestPutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.TransportCloseDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.TransportDeleteDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.TransportGetDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.TransportOpenDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.TransportPutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.datasource.CloseDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.DataSourceService;
import org.elasticsearch.xpack.esql.datasources.datasource.DeleteDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.GetDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.OpenDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.PutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.RestCloseDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.RestDeleteDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.RestGetDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.RestOpenDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.RestPutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.RestTestDataSourceConnectionAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TestDataSourceConnectionAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TestDataSourceNodeAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TransportCloseDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TransportDeleteDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TransportGetDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TransportOpenDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TransportPutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TransportTestDataSourceConnectionAction;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.enrich.EnrichLookupOperator;
import org.elasticsearch.xpack.esql.enrich.EnrichLookupService;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexOperator;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexService;
import org.elasticsearch.xpack.esql.enrich.StreamingLookupFromIndexOperator;
import org.elasticsearch.xpack.esql.eql.EqlSourceOperatorStatus;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.expression.ExpressionWritables;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionRegistry;
import org.elasticsearch.xpack.esql.fetch.FetchOperator;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.io.stream.ExpressionQueryBuilder;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamWrapperQueryBuilder;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.plan.PlanWritables;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;
import org.elasticsearch.xpack.esql.querydsl.query.TsidPrefixRangeQueryBuilder;
import org.elasticsearch.xpack.esql.querydsl.query.TsidSampleQueryBuilder;
import org.elasticsearch.xpack.esql.querylog.EsqlQueryLog;
import org.elasticsearch.xpack.esql.session.EsqlLicenseChecker;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.elasticsearch.xpack.esql.spill.SpillScopes;
import org.elasticsearch.xpack.esql.spill.SpillSettings;
import org.elasticsearch.xpack.esql.spill.SpillStats;
import org.elasticsearch.xpack.esql.spill.SpillStores;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.ShardRefresher;
import org.elasticsearch.xpack.esql.streaming.StreamWriteNotifier;
import org.elasticsearch.xpack.esql.streaming.StreamingPageOperator;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;
import org.elasticsearch.xpack.esql.timeseries.TransportTsidPrefixHistogramAction;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.GetViewAction;
import org.elasticsearch.xpack.esql.view.MlAnomaliesView;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.elasticsearch.xpack.esql.view.RestDeleteViewAction;
import org.elasticsearch.xpack.esql.view.RestGetViewAction;
import org.elasticsearch.xpack.esql.view.RestPutViewAction;
import org.elasticsearch.xpack.esql.view.TransportDeleteViewAction;
import org.elasticsearch.xpack.esql.view.TransportGetViewAction;
import org.elasticsearch.xpack.esql.view.TransportPutViewAction;
import org.elasticsearch.xpack.esql.view.TransportValidateViewAction;
import org.elasticsearch.xpack.esql.view.ValidateViewAction;
import org.elasticsearch.xpack.esql.view.ViewResolver;
import org.elasticsearch.xpack.esql.view.ViewService;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class EsqlPlugin extends Plugin implements ActionPlugin, ExtensiblePlugin, SearchPlugin, ShutdownAwarePlugin, SystemIndexPlugin {

    private static final Logger logger = LogManager.getLogger(EsqlPlugin.class);

    public static final String ESQL_WORKER_THREAD_POOL_NAME = "esql_worker";

    /**
     * EWMA alpha for the {@code esql_worker} pool's per-task execution-time tracking.
     */
    static final double ESQL_WORKER_EXECUTION_TIME_EWMA_ALPHA = 0.1;

    /**
     * Name of the dedicated thread pool backing all external blob-store access: metadata discovery (glob expansion,
     * footer reads, and schema reconciliation performed by
     * {@link org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver}) as well as the blocking data reads and
     * the streaming parse pipeline (segmentator + parser tasks of
     * {@link org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator}) routed through
     * {@code OperatorFactoryRegistry#fileReadExecutor}.
     * <p>
     * This is a separate pool from {@link #computePool()} on purpose. These tasks block their thread on network I/O
     * (a sequential decompressed stream read pulls compressed bytes from the object store) and on the parser's bounded
     * hand-off queues; the compute {@code Driver} that consumes the parsed pages runs on {@link #computePool()}. If the
     * two shared a fixed pool, the segmentator plus {@code external_parsing_parallelism} parser tasks would occupy every slot
     * and starve their own consumer, deadlocking the query (observed as a stalled heap-attack external query). Keeping
     * them apart also prevents a single heavy external query from starving compute. In-flight cloud API calls are still
     * bounded by the per-scheme permit semaphore in {@code StorageProviderRegistry}; the permits and this pool solve
     * different problems — concurrency fairness/back-pressure versus thread isolation.
     * <p>
     * Must never resolve to {@link ThreadPool.Names#SEARCH} or {@link ThreadPool.Names#GENERIC}: a single heavy
     * external query would otherwise starve regular searches or the rest of the node.
     */
    public static String externalBlobStorePool() {
        return EXTERNAL_IO_THREAD_POOL_NAME;
    }

    /**
     * Name of the thread pool backing ES|QL compute — driver execution and the parallel worker fan-out. Returns the
     * {@code esql_worker} pool. Distinct from {@link #externalBlobStorePool()} so the blocking external I/O and parse
     * pipeline cannot starve the compute drivers that consume its output (and vice versa).
     */
    public static String computePool() {
        return ESQL_WORKER_THREAD_POOL_NAME;
    }

    /**
     * Name of the dedicated scaling pool for blocking external blob-store I/O and the streaming parse pipeline. Sized
     * {@code 0..}{@link org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings#externalIoThreads(Settings)}
     * — tracking the same heap- and CPU-scaled knob (memory-capped, ceiling 100, or a
     * {@code esql.external.max_concurrent_requests} override still clipped by the memory term)
     * that sizes the permit semaphore and the S3/Azure SDK connection pools, so the pool cannot
     * diverge from the concurrency the reads are permitted. Scales from 0 so idle nodes pay nothing.
     * See {@link #externalBlobStorePool()} for why this is separate from {@code esql_worker}.
     */
    public static final String EXTERNAL_IO_THREAD_POOL_NAME = "esql_external_io";

    /**
     * The pool a spilling operator's run writers serialize on; a task there may wait for an append's completion, which
     * is why it is not the I/O pool that completes it. Exists only behind the {@code esql_spill} feature flag.
     */
    public static final String ESQL_SPILL_CODEC_THREAD_POOL_NAME = "esql_spill_codec";

    /**
     * The pool every filesystem operation of the spill store runs on, with a bounded queue so that rejection is a
     * reachable path. Exists only behind the {@code esql_spill} feature flag.
     */
    public static final String ESQL_SPILL_IO_THREAD_POOL_NAME = "esql_spill_io";

    public static final Setting<Integer> ESQL_WORKER_THREAD_POOL_SIZE = Setting.intSetting(
        "esql.worker.thread_pool_size",
        -1,
        -1,
        Setting.Property.NodeScope
    );

    public static final Setting<Boolean> QUERY_ALLOW_PARTIAL_RESULTS = Setting.boolSetting(
        "esql.query.allow_partial_results",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Bounds how long a sender waits for newer routing after every currently eligible copy has failed as unavailable.
     * Zero turns the wait off. A shard whose copies have all failed is then resolved again at once on the current routing: untried
     * copies first, relocation targets included, then the active copies, leaving out a node that could not be reached for the shard.
     */
    public static final Setting<TimeValue> SHARD_ROUTING_WAIT_TIMEOUT = Setting.timeSetting(
        "esql.query.shard_routing_wait_timeout",
        TimeValue.timeValueSeconds(30),
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Whether a node that shuts down gracefully stops admitting the exchanges of new shard-bound data node work once its shards can be
     * served elsewhere, and of new work over external splits, and waits for those it admitted, as well as for the cross-cluster
     * exchanges it admitted before then, see {@link #startDrainOnShutdown()}.
     * Read when the drain starts; changing it later has no effect on a drain in progress. Set to false, the node refuses nothing and
     * does not drain: it only waits for its awaited tasks. An escape hatch for operators.
     */
    public static final Setting<Boolean> SHUTDOWN_ADMISSION_GATE_ENABLED = Setting.boolSetting(
        "esql.shutdown.admission_gate.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.OperatorDynamic
    );

    /**
     * Controls whether LOOKUP JOIN uses the streaming lookup operator, which streams pages to the
     * lookup node instead of performing a request per input page. Acts as an escape hatch to fall
     * back to the non-streaming operator; even when enabled, streaming is only used if all target
     * nodes support the streaming protocol.
     */
    public static final Setting<Boolean> LOOKUP_JOIN_STREAMING = Setting.boolSetting(
        "esql.query.lookup_join_streaming",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Kill switch for the {@code flattened} data type in ES|QL. When {@code false}, {@code flattened} fields resolve as {@code unsupported}
     * during index resolution (the exact pre-flattened-support behavior: {@code FROM} still works and the column is
     * returned as {@code unsupported}, but any explicit use errors). Because {@code field_extract} only operates on
     * {@code flattened} fields, disabling the type also disables that function transitively.
     */
    public static final Setting<Boolean> FLATTENED_ENABLED = Setting.boolSetting(
        "esql.query.flattened.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Whether a name under a {@code flattened} field is a field: the key of that name.
     */
    public static final FeatureFlag FLATTENED_KEYS_FEATURE_FLAG = new FeatureFlag("esql_flattened_subfields");

    /**
     * Whether nested fields can be queried: the {@code NESTED_EXPAND} command and the {@code NESTED_ANY} function.
     */
    public static final FeatureFlag NESTED_FEATURE_FLAG = new FeatureFlag("esql_nested");

    public static final Setting<TimeValue> ESQL_QUERYLOG_THRESHOLD_WARN_SETTING = Setting.timeSetting(
        "esql.querylog.threshold.warn",
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(Integer.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<TimeValue> ESQL_QUERYLOG_THRESHOLD_INFO_SETTING = Setting.timeSetting(
        "esql.querylog.threshold.info",
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(Integer.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<TimeValue> ESQL_QUERYLOG_THRESHOLD_DEBUG_SETTING = Setting.timeSetting(
        "esql.querylog.threshold.debug",
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(Integer.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<TimeValue> ESQL_QUERYLOG_THRESHOLD_TRACE_SETTING = Setting.timeSetting(
        "esql.querylog.threshold.trace",
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(-1),
        TimeValue.timeValueMillis(Integer.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Boolean> ESQL_QUERYLOG_INCLUDE_USER_SETTING = Setting.boolSetting(
        "esql.querylog.include.user",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Maximum time (in milliseconds) that a GROK matcher is allowed to run before being interrupted.
     * Limits how long a GROK matcher can run to protect against expensive regex patterns. Read directly
     * from each node's own {@link org.elasticsearch.common.settings.ClusterSettings} wherever the matcher
     * is built for execution (see {@code LocalExecutionPlanner#planGrok}) rather than being carried in the
     * ES|QL {@code Configuration} wire format, since every node can resolve this node-scoped setting on
     * its own — including live updates, since it is also dynamic.
     */
    public static final Setting<TimeValue> GROK_WATCHDOG_MAX_EXECUTION_TIME = Setting.timeSetting(
        "esql.grok.watchdog.max_execution_time",
        TimeValue.timeValueMillis(1000),
        TimeValue.timeValueMillis(0),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Tuning parameter for deciding when to use the "merge" stored field loader.
     * Think of it as "how similar to a sequential block of documents do I have to
     * be before I'll use the merge reader?" So a value of {@code 1} means I have to
     * be <strong>exactly</strong> a sequential block, like {@code 0, 1, 2, 3, .. 1299, 1300}.
     * A value of {@code .2} means we'll use the sequential reader even if we only
     * need one in ten documents.
     * <p>
     *     The default value of this was experimentally derived using a
     *     <a href="https://gist.github.com/nik9000/ac6857de10745aad210b6397915ff846">script</a>.
     *     And a little paranoia. A lower default value was looking good locally, but
     *     I'm concerned about the implications of effectively using this all the time.
     * </p>
     */
    public static final Setting<Double> STORED_FIELDS_SEQUENTIAL_PROPORTION = Setting.doubleSetting(
        "index.esql.stored_fields_sequential_proportion",
        0.20,
        0,
        1,
        Setting.Property.IndexScope,
        Setting.Property.Dynamic
    );

    private final List<PlanCheckerProvider> extraCheckerProviders = new ArrayList<>();
    private final List<DataSourcePlugin> dataSourcePlugins = new ArrayList<>();
    private final List<QueryMetricsListener> metricsCollectors = new ArrayList<>();

    private final SetOnce<EsqlCapabilities> capabilities = new SetOnce<>();
    private final SetOnce<BooleanSupplier> batchIndexingSupported = new SetOnce<>();
    private final SetOnce<EscfBulkService> escfBulkService = new SetOnce<>();
    private final SetOnce<CircuitBreaker> storedStreamBreaker = new SetOnce<>();
    private final SetOnce<ClusterService> clusterService = new SetOnce<>();
    private final SetOnce<StreamMetrics> streamMetrics = new SetOnce<>();
    private final SetOnce<StreamWriteNotifier> streamWriteNotifier = new SetOnce<>();
    private final SetOnce<ShardRefresher> streamShardRefresher = new SetOnce<>();
    /** Set by {@link #createComponents}; closes its admission in {@link #startDrainOnShutdown()}. */
    private final SetOnce<ExchangeService> exchangeService = new SetOnce<>();
    /** Set by {@link #createComponents}; records the duration of the drain in {@link #startDrainOnShutdown()}. */
    private final SetOnce<ShutdownAdmissionMetrics> shutdownAdmissionMetrics = new SetOnce<>();
    /** The listener the first {@link #startDrainOnShutdown()} that closed admission returned, returned again by any later call. */
    private SubscribableListener<Void> drain; // guarded by this
    /** The current value of {@link #SHUTDOWN_ADMISSION_GATE_ENABLED}, read by {@link #startDrainOnShutdown()}. */
    private volatile boolean shutdownAdmissionGateEnabled = true;

    /** Closed by {@link #close()} on node shutdown to release S3/Azure workload-identity resources. */
    private volatile DataSourceModule dataSourceModule;

    private final List<SpillStoreProvider> spillStoreProviders = new ArrayList<>();

    /** The spill backend, created with the components and shut down by {@link #close()}; null without the flag or a provider. */
    private volatile SpillStore spillStore;

    /** Names of credential (secret) settings across all registered data source providers, for audit-log filtering. */
    private volatile Set<String> dataSourceSecretSettingNames = Set.of();

    @Override
    public void close() throws IOException {
        SpillStores.shutdown(spillStore, TimeValue.timeValueSeconds(10));
        IOUtils.close(dataSourceModule);
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        Settings settings = services.clusterService().getSettings();
        BigArrays bigArrays = services.indicesService().getBigArrays().withCircuitBreaking();
        this.escfBulkService.set(
            new EscfBulkService(
                services.indexingPressure(),
                services.threadPool().generic(),
                services.bigArrays().bytesRefRecycler(),
                services.threadPool().info(ThreadPool.Names.WRITE).getMax()
            )
        );
        this.storedStreamBreaker.set(services.bigArrays().breakerService().getBreaker(CircuitBreaker.REQUEST));
        this.clusterService.set(services.clusterService());
        StreamWriteNotifier writeNotifier = new StreamWriteNotifier(services.threadPool());
        ShardRefresher shardRefresher = new ShardRefresher(
            services.threadPool(),
            shardId -> services.indicesService().indexServiceSafe(shardId.getIndex()).getShard(shardId.id()).refresh("esql_stream_results")
        );
        this.streamWriteNotifier.set(writeNotifier);
        this.streamShardRefresher.set(shardRefresher);
        // Streaming is unreleased: where its route is not registered, nothing could record these, so they are not registered either.
        this.streamMetrics.set(
            RestEsqlStreamQueryAction.ENABLED ? new StreamMetrics(services.telemetryProvider().getMeterRegistry()) : StreamMetrics.NOOP
        );
        BatchIndexingEnabled batchIndexingEnabled = new BatchIndexingEnabled(services.clusterService().getClusterSettings());
        this.batchIndexingSupported.set(() -> ShardBatchIndexer.isBatchIndexingSupported(batchIndexingEnabled, services.clusterService()));
        var blockFactoryProvider = blockFactoryProvider(
            BlockFactory.builder(bigArrays)
                .maxPrimitiveArraySize(
                    settings.getAsBytesSize(
                        BlockFactory.MAX_BLOCK_PRIMITIVE_ARRAY_SIZE_SETTING,
                        BlockFactory.DEFAULT_MAX_BLOCK_PRIMITIVE_ARRAY_SIZE
                    )
                )
                .bytesRefRamOverestimateThreshold(PlannerSettings.BYTES_REF_RAM_OVERESTIMATE_THRESHOLD.get(settings))
                .bytesRefRamOverestimateFactor(PlannerSettings.BYTES_REF_RAM_OVERESTIMATE_FACTOR.get(settings))
        );
        setupSharedSecrets();
        List<BiConsumer<LogicalPlan, Failures>> extraCheckers = extraCheckerProviders.stream()
            .flatMap(p -> p.checkers(services.projectResolver(), services.clusterService()).stream())
            .toList();

        // Report the effective federation state at startup rather than lazily on the first federation operation. Logging
        // is all this call does: an invalid value for the operator property is rejected when Federation#REGISTERED is
        // initialized, which getSettings() has already triggered by reading FEDERATION_ENABLED off the class.
        Federation.logEffectiveState(services.clusterService().getSettings());

        // Discover DataSourcePlugin implementations via SPI (META-INF/services)
        // This discovers built-in plugins from this plugin's classloader
        List<DataSourcePlugin> allDataSourcePlugins = new ArrayList<>(dataSourcePlugins);
        SPIClassIterator<DataSourcePlugin> spiIterator = SPIClassIterator.get(DataSourcePlugin.class, getClass().getClassLoader());
        while (spiIterator.hasNext()) {
            Class<? extends DataSourcePlugin> pluginClass = spiIterator.next();
            try {
                allDataSourcePlugins.add(pluginClass.getConstructor().newInstance());
            } catch (Exception e) {
                throw new IllegalStateException("Failed to instantiate DataSourcePlugin: " + pluginClass.getName(), e);
            }
        }

        // Build capabilities from plugin declarations (cheap -- no I/O, no heavy deps)
        DataSourceCapabilities dataSourceCapabilities = DataSourceCapabilities.build(allDataSourcePlugins);

        EncryptionService encryptionService = EncryptionServiceRegistry.getEncryptionService();
        DataSourceCredentials dataSourceCredentials = new DataSourceCredentials(encryptionService);

        boolean isStateless = DiscoveryNode.isStateless(settings);
        // The external source settings are registered only while the federation feature is registered (see
        // Federation#settings), so an unregistered node has neither a configured value to start from nor an update
        // consumer to attach: ClusterSettings rejects a consumer for a setting it does not know. The credential gates
        // below are therefore off outright rather than resolved from settings, which states the invariant here instead
        // of resting on startup validation having already rejected the keys.
        boolean federationRegistered = Federation.isRegistered();

        // Read through MANAGED_IDENTITY_ENABLED, which falls back to the deprecated workload_identity key, so a
        // pre-rename operator config is still honored. Its update consumer fires on changes to either key because the
        // setting's raw value resolves the fallback.
        AtomicBoolean managedIdentityEnabled = new AtomicBoolean(
            federationRegistered && isStateless == false && ExternalSourceSettings.MANAGED_IDENTITY_ENABLED.get(settings)
        );
        // Disabled by default; while the feature is registered an operator can enable it dynamically.
        AtomicBoolean federatedIdentityEnabled = new AtomicBoolean(
            federationRegistered && ExternalSourceSettings.FEDERATED_IDENTITY_ENABLED.get(settings)
        );
        if (federationRegistered) {
            services.clusterService()
                .getClusterSettings()
                .addSettingsUpdateConsumer(
                    ExternalSourceSettings.MANAGED_IDENTITY_ENABLED,
                    v -> managedIdentityEnabled.set(isStateless == false && v)
                );
            services.clusterService()
                .getClusterSettings()
                .addSettingsUpdateConsumer(ExternalSourceSettings.FEDERATED_IDENTITY_ENABLED, federatedIdentityEnabled::set);
        }

        // Local-disk gate: parsed once at startup (NodeScope setting — no update consumer needed).
        LocalFileAccess localFileAccess = LocalFileAccess.create(settings);

        // Kill switch for the flattened data type. The IndexResolver is a node-level singleton, so the dynamic
        // setting is tracked here in an AtomicBoolean and read (at field-caps resolution time) through a supplier.
        AtomicBoolean flattenedDataTypeEnabled = new AtomicBoolean(FLATTENED_ENABLED.get(settings));
        services.clusterService().getClusterSettings().addSettingsUpdateConsumer(FLATTENED_ENABLED, flattenedDataTypeEnabled::set);

        // An operator default this node cannot use is ignored at resolution and the built-in default applies, so
        // without this warning the operator would see their configuration silently not take effect.
        QuerySettings.watchClusterDefaults(
            services.clusterService().getClusterSettings(),
            () -> EsqlLicenseChecker.isQueryApproximationAllowedWithoutTracking(getLicenseState())
        );

        // A license lapse silently stops a cluster-wide approximation default from applying. No setting changes, so
        // the consumer above never fires; this listener is the only place the operator can learn of it.
        QuerySettings.watchApproximationLicense(
            getLicenseState(),
            () -> EsqlLicenseChecker.isQueryApproximationAllowedWithoutTracking(getLicenseState()),
            () -> services.clusterService().state().metadata().settings(),
            services.clusterService().getSettings()
        );

        ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
        AtomicInteger maxDiscoveredFiles = new AtomicInteger();
        AtomicInteger maxGlobExpansion = new AtomicInteger();
        AtomicInteger maxListedObjects = new AtomicInteger();
        AtomicInteger maxDirectoryListings = new AtomicInteger();
        AtomicBoolean keyRangeSplitEnabled = new AtomicBoolean();
        var clusterSettings = services.clusterService().getClusterSettings();
        // initializeAndWatchIfRegistered seeds from node settings when federation is unregistered (the keys
        // are not in ClusterSettings then) and watches cluster state when they are. Resolution and split discovery
        // read these at expand time; clusterService.getSettings() is the yml snapshot and would ignore persistent
        // updates.
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_DISCOVERED_FILES, maxDiscoveredFiles::set);
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_GLOB_EXPANSION, maxGlobExpansion::set);
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_LISTED_OBJECTS, maxListedObjects::set);
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_DIRECTORY_LISTINGS, maxDirectoryListings::set);
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED, keyRangeSplitEnabled::set);
        clusterSettings.initializeAndWatch(SHUTDOWN_ADMISSION_GATE_ENABLED, enabled -> shutdownAdmissionGateEnabled = enabled);
        if (federationRegistered) {
            clusterSettings.addSettingsUpdateConsumer(ExternalSourceCacheSettings.CACHE_ENABLED, cacheService::setEnabled);
        }
        // Built before the module because split discovery lists too: a query whose schema came from a prefix of the
        // dataset lists the rest there, and must do so on the same caps and through the same cache as resolution.
        // That is what orders this block: the caps above feed this, this feeds the module, and the setting watches
        // that configure the module's own registry come after it.
        DatasetListingService listingService = new DatasetListingService(
            settings,
            cacheService,
            maxDiscoveredFiles::get,
            maxGlobExpansion::get,
            maxListedObjects::get,
            maxDirectoryListings::get,
            keyRangeSplitEnabled::get
        );

        // Create DataSourceModule with all discovered plugins.
        // The GENERIC executor backs SPI coordination, decompression, and async-I/O plugin callbacks
        // (e.g. the HTTP client) — NOT object-store GETs. File-read and Phase-2 split discovery
        // (footer/probe) run on esql_external_io: SEARCH and GENERIC must not issue those GETs, and
        // esql_external_io must not join its own fan-out (Phase-2 uses ThrottledIterator + ActionListener).
        // Blocking data reads are bounded by the per-scheme permit semaphore in StorageProviderRegistry.
        dataSourceModule = new DataSourceModule(
            allDataSourcePlugins,
            dataSourceCapabilities,
            settings,
            blockFactoryProvider.blockFactory(),
            services.threadPool().executor(ThreadPool.Names.GENERIC),
            dataSourceCredentials,
            managedIdentityEnabled::get,
            federatedIdentityEnabled::get,
            services.threadPool(),
            services.environment(),
            services.resourceWatcherService(),
            services.telemetryProvider().getMeterRegistry(),
            localFileAccess,
            services.threadPool().executor(externalBlobStorePool()),
            listingService,
            // The live flag, not the yml value: setEnabled doubles as the cache's clear operation.
            cacheService::isEnabled,
            services.nodeEnvironment(),
            clusterSettings
        );
        cacheService.attachDiskByteCache(
            dataSourceModule.diskByteCache(),
            maxDiscoveredFiles::get,
            services.threadPool().getThreadContext()
        );

        EsqlFunctionRegistry functionRegistry = new EsqlFunctionRegistry();
        EsqlParser parser = new EsqlParser(new EsqlConfig(functionRegistry));
        capabilities.set(EsqlCapabilities.capabilities(functionRegistry, false));

        services.ipLocationService()
            .addDatabaseAvailabilityListener(
                (projectId, databaseFile) -> logger.trace(
                    "IP location database [{}] became available for project [{}]",
                    databaseFile,
                    projectId
                )
            );

        // The rest of main's external-source setting watches. They stay below the module because they configure
        // its format registry, while the listing caps above it are read by the listing service the module is given.
        FormatReaderRegistry formatReaderRegistry = dataSourceModule.formatReaderRegistry();
        clusterSettings.initializeAndWatchIfRegistered(
            ExternalSourceSettings.MAX_DECOMPRESSION_RATIO,
            formatReaderRegistry::setMaxDecompressionRatio
        );
        clusterSettings.initializeAndWatchIfRegistered(
            ExternalSourceSettings.MAX_DECOMPRESSION_RATIO_ZSTD,
            formatReaderRegistry::setMaxDecompressionRatioZstd
        );
        clusterSettings.initializeAndWatchIfRegistered(
            ExternalSourceSettings.ADMISSION_RESCUE_ENABLED,
            dataSourceModule::setAdmissionRescueEnabled
        );

        // Build the format metadata the dataset CRUD validator uses to (a) accept format-specific
        // fields (e.g. CSV's "delimiter") so they persist in cluster state and reach the format reader
        // at query time, and (b) accept an explicit "format" setting. Extension inference is not
        // derived from these maps: FileDataSourceValidator delegates to FormatNameResolver /
        // FormatReaderRegistry. Iterate ALL FormatSpec declarations (including formats with no extra
        // config keys, e.g. orc) so every registered format is a valid "format" value.
        //
        // NOTE: Cross-extension conflicts are caught earlier — DataSourceModule's constructor calls
        // FormatReaderRegistry.claimExtension for every spec, which throws on the first duplicate.
        // DataSourceCapabilities.build (above) already throws on a duplicate format NAME, so divergent
        // config keys for one format name cannot arise and need no separate check here.
        Map<String, Set<String>> formatToConfigKeys = new HashMap<>();
        Map<String, String> extToFormat = new HashMap<>();
        Map<String, FormatSpec.FormatConfigValidator> formatToValidator = new HashMap<>();
        for (DataSourcePlugin p : allDataSourcePlugins) {
            for (FormatSpec spec : p.formatSpecs()) {
                String format = spec.format().toLowerCase(Locale.ROOT);
                formatToConfigKeys.put(format, spec.configKeys());
                if (spec.configValidator() != null) {
                    formatToValidator.put(format, spec.configValidator());
                }
                for (String ext : spec.extensions()) {
                    String normalized = ext.toLowerCase(Locale.ROOT);
                    if (normalized.startsWith(".") == false) {
                        normalized = "." + normalized;
                    }
                    extToFormat.putIfAbsent(normalized, format);
                }
            }
        }
        // The resolver captures immutable copies of the maps (it is held by every file validator and
        // read concurrently by admin PUT-dataset threads) and derives knownFormats from the config-keys
        // map's key set, so the two sources cannot diverge.
        FileDataSourceValidator.FormatConfigKeyResolver formatKeyResolver = formatToConfigKeys.isEmpty()
            ? null
            : FileDataSourceValidator.FormatConfigKeyResolver.of(formatToConfigKeys, extToFormat, formatToValidator);

        Map<String, DataSourceValidator> crudValidators = new HashMap<>();
        for (DataSourcePlugin p : allDataSourcePlugins) {
            p.datasourceValidators(settings).forEach((type, v) -> {
                DataSourceValidator effective = v;
                if (effective instanceof FileDataSourceValidator fdv) {
                    FileDataSourceValidator wired = fdv.withManagedIdentityEnabled(managedIdentityEnabled::get)
                        .withFederatedIdentityEnabled(federatedIdentityEnabled::get)
                        .withFormatReaderRegistry(dataSourceModule.formatReaderRegistry());
                    if (formatKeyResolver != null) {
                        wired = wired.withFormatConfigKeyResolver(formatKeyResolver);
                    }
                    effective = wired;
                }
                if (crudValidators.putIfAbsent(type, effective) != null) {
                    throw new IllegalStateException("duplicate DataSourceValidator for type [" + type + "]");
                }
            });
        }
        Set<String> secretNames = new HashSet<>();
        allDataSourcePlugins.forEach(p -> secretNames.addAll(p.datasourceSecretSettingNames()));
        this.dataSourceSecretSettingNames = Set.copyOf(secretNames);

        RecentUseHintStore hintStore = new RecentUseHintStore(
            services.nodeEnvironment(),
            services.threadPool(),
            this.dataSourceSecretSettingNames
        );
        DatasetWarmingService datasetWarmingService = new DatasetWarmingService(
            settings,
            services.clusterService(),
            services.threadPool(),
            dataSourceModule,
            cacheService,
            listingService,
            services.onlinePrewarmingService(),
            hintStore,
            services.bigArrays().breakerService().getBreaker(CircuitBreaker.REQUEST),
            blockFactoryProvider.blockFactory(),
            externalBlobStorePool()
        );

        QueryMetricsListener collector = QueryMetricsListener.composite(metricsCollectors);
        ViewService viewService = new ViewService(services.clusterService(), parser, (statement, viewName, listener) -> {
            var request = PreparedEsqlQueryRequest.analyzeOnly(statement, "view [" + viewName + "]");
            services.client().execute(EsqlQueryAction.INSTANCE, request, listener.map(response -> null));
        });
        DataSourceService dataSourceService = new DataSourceService(
            services.clusterService(),
            crudValidators,
            encryptionService,
            dataSourceModule.externalSourceMetrics(),
            services.threadPool().executor(ThreadPool.Names.GENERIC)
        );
        DataSourceInventoryCounters inventoryCounters = new DataSourceInventoryCounters(dataSourceService, dataSourceModule);
        DataSourceInventoryMetrics inventoryMetrics = new DataSourceInventoryMetrics(
            services.telemetryProvider().getMeterRegistry(),
            services.clusterService(),
            inventoryCounters
        );

        // The query scopes of this node, keyed by the query's id. Behind the esql_spill flag the factory builds a scope
        // from the spill settings snapshot of the moment and the store, over the block factory of the query's compute;
        // without the flag, with spilling off or without a store it returns null, and the query runs on its pre-feature
        // paths.
        QueryScopeRegistry queryScopes = new QueryScopeRegistry(spillScopeFactory(services));
        exchangeService.set(
            new ExchangeService(
                services.clusterService().getSettings(),
                services.threadPool(),
                ThreadPool.Names.SEARCH,
                blockFactoryProvider.blockFactory()
            )
        );
        shutdownAdmissionMetrics.set(new ShutdownAdmissionMetrics(services.telemetryProvider().getMeterRegistry(), exchangeService.get()));
        return List.of(
            writeNotifier,
            shardRefresher,
            new PlanExecutor(
                new IndexResolver(services.client(), flattenedDataTypeEnabled::get),
                services.telemetryProvider().getMeterRegistry(),
                getLicenseState(),
                new EsqlQueryLog(services.clusterService().getClusterSettings(), services.loggingFieldsProvider()),
                extraCheckers,
                services.crossProjectModeDecider(),
                dataSourceModule,
                functionRegistry,
                PromqlFunctionRegistry.INSTANCE,
                parser,
                cacheService,
                services.indicesService().getAnalysis(),
                maxDiscoveredFiles::get,
                maxGlobExpansion::get,
                maxListedObjects::get,
                maxDirectoryListings::get,
                datasetWarmingService
            ),
            datasetWarmingService,
            exchangeService.get(),
            queryScopes,
            new SpillStats(spillStore, queryScopes),
            new ComputeExecutor(services.threadPool().executor(ESQL_WORKER_THREAD_POOL_NAME), services.threadPool().getThreadContext()),
            new ReplicaSelectionStats(
                new ResponseCollectorService(services.clusterService()),
                services.threadPool().executor(ESQL_WORKER_THREAD_POOL_NAME)
            ),
            blockFactoryProvider,
            dataSourceModule,
            dataSourceCredentials,
            new ViewResolver(
                services.threadPool(),
                services.clusterService(),
                services.projectResolver(),
                services.client(),
                services.crossProjectModeDecider()
            ),
            viewService,
            new MlAnomaliesView(viewService),
            new FederationLicense(this::getLicenseState),
            dataSourceService,
            new DatasetService(services.clusterService(), crudValidators, dataSourceModule.externalSourceMetrics()),
            inventoryCounters,
            inventoryMetrics,
            new PluginComponentBinding<>(QueryMetricsListener.class, collector),
            // Without federation no external split is ever dispatched, so there is nothing to hold a joining node back from.
            new ExternalWorkerReadiness(
                services.clusterService(),
                services.client(),
                services.threadPool(),
                Federation.isAvailable(settings)
            )
        );
    }

    private QueryScopeRegistry.ScopeFactory spillScopeFactory(PluginServices services) {
        if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled() == false) {
            return (queryId, queryFactory, memory, onClosing) -> null;
        }
        SpillSettings.Holder spillSettings = new SpillSettings.Holder(services.clusterService());
        spillStore = SpillStores.create(
            spillStoreProviders,
            new SpillStoreServices(
                services.clusterService().getSettings(),
                services.clusterService().getClusterSettings(),
                List.of(services.environment().dataDirs()),
                services.nodeEnvironment().nodeId(),
                services.threadPool().executor(ESQL_SPILL_IO_THREAD_POOL_NAME)
            )
        );
        return SpillScopes.factory(spillSettings, spillStore, services.threadPool().executor(ESQL_SPILL_CODEC_THREAD_POOL_NAME));
    }

    @Override
    public void onIndexModule(IndexModule indexModule) {
        if (EsqlStreamResultsIndexDescriptor.INDEX.equals(indexModule.getIndex().getName())) {
            StreamWriteNotifier notifier = streamWriteNotifier.get();
            ShardRefresher refresher = streamShardRefresher.get();
            assert notifier != null && refresher != null : "indices are created after the components";
            indexModule.addIndexOperationListener(notifier);
            indexModule.addIndexEventListener(notifier);
            indexModule.addIndexEventListener(refresher);
        }
    }

    private void setupSharedSecrets() {
        try {
            // EsqlQueryRequestBuilder.<clinit> initializes the shared secret access
            MethodHandles.lookup().ensureInitialized(EsqlQueryRequestBuilder.class);
        } catch (IllegalAccessException e) {
            throw new AssertionError(e);
        }
    }

    protected BlockFactoryProvider blockFactoryProvider(BlockFactoryBuilder builder) {
        return new BlockFactoryProvider(builder.build());
    }

    // to be overriden by tests
    protected XPackLicenseState getLicenseState() {
        return XPackPlugin.getSharedLicenseState();
    }

    /**
     * The settings defined by the ESQL plugin.
     *
     * @return the settings
     */
    @Override
    public List<Setting<?>> getSettings() {
        List<Setting<?>> settings = new ArrayList<>(
            List.of(
                AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE,
                AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE,
                AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE,
                AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE,
                QUERY_ALLOW_PARTIAL_RESULTS,
                SHARD_ROUTING_WAIT_TIMEOUT,
                SHUTDOWN_ADMISSION_GATE_ENABLED,
                LOOKUP_JOIN_STREAMING,
                FLATTENED_ENABLED,
                ESQL_QUERYLOG_THRESHOLD_TRACE_SETTING,
                ESQL_QUERYLOG_THRESHOLD_DEBUG_SETTING,
                ESQL_QUERYLOG_THRESHOLD_INFO_SETTING,
                ESQL_QUERYLOG_THRESHOLD_WARN_SETTING,
                ESQL_QUERYLOG_INCLUDE_USER_SETTING,
                STORED_FIELDS_SEQUENTIAL_PROPORTION,
                RestEsqlStreamQueryAction.STREAM_DEFAULT_KEEP_ALIVE_SETTING,
                RestEsqlStreamQueryAction.STREAM_MAX_KEEP_ALIVE_SETTING,
                ESQL_WORKER_THREAD_POOL_SIZE,
                EsqlFlags.ESQL_STRING_LIKE_ON_INDEX,
                EsqlFlags.ESQL_ROUNDTO_PUSHDOWN_THRESHOLD,
                EsqlFlags.ESQL_MAX_BRANCH_COUNT,
                EsqlFlags.ESQL_MAX_COMMAND_COUNT,
                EsqlFlags.ESQL_MAX_BRANCH_LEVEL,
                EsqlFlags.ESQL_MAX_BRANCH_COUNT_PER_MERGE,
                EsqlFlags.ESQL_MAX_FILLNULL_FIELDS,
                EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE,
                EsqlFlags.ESQL_TIME_SERIES_REDUCE_PER_INDEX,
                EsqlFlags.ESQL_FETCH_PHASE,
                EsqlFlags.ESQL_MAX_BINARY_OPERATORS_PER_EXPRESSION,
                EsqlFlags.ESQL_MAX_PARENTHESES_COUNT,
                ViewService.MAX_VIEWS_COUNT_SETTING,
                ViewService.MAX_VIEW_LENGTH_SETTING,
                ViewResolver.MAX_VIEW_DEPTH_SETTING,
                GROK_WATCHDOG_MAX_EXECUTION_TIME
            )
        );
        settings.addAll(PlannerSettings.settings());

        // The cluster settings backing ES|QL query-setting defaults, derived from the query-settings registry —
        // one per setting declared with withClusterDefault(). Never hand-maintained: opting a setting in is one
        // word at its declaration in QuerySettings, and this list follows.
        settings.addAll(QuerySettings.clusterSettings());

        // Inference command settings
        settings.addAll(InferenceSettings.getSettings());

        // Spilling: the kill switch, the budget share and the store, registered only behind the esql_spill flag
        settings.addAll(SpillSettings.settings());

        // The federation gate, every external source knob below it, and the data source / dataset count ceilings,
        // registered only while an operator leaves the feature registered. On a node where the feature is
        // unregistered these keys are unknown, so carrying one in elasticsearch.yml fails startup instead of
        // configuring a feature that is not there.
        settings.addAll(Federation.settings());

        // The batch settings of stored result reads, registered only where results are stored.
        settings.addAll(TransportEsqlStreamGetResultsAction.settings());

        return Collections.unmodifiableList(settings);
    }

    @Override
    public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
        return EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()
            ? List.of(EsqlStreamResultsIndexDescriptor.getSystemIndexDescriptor())
            : List.of();
    }

    @Override
    public String getFeatureName() {
        return "esql";
    }

    @Override
    public String getFeatureDescription() {
        return "Stores the results of streamed ES|QL queries";
    }

    @Override
    public List<ActionHandler> getActions() {
        List<ActionHandler> actions = new ArrayList<>(
            List.of(
                new ActionHandler(EsqlQueryAction.INSTANCE, TransportEsqlQueryAction.class),
                new ActionHandler(EsqlStreamQueryAction.INSTANCE, TransportEsqlStreamQueryAction.class),
                new ActionHandler(EsqlStreamInternalQueryAction.INSTANCE, TransportEsqlStreamInternalQueryAction.class),
                new ActionHandler(EsqlStreamGetResultAction.INSTANCE, TransportEsqlStreamGetResultsAction.class),
                new ActionHandler(EsqlStreamDeleteAction.INSTANCE, TransportEsqlStreamDeleteAction.class),
                new ActionHandler(EsqlAsyncGetResultAction.INSTANCE, TransportEsqlAsyncGetResultsAction.class),
                new ActionHandler(EsqlStatsAction.INSTANCE, TransportEsqlStatsAction.class),
                new ActionHandler(XPackUsageFeatureAction.ESQL, EsqlUsageTransportAction.class),
                new ActionHandler(XPackInfoFeatureAction.ESQL, EsqlInfoTransportAction.class),
                new ActionHandler(EsqlResolveFieldsAction.TYPE, EsqlResolveFieldsAction.class),
                new ActionHandler(EsqlSearchShardsAction.TYPE, EsqlSearchShardsAction.class),
                new ActionHandler(TransportTsidPrefixHistogramAction.TYPE, TransportTsidPrefixHistogramAction.class),
                new ActionHandler(EsqlAsyncStopAction.INSTANCE, TransportEsqlAsyncStopAction.class),
                new ActionHandler(EsqlListQueriesAction.INSTANCE, TransportEsqlListQueriesAction.class),
                new ActionHandler(EsqlGetQueryAction.INSTANCE, TransportEsqlGetQueryAction.class),
                new ActionHandler(PutViewAction.INSTANCE, TransportPutViewAction.class),
                new ActionHandler(ValidateViewAction.INSTANCE, TransportValidateViewAction.class),
                new ActionHandler(DeleteViewAction.INSTANCE, TransportDeleteViewAction.class),
                new ActionHandler(EsqlResolveViewAction.TYPE, EsqlResolveViewAction.class),
                new ActionHandler(GetViewAction.INSTANCE, TransportGetViewAction.class),
                new ActionHandler(EsqlResolveDatasetAction.TYPE, EsqlResolveDatasetAction.class),
                new ActionHandler(EsqlIntoDestinationAction.TYPE, EsqlIntoDestinationAction.class),
                new ActionHandler(EsqlIntoReplaceDestinationAction.TYPE, EsqlIntoReplaceDestinationAction.class),
                new ActionHandler(PutDataSourceAction.INSTANCE, TransportPutDataSourceAction.class),
                new ActionHandler(GetDataSourceAction.INSTANCE, TransportGetDataSourceAction.class),
                new ActionHandler(DeleteDataSourceAction.INSTANCE, TransportDeleteDataSourceAction.class),
                new ActionHandler(TestDataSourceConnectionAction.INSTANCE, TransportTestDataSourceConnectionAction.class),
                new ActionHandler(TestDataSourceNodeAction.TYPE, TestDataSourceNodeAction.TransportAction.class),
                new ActionHandler(OpenDataSourceAction.INSTANCE, TransportOpenDataSourceAction.class),
                new ActionHandler(CloseDataSourceAction.INSTANCE, TransportCloseDataSourceAction.class),
                new ActionHandler(PutDatasetAction.INSTANCE, TransportPutDatasetAction.class),
                new ActionHandler(GetDatasetAction.INSTANCE, TransportGetDatasetAction.class),
                new ActionHandler(DeleteDatasetAction.INSTANCE, TransportDeleteDatasetAction.class),
                new ActionHandler(OpenDatasetAction.INSTANCE, TransportOpenDatasetAction.class),
                new ActionHandler(CloseDatasetAction.INSTANCE, TransportCloseDatasetAction.class)
            )
        );
        if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()) {
            actions.add(new ActionHandler(TransportReadStreamPagesAction.TYPE, TransportReadStreamPagesAction.class));
        }
        return actions;
    }

    /**
     * Graceful shutdown waits for the tasks that keep an ES|QL query's work alive on a node:
     * <ul>
     *     <li>on the coordinator, the async query tasks, which outlive the HTTP request that started them and only complete once the
     *     result is stored;</li>
     *     <li>on the nodes holding the queried shards, the data node tasks;</li>
     *     <li>on the node of a remote cluster that a cross-cluster query enters through, the cluster tasks, and the field resolution
     *     tasks, which are how the planning of the query reaches that cluster. On the coordinator the field resolution runs within the
     *     planning of a query whose HTTP request or async task is waited for already, so the name adds nothing there;</li>
     *     <li>on the nodes holding the lookup or enrich shards, the lookup tasks.</li>
     * </ul>
     * The compute and exchange tasks are not listed: they only run while one of the above is still running, since those tasks wait
     * for their drivers and for their exchange sinks to be fully consumed before completing. The synchronous {@link EsqlQueryAction}
     * and {@link EsqlStreamQueryAction} tasks are not listed either: they are only started by REST requests on the coordinator and
     * complete within them, so the HTTP server's shutdown already waits for them.
     */
    @Override
    public Collection<String> getActionsToAwaitOnShutdown() {
        return List.of(
            EsqlQueryAction.NAME + AsyncTaskManagementService.ASYNC_ACTION_SUFFIX,
            ComputeService.DATA_ACTION_NAME,
            ComputeService.CLUSTER_ACTION_NAME,
            EsqlResolveFieldsAction.NAME,
            EnrichLookupService.LOOKUP_ACTION_NAME,
            LookupFromIndexService.LOOKUP_ACTION_NAME
        );
    }

    /**
     * Stops admitting the exchanges that a coordinator opens here for shard-bound data node work or for external splits, and completes
     * once those already admitted have finished. Such an exchange is opened by one request and used by the data node request that
     * follows; until the latter arrives no task represents it, so {@link #getActionsToAwaitOnShutdown()} alone could close the node in
     * between. A coordinator whose open is refused resolves the shards again and retries them on another node, or hands the external
     * splits to another worker. Any data node request that is
     * still running when the exchanges have finished is covered by the task wait that follows. The drain also waits for the
     * exchanges a remote coordinator opened here for a cross-cluster query before the cutoff; those opened after it are still
     * admitted, and not waited for, as are exchanges opened without a kind.
     * <p>
     * No deadline is passed in: with {@code node.maximum_shutdown_grace_period} set the server stops waiting for the drain at its
     * deadline, and with the default there is none. The exchanges end by themselves, at the latest through the inactive-sink reaper.
     * <p>
     * Once the drain completes it is logged and its duration recorded, see {@link ShutdownAdmissionMetrics}. A failure to do either
     * fails the returned listener, which the server takes as a completed drain. A later call returns the same listener, and logs and
     * records nothing more.
     * <p>
     * With {@link #SHUTDOWN_ADMISSION_GATE_ENABLED} set to false, admission stays open and there is nothing to wait for here.
     */
    @Override
    public synchronized SubscribableListener<Void> startDrainOnShutdown() {
        ExchangeService service = exchangeService.get();
        if (service == null) {
            return SubscribableListener.nullSuccess();
        }
        if (drain != null) {
            return drain;
        }
        if (shutdownAdmissionGateEnabled == false) {
            logger.info("still admitting new exchanges while shutting down, as [{}] is [false]", SHUTDOWN_ADMISSION_GATE_ENABLED.getKey());
            return SubscribableListener.nullSuccess();
        }
        drain = service.closeAdmission().andThenAccept(summary -> {
            logger.info(
                "all [{}] exchanges admitted before the cutoff finished, after [{}]",
                summary.admittedAtCutoff(),
                summary.duration()
            );
            shutdownAdmissionMetrics.get().recordDrainDuration(summary.duration());
        });
        return drain;
    }

    @Override
    public boolean safeToShutdown(String nodeId, SingleNodeShutdownMetadata.Type shutdownType) {
        return true;
    }

    @Override
    public void signalShutdown(Collection<String> shutdownNodeIds) {}

    @Override
    public List<RestHandler> getRestHandlers(
        RestHandlersServices restHandlersServices,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        EsqlCapabilities capabilities = this.capabilities.get();
        List<RestHandler> handlers = new ArrayList<>(
            List.of(
                new RestEsqlQueryAction(capabilities),
                new RestEsqlAsyncQueryAction(capabilities),
                new RestEsqlGetAsyncResultAction(),
                new RestEsqlStopAsyncAction(),
                new RestEsqlDeleteAsyncResultAction(),
                new RestEsqlListQueriesAction(),
                new RestEsqlStatsAction(),
                new RestPutViewAction(),
                new RestDeleteViewAction(),
                new RestGetViewAction()
            )
        );
        // Streaming is unreleased: on release builds the route is not registered, as if it had never been added.
        if (RestEsqlStreamQueryAction.ENABLED) {
            handlers.add(
                new RestEsqlStreamQueryAction(
                    capabilities,
                    batchIndexingSupported.get(),
                    escfBulkService.get(),
                    storedStreamBreaker.get(),
                    restHandlersServices.projectResolver(),
                    clusterService.get(),
                    streamMetrics.get()
                )
            );
            // A stream can be read or deleted only where it can be created, and only when its results are stored.
            if (EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()) {
                handlers.add(new RestEsqlGetStreamResultAction());
                handlers.add(new RestEsqlDeleteStreamResultAction());
            }
        }
        // Federation (external data sources) REST handlers are registered only when the feature is on. When it is
        // not available the routes are unregistered, so PUT/GET/DELETE of data sources and datasets return the
        // framework's standard "no handler found for uri" (400), as if the feature never existed.
        // The _test connectivity probe is additionally gated by its own FeatureFlag (snapshot-on, release-off).
        if (Federation.isAvailable(restHandlersServices.settings())) {
            handlers.add(new RestPutDataSourceAction(dataSourceSecretSettingNames));
            handlers.add(new RestGetDataSourceAction());
            handlers.add(new RestDeleteDataSourceAction());
            if (RestTestDataSourceConnectionAction.ESQL_DATA_SOURCE_TEST_CONNECTION_FEATURE_FLAG.isEnabled()) {
                handlers.add(new RestTestDataSourceConnectionAction(dataSourceSecretSettingNames));
            }
            handlers.add(new RestOpenDataSourceAction());
            handlers.add(new RestCloseDataSourceAction());
            handlers.add(new RestPutDatasetAction(dataSourceSecretSettingNames));
            handlers.add(new RestGetDatasetAction());
            handlers.add(new RestDeleteDatasetAction());
            handlers.add(new RestOpenDatasetAction());
            handlers.add(new RestCloseDatasetAction());
        }
        return handlers;
    }

    @Override
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        List<NamedWriteableRegistry.Entry> entries = new ArrayList<>();
        entries.add(DriverStatus.ENTRY);
        entries.add(AbstractPageMappingOperator.Status.ENTRY);
        entries.add(EvalOperator.PerEvaluatorStatus.ENTRY);
        entries.add(FetchDocsSourceOperator.Status.ENTRY);
        entries.add(FetchOperator.Status.ENTRY);
        entries.add(AbstractPageMappingToIteratorOperator.Status.ENTRY);
        entries.add(AggregationOperator.Status.ENTRY);
        entries.add(EsqlQueryStatus.ENTRY);
        entries.add(ExchangeSinkOperator.Status.ENTRY);
        entries.add(ExchangeSourceOperator.Status.ENTRY);
        entries.add(StreamingPageOperator.Status.ENTRY);
        entries.add(org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator.Status.ENTRY);
        entries.add(org.elasticsearch.xpack.esql.datasources.ExternalFieldExtractOperator.Status.ENTRY);
        entries.add(HashAggregationOperator.Status.ENTRY);
        entries.add(ParallelHashAggregationOperator.PartitioningStatus.ENTRY);
        entries.add(HashAggregationOperator.FreezeStatus.ENTRY);
        entries.add(LimitOperator.Status.ENTRY);
        entries.add(GroupedLimitOperator.Status.ENTRY);
        entries.add(GroupedTopNOperatorStatus.ENTRY);
        entries.add(LuceneOperator.Status.ENTRY);
        entries.add(TopNOperatorStatus.ENTRY);
        entries.add(MvExpandOperator.Status.ENTRY);
        entries.add(ValuesSourceReaderOperatorStatus.ENTRY);
        entries.add(SingleValueQuery.ENTRY);
        entries.add(TsidPrefixRangeQueryBuilder.ENTRY);
        entries.add(TsidSampleQueryBuilder.ENTRY);
        entries.add(AsyncOperator.Status.ENTRY);
        entries.add(EnrichQuerySourceOperator.Status.ENTRY);
        entries.add(LookupQueryOperator.Status.ENTRY);
        entries.add(EnrichLookupOperator.Status.ENTRY);
        entries.add(LookupFromIndexOperator.Status.ENTRY);
        entries.add(StreamingLookupFromIndexOperator.StreamingLookupStatus.ENTRY);
        entries.add(SampleOperator.Status.ENTRY);
        entries.add(MetricsInfoOperator.Status.ENTRY);
        entries.add(TsInfoOperator.Status.ENTRY);
        entries.add(LinearScoreEvalOperator.Status.ENTRY);
        entries.add(MMROperator.Status.ENTRY);
        entries.add(EqlSourceOperatorStatus.ENTRY);

        entries.add(FileSplit.ENTRY);
        entries.add(CoalescedSplit.ENTRY);

        entries.add(ExpressionQueryBuilder.ENTRY);
        entries.add(PlanStreamWrapperQueryBuilder.ENTRY);
        entries.addAll(ViewMetadata.ENTRIES);
        entries.addAll(DataSourceMetadata.ENTRIES);
        entries.addAll(DatasetMetadata.ENTRIES);
        // Lets an encrypted data-source secret ride the plan's generic-value serialization to data nodes.
        entries.add(EncryptedData.ENTRY);

        entries.addAll(ExpressionWritables.getNamedWriteables());
        entries.addAll(PlanWritables.getNamedWriteables());
        return entries;
    }

    @Override
    public List<NamedXContentRegistry.Entry> getNamedXContent() {
        return List.of(
            new NamedXContentRegistry.Entry(
                Metadata.ProjectCustom.class,
                new ParseField(DataSourceMetadata.TYPE),
                DataSourceMetadata::fromXContent
            ),
            new NamedXContentRegistry.Entry(
                Metadata.ProjectCustom.class,
                new ParseField(DatasetMetadata.TYPE),
                DatasetMetadata::fromXContent
            )
        );
    }

    // visible for testing
    static int workerQueueSize(long heapBytes, int allocatedProcessors) {
        long heapMb = heapBytes / (1024 * 1024);
        return (int) Math.max((heapMb + (long) allocatedProcessors * 400) / 2, 1000);
    }

    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settings) {
        final int allocatedProcessors = EsExecutors.allocatedProcessors(settings);
        int configuredSize = ESQL_WORKER_THREAD_POOL_SIZE.get(settings);
        int poolSize = configuredSize > 0 ? configuredSize : ThreadPool.searchOrGetThreadPoolSize(allocatedProcessors);
        int queueSize = workerQueueSize(JvmInfo.jvmInfo().getMem().getHeapMax().getBytes(), allocatedProcessors);
        List<ExecutorBuilder<?>> builders = new ArrayList<>();
        builders.add(
            new FixedExecutorBuilder(
                settings,
                ESQL_WORKER_THREAD_POOL_NAME,
                poolSize,
                queueSize,
                ESQL_WORKER_THREAD_POOL_NAME,
                EsExecutors.TaskTrackingConfig.builder()
                    .trackOngoingTasks()
                    .trackExecutionTime(ESQL_WORKER_EXECUTION_TIME_EWMA_ALPHA)
                    .attributeTaskLoad()
                    .build()
            )
        );
        builders.add(
            // Dedicated scaling pool for blocking external blob-store I/O and the streaming parse pipeline, kept
            // separate from esql_worker so the segmentator/parser tasks cannot starve the compute drivers that
            // consume their output. Max is the heap- and CPU-scaled concurrency knob (memory-capped,
            // ceiling 100, or a max_concurrent_requests override still clipped by the memory term) that also
            // sizes the permit semaphore, so pool capacity tracks the concurrency the reads are permitted.
            // Scales from 0 so idle nodes pay nothing. Tracks execution time so TaskLoadAttribution.charging
            // can attribute I/O wall as busy and CPU as compute, same as shards.
            new ScalingExecutorBuilder(
                EXTERNAL_IO_THREAD_POOL_NAME,
                0,
                ExternalSourceSettings.externalIoThreads(settings),
                TimeValue.timeValueSeconds(30),
                false,
                "thread_pool." + EXTERNAL_IO_THREAD_POOL_NAME,
                EsExecutors.TaskTrackingConfig.builder()
                    .trackExecutionTime(ESQL_WORKER_EXECUTION_TIME_EWMA_ALPHA)
                    .attributeTaskLoad()
                    .build(),
                EsExecutors.HotThreadsOnLargeQueueConfig.DISABLED
            )
        );
        if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled()) {
            // Two small pools for spilling, separate so that a codec task waiting for an append can never occupy the
            // threads that would complete it, and bounded so that rejection is a reachable path rather than a
            // shutdown-only one.
            int spillThreads = Math.max(1, allocatedProcessors / 2);
            builders.add(
                new FixedExecutorBuilder(
                    settings,
                    ESQL_SPILL_CODEC_THREAD_POOL_NAME,
                    spillThreads,
                    1000,
                    ESQL_SPILL_CODEC_THREAD_POOL_NAME,
                    EsExecutors.TaskTrackingConfig.DEFAULT
                )
            );
            builders.add(
                new FixedExecutorBuilder(
                    settings,
                    ESQL_SPILL_IO_THREAD_POOL_NAME,
                    spillThreads,
                    1000,
                    ESQL_SPILL_IO_THREAD_POOL_NAME,
                    EsExecutors.TaskTrackingConfig.DEFAULT
                )
            );
        }
        return builders;
    }

    /**
     * Takes the spill store providers the modules extending this plugin offer. On its own so that a test plugin that
     * replaces {@link #loadExtensions} can still take them.
     */
    protected final void loadSpillStoreProviders(ExtensionLoader loader) {
        spillStoreProviders.addAll(loader.loadExtensions(SpillStoreProvider.class));
    }

    @Override
    public void loadExtensions(ExtensionLoader loader) {
        extraCheckerProviders.addAll(loader.loadExtensions(PlanCheckerProvider.class));
        dataSourcePlugins.addAll(loader.loadExtensions(DataSourcePlugin.class));
        loadSpillStoreProviders(loader);
        loadMetricsCollectors(loader);
    }

    protected void loadMetricsCollectors(ExtensionLoader loader) {
        metricsCollectors.addAll(loader.loadExtensions(QueryMetricsListener.class));
    }

    @Override
    public List<SearchPlugin.GenericNamedWriteableSpec> getGenericNamedWriteables() {
        List<SearchPlugin.GenericNamedWriteableSpec> entries = new ArrayList<>(ExpressionWritables.getGenericNamedWriteables());
        entries.add(new SearchPlugin.GenericNamedWriteableSpec("LongRange", LongRangeBlockBuilder.LongRange::new));
        entries.add(new SearchPlugin.GenericNamedWriteableSpec("DoubleRange", DoubleRangeBlockBuilder.DoubleRange::new));
        return entries;
    }
}
