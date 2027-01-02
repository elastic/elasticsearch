/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.RemoteException;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.RunOnce;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.operator.ComputeExecutor;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverTaskRunner;
import org.elasticsearch.compute.operator.FailureCollector;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceHandler;
import org.elasticsearch.compute.operator.exchange.RemoteSink;
import org.elasticsearch.compute.operator.topn.TopNOperator.InputOrdering;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.EsqlQueryTask;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.action.QueryCpuCap;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.ExternalIoExecutors;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.FileSplitProvider;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.OperatorFactoryRegistry;
import org.elasticsearch.xpack.esql.datasources.Phase2Reservation;
import org.elasticsearch.xpack.esql.datasources.RendezvousSplitAssigner;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitCoalescer;
import org.elasticsearch.xpack.esql.datasources.SplitDiscoveryPhase;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.enrich.EnrichLookupService;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexService;
import org.elasticsearch.xpack.esql.fetch.FetchContextTracker;
import org.elasticsearch.xpack.esql.fetch.FetchFailures;
import org.elasticsearch.xpack.esql.fetch.FetchService;
import org.elasticsearch.xpack.esql.fetch.QueryFetchContexts;
import org.elasticsearch.xpack.esql.fetch.QueryFetchScope;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalVerifier;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ExternalSourceAggregatePushdown;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.StreamingOutputExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.ExplainPlanTransformer;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.SubPlan;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.EsqlCCSUtils;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.SubPlanResultLimit;
import org.elasticsearch.xpack.esql.spill.SpillScopes;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.elasticsearch.xpack.esql.streaming.PageStreamPublisher;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static org.elasticsearch.xpack.esql.action.EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS;
import static org.elasticsearch.xpack.esql.plugin.EsqlPlugin.GROK_WATCHDOG_MAX_EXECUTION_TIME;

/**
 * Once query is parsed and validated it is scheduled for execution by {@code org.elasticsearch.xpack.esql.plugin.ComputeService#execute}
 * This method is responsible for splitting physical plan into coordinator and data node plans.
 * <p>
 * Coordinator plan is immediately executed locally (using {@code org.elasticsearch.xpack.esql.plugin.ComputeService#runCompute})
 * and is prepared to collect and merge pages from data nodes into the final query result.
 * <p>
 * Data node plan is passed to {@code org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler#startComputeOnDataNodes}
 * that is responsible for
 * <ul>
 * <li>
 *     Determining list of nodes that contain shards referenced by the query with
 *     {@code org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender#searchShards}
 * </li>
 * <li>
 *     Each node in the list processed in
 *     {@code org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler#startComputeOnDataNodes}
 *     in order to
 *     <ul>
 *     <li>
 *         Open ExchangeSink on the target data node and link it with local ExchangeSource for the query
 *         using `internal:data/read/esql/open_exchange` transport request.
 *         {@see org.elasticsearch.compute.operator.exchange.ExchangeService#openExchange}
 *     </li>
 *     <li>
 *         Start data node plan execution on the target data node
 *         using `indices:data/read/esql/data` transport request
 *         {@see org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler#messageReceived}
 *         {@see org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler#runComputeOnDataNode}
 *     </li>
 *     <li>
 *         While coordinator plan executor is running it will read data from ExchangeSource that will poll pages
 *         from linked ExchangeSink on target data nodes or notify them that data set is already completed
 *         (for example when running FROM * | LIMIT 10 type of query) or query is canceled
 *         using `internal:data/read/esql/exchange` transport requests.
 *         {@see org.elasticsearch.compute.operator.exchange.ExchangeService.ExchangeTransportAction#messageReceived}
 *     </li>
 *     </ul>
 * </li>
 * </ul>
 */
public class ComputeService {
    public static final String DATA_DESCRIPTION = "data";
    public static final String REDUCE_DESCRIPTION = "node_reduce";
    public static final String DATA_ACTION_NAME = EsqlQueryAction.NAME + "/data";
    public static final String CLUSTER_ACTION_NAME = EsqlQueryAction.NAME + "/cluster";
    public static final String NEXT_EXTERNAL_SPLITS_ACTION_NAME = "internal:data/read/esql/external/next_splits";
    static final String LOCAL_CLUSTER = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;

    /**
     * Inner load of a data-node external compute, or the producer and file-read I/O of a
     * coordinator scan, keyed by project and dataset like shards are keyed by shard. Charge is a
     * no-op until datasets have their own stats; time still reaches the query report through
     * {@link QueryLoad.Charging}.
     */
    record DatasetLoad(ProjectId projectId, Set<String> datasets) implements TaskLoadAttribution.Target {
        DatasetLoad {
            datasets = Set.copyOf(datasets);
        }

        @Override
        public void charge(long nanos, long cpuNanos, long finishNanos) {}
    }

    /**
     * Deliberate no-op target whose job is to be non-null for coordinator drivers and parallel
     * workers on a coordinator {@code "single"} compute that reads an external dataset. Wrapped in
     * {@link Driver#loadTarget} and {@link QueryLoad#charging} so {@link Driver#searchLoad()} and
     * query totals keep counting driver time without charging any {@link DatasetLoad}; do not
     * replace with {@code null}.
     */
    record CoordinatorLoad() implements TaskLoadAttribution.Target {
        static final CoordinatorLoad INSTANCE = new CoordinatorLoad();

        @Override
        public void charge(long nanos, long cpuNanos, long finishNanos) {}
    }

    /**
     * Resolved load targets for a single compute execution.
     *
     * @param driverTarget inner target passed to {@link Driver#loadTarget}, charged by compute drivers
     * @param parallelWorkerTarget target wrapping the parallel-worker executor, charged by parallel operator workers
     * @param waitingLoad query load charged while compute tasks wait in the scheduler
     * @param externalCompute context routing external source producer and file-read I/O charges
     */
    record ComputeLoadTargets(
        @Nullable TaskLoadAttribution.Target driverTarget,
        @Nullable TaskLoadAttribution.Target parallelWorkerTarget,
        @Nullable QueryLoad waitingLoad,
        LocalExecutionPlanner.ExternalComputeContext externalCompute
    ) {}

    static ComputeLoadTargets computeLoadTargets(
        String description,
        @Nullable TaskId queryId,
        @Nullable TaskLoadAttribution.Target computeLoad,
        QueryLoad queryLoad
    ) {
        return computeLoadTargets(description, queryId, computeLoad, queryLoad, DatasetLoad::new, null);
    }

    /** Test seam allowing tests to supply a recording target factory per dataset. */
    static ComputeLoadTargets computeLoadTargets(
        String description,
        @Nullable TaskId queryId,
        @Nullable TaskLoadAttribution.Target computeLoad,
        QueryLoad queryLoad,
        BiFunction<ProjectId, Set<String>, TaskLoadAttribution.Target> datasetTargetFactory
    ) {
        return computeLoadTargets(description, queryId, computeLoad, queryLoad, datasetTargetFactory, null);
    }

    private static ComputeLoadTargets computeLoadTargets(
        String description,
        @Nullable TaskId queryId,
        @Nullable TaskLoadAttribution.Target computeLoad,
        QueryLoad queryLoad,
        BiFunction<ProjectId, Set<String>, TaskLoadAttribution.Target> datasetTargetFactory,
        @Nullable LocalExecutionPlanner.RemoteSplitSource remoteSplitSource
    ) {
        if (computeLoad == null) {
            return new ComputeLoadTargets(
                null,
                null,
                null,
                new LocalExecutionPlanner.ExternalComputeContext(queryId, null, null, Map.of(), remoteSplitSource)
            );
        }
        if (DATA_DESCRIPTION.equals(description) == false && computeLoad instanceof DatasetLoad datasetLoad) {
            TaskLoadAttribution.Target coordinatorWorkerTarget = queryLoad.charging(CoordinatorLoad.INSTANCE);
            TaskLoadAttribution.Target fallback = queryLoad.charging(
                datasetTargetFactory.apply(datasetLoad.projectId(), datasetLoad.datasets())
            );
            Map<String, TaskLoadAttribution.Target> perDataset = HashMap.newHashMap(datasetLoad.datasets().size());
            for (String dataset : datasetLoad.datasets()) {
                perDataset.put(dataset, queryLoad.charging(datasetTargetFactory.apply(datasetLoad.projectId(), Set.of(dataset))));
            }
            return new ComputeLoadTargets(
                CoordinatorLoad.INSTANCE,
                coordinatorWorkerTarget,
                queryLoad,
                new LocalExecutionPlanner.ExternalComputeContext(queryId, fallback, fallback, perDataset, remoteSplitSource)
            );
        }
        TaskLoadAttribution.Target outsideDrivers = queryLoad.charging(computeLoad);
        return new ComputeLoadTargets(
            computeLoad,
            outsideDrivers,
            queryLoad,
            new LocalExecutionPlanner.ExternalComputeContext(queryId, outsideDrivers, outsideDrivers, Map.of(), remoteSplitSource)
        );
    }

    /**
     * Collects the named datasets of {@code plan} (physical sources and logical relations in fragments).
     */
    static DatasetLoad datasetLoad(ProjectId projectId, PhysicalPlan plan) {
        Set<String> datasets = new HashSet<>();
        plan.forEachDown(ExternalSourceExec.class, exec -> {
            if (exec.datasetName() != null) {
                datasets.add(exec.datasetName());
            }
        });
        plan.forEachDown(FragmentExec.class, fragment -> fragment.fragment().forEachDown(ExternalRelation.class, rel -> {
            if (rel.datasetName() != null) {
                datasets.add(rel.datasetName());
            }
        }));
        return new DatasetLoad(projectId, datasets);
    }

    /**
     * Returns the {@link DatasetLoad} for a coordinator-only ({@code "single"}) compute when
     * {@code coordinatorPlan} holds an external scan, or {@code null} for index-free plans and
     * source-level stats-pushdown plans ({@link #canSkipSplitDiscovery}) where metadata answers
     * the query without scanning splits. Split discovery and metadata reads run before the compute
     * and are charged to neither {@link DatasetLoad} nor {@link CoordinatorLoad}.
     */
    static @Nullable DatasetLoad coordinatorSingleLoad(
        ProjectId projectId,
        PhysicalPlan coordinatorPlan,
        @Nullable FormatReaderRegistry formatReaderRegistry
    ) {
        if (hasExternalSource(coordinatorPlan) == false) {
            return null;
        }
        if (coordinatorPlan.anyMatch(ExternalSourceExec.class::isInstance) == false
            && canSkipSplitDiscovery(coordinatorPlan, formatReaderRegistry)) {
            return null;
        }
        return datasetLoad(projectId, coordinatorPlan);
    }

    static boolean hasExternalSource(PhysicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof ExternalSourceExec
                || (p instanceof FragmentExec f && f.fragment().anyMatch(ExternalRelation.class::isInstance))
        );
    }

    private static final Logger LOGGER = LogManager.getLogger(ComputeService.class);
    private final SearchService searchService;
    private final BigArrays bigArrays;
    private final BlockFactory blockFactory;
    private final TransportRequestOptions planRequestOptions;
    private final SpillScopes spillScopes;

    private final TransportService transportService;
    private final DriverTaskRunner driverRunner;
    private final EnrichLookupService enrichLookupService;
    private final LookupFromIndexService lookupFromIndexService;
    private final FetchService fetchService;
    private final SearchTransportService searchTransportService;
    private final InferenceService inferenceService;
    private final Client client;
    private final UserAgentParserRegistry userAgentParserRegistry;
    private final IpLocationService ipLocationService;
    private final ClusterService clusterService;
    private final ProjectResolver projectResolver;
    private final AtomicLong childSessionIdGenerator = new AtomicLong();
    private final ExternalSplitBrokerRegistry externalSplitBrokerRegistry = new ExternalSplitBrokerRegistry();
    private final DataNodeComputeHandler dataNodeComputeHandler;
    private final ClusterComputeHandler clusterComputeHandler;
    private final ExchangeService exchangeService;
    private final PlannerSettings.Holder plannerSettings;
    private final OperatorFactoryRegistry operatorFactoryRegistry;
    private final FormatReaderRegistry formatReaderRegistry;
    private final Executor searchExecutor;
    private final ComputeExecutor computeExecutor;
    private final ThreadPool threadPool;
    // Single shared instance, refreshed in place whenever the dynamic setting changes, rather than
    // re-resolving it from ClusterSettings for every query.
    private final AtomicReference<MatcherWatchdog> grokMatcherWatchdog = new AtomicReference<>();
    /** Which nodes of the cluster state may be given external splits right now; see {@link #externalWorkers()}. */
    private final ExternalWorkerReadiness externalWorkerReadiness;
    private final BatchIndexingEnabled batchIndexingEnabled;
    private final EscfBulkService escfBulkService;
    /**
     * {@link ExternalSourceSettings#MAX_QUERY_CPU_TIME} in nanoseconds, tracked live, or {@code -1} for no cap. A node reads it for
     * itself: a data node enforces the cap on its own execution CPU with the value of its own cluster settings, which every node
     * of a cluster agrees on once a settings update is applied.
     */
    private volatile long maxQueryCpuNanos = -1;
    /** {@link ExternalSourceSettings#DISTRIBUTION_AFFINITY_ENABLED}, tracked live for A/B toggling. */
    private volatile boolean distributionAffinityEnabled;

    @SuppressWarnings("this-escape")
    public ComputeService(
        TransportActionServices transportActionServices,
        EnrichLookupService enrichLookupService,
        LookupFromIndexService lookupFromIndexService,
        ThreadPool threadPool,
        ComputeExecutor computeExecutor,
        BigArrays bigArrays,
        BlockFactory blockFactory,
        OperatorFactoryRegistry operatorFactoryRegistry,
        FormatReaderRegistry formatReaderRegistry,
        Client client,
        ExternalWorkerReadiness externalWorkerReadiness,
        EscfBulkService escfBulkService,
        SearchTransportService searchTransportService,
        ReplicaSelectionStats replicaSelectionStats
    ) {
        this.externalWorkerReadiness = externalWorkerReadiness;
        this.escfBulkService = escfBulkService;
        this.searchService = transportActionServices.searchService();
        this.transportService = transportActionServices.transportService();
        this.exchangeService = transportActionServices.exchangeService();
        this.bigArrays = bigArrays.withCircuitBreaking();
        this.blockFactory = blockFactory;
        this.planRequestOptions = TransportRequestOptions.of(null, TransportRequestOptions.Type.REG, blockFactory.breaker());
        this.spillScopes = transportActionServices.spillScopes();
        this.searchExecutor = threadPool.executor(ThreadPool.Names.SEARCH);
        this.computeExecutor = computeExecutor;
        this.threadPool = threadPool;
        this.driverRunner = new DriverTaskRunner(transportService, searchExecutor);
        this.enrichLookupService = enrichLookupService;
        this.lookupFromIndexService = lookupFromIndexService;
        this.inferenceService = transportActionServices.inferenceService();
        this.client = transportActionServices.client();
        this.userAgentParserRegistry = transportActionServices.userAgentParserRegistry();
        this.ipLocationService = transportActionServices.ipLocationService();
        this.clusterService = transportActionServices.clusterService();
        this.projectResolver = transportActionServices.projectResolver();
        this.batchIndexingEnabled = transportActionServices.batchIndexingEnabled();
        this.clusterService.getClusterSettings()
            .initializeAndWatch(
                GROK_WATCHDOG_MAX_EXECUTION_TIME,
                timeValue -> grokMatcherWatchdog.set(MatcherWatchdog.newInstance(timeValue.millis()))
            );
        // Seeded from the node settings when federation is unregistered (the key is unknown to ClusterSettings then) and watched
        // otherwise, like the other dynamic external-source settings.
        this.clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(
                ExternalSourceSettings.MAX_QUERY_CPU_TIME,
                cap -> maxQueryCpuNanos = cap.nanos() > 0 ? cap.nanos() : -1
            );
        this.clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(
                ExternalSourceSettings.DISTRIBUTION_AFFINITY_ENABLED,
                enabled -> distributionAffinityEnabled = enabled
            );
        this.dataNodeComputeHandler = new DataNodeComputeHandler(
            this,
            clusterService,
            projectResolver,
            searchService,
            transportService,
            exchangeService,
            searchExecutor,
            replicaSelectionStats
        );
        this.clusterComputeHandler = new ClusterComputeHandler(
            this,
            exchangeService,
            transportService,
            searchExecutor,
            dataNodeComputeHandler
        );
        this.plannerSettings = transportActionServices.plannerSettings();
        this.operatorFactoryRegistry = operatorFactoryRegistry;
        this.formatReaderRegistry = formatReaderRegistry;
        this.fetchService = new FetchService(
            transportService,
            clusterService,
            projectResolver,
            transportActionServices.indexNameExpressionResolver(),
            searchService,
            this.bigArrays,
            blockFactory,
            plannerSettings::get,
            (queryId, shards, load) -> new QueryDriverExecutor(searchService.queryScheduler(), computeExecutor, queryId, shards, load)
        );
        this.fetchService.registerHandlers(transportActionServices.namedWriteableRegistry());
        this.searchTransportService = searchTransportService;
        transportService.registerRequestHandler(
            NEXT_EXTERNAL_SPLITS_ACTION_NAME,
            searchExecutor,
            NextExternalSplitsRequest::new,
            (request, channel, task) -> externalSplitBrokerRegistry.handleRequest(request, channel, task)
        );
    }

    ExternalSplitBrokerRegistry externalSplitBrokerRegistry() {
        return externalSplitBrokerRegistry;
    }

    DataNodeComputeHandler dataNodeComputeHandler() {
        return dataNodeComputeHandler;
    }

    /** The minimum transport version of the nodes that may read the splits planned here. */
    private TransportVersion minTransportVersion() {
        return clusterService.state().getMinTransportVersion();
    }

    PlannerSettings.Holder plannerSettings() {
        return plannerSettings;
    }

    /**
     * Options for a request that carries a plan to another node. The plan can hold large local data, such as the result of an
     * INLINE STATS sub-plan, and the transport layer keeps one serialized copy per target until it has been written, so that
     * copy is charged to the request breaker and a trip fails the request instead of running the node out of memory.
     */
    TransportRequestOptions planRequestOptions() {
        return planRequestOptions;
    }

    /**
     * Wraps the listener of a plan request whose target already holds the exchange that {@code remoteSink} reads from. When the
     * request fails before it is sent, for example because serializing it trips the breaker, nothing runs on the target to finish
     * that exchange. So the exchange is finished through {@code remoteSink} before the failure propagates, rather than left on the
     * target until its inactive-sink reaper removes it.
     * <p>
     * Waiting for the close follows the order {@link ExchangeSourceHandler} uses when a fetch fails: the target has finished the
     * exchange before the failure can cancel any task. It does not hold up the caller, which also adds {@code remoteSink} to an
     * exchange source and waits for that source to stop reading it, and that too takes an answer from the same target.
     */
    static <T> ActionListener<T> finishRemoteSinkIfNotSent(RemoteSink remoteSink, ActionListener<T> listener) {
        return listener.delegateResponse((l, e) -> {
            if (e instanceof SendRequestTransportException) {
                remoteSink.close(ActionListener.running(() -> l.onFailure(e)));
            } else {
                l.onFailure(e);
            }
        });
    }

    FormatReaderRegistry formatReaderRegistry() {
        return formatReaderRegistry;
    }

    /**
     * Reserves survivor-map and split-shell memory for every resolved {@link ExternalSourceExec} before local
     * split discovery. Each source is billed from its own retained keys and shared row count. Unresolved lists
     * are omitted. A breaker trip is not recorded on the run.
     */
    private void chargeResolvedExternalSources(PhysicalPlan plan, ExternalPlanningReservation.Run run) {
        plan.forEachDown(ExternalSourceExec.class, exec -> chargePhase2(exec.output(), exec.fileList(), run));
    }

    /** Reserves phase-2 memory from the fragment relation, before that relation is lowered. */
    private static void chargeRelationFileCount(ExternalRelation relation, ExternalPlanningReservation.Run run) {
        chargePhase2(relation.output(), relation.fileList(), run);
    }

    private static void chargePhase2(List<Attribute> output, @Nullable FileList list, ExternalPlanningReservation.Run run) {
        if (run == null) {
            return;
        }
        long bytes = Phase2Reservation.bytesFor(output, list);
        if (bytes > 0L) {
            run.charge(bytes);
        }
    }

    /**
     * The reserver split discovery draws on for the heap it holds while planning. A relation whose schema listing
     * was a prefix lists the dataset again during discovery and then builds per-file structures over what it
     * found, and neither was charged before: {@code GlobExpander} reserves the entries in batches as the walk
     * grows, so a dataset larger than the node can hold trips partway through its own listing rather than after
     * the list exists, and the provider reserves what {@link Phase2Reservation} says those structures cost,
     * for the file set it discovered, before the first of them is built.
     * <p>
     * The run rather than the query is the right budget, and the listing's lifetime is why: a discovered listing
     * does not outlive the execution that listed it, because the plan carrying it does not - the run closes when
     * that execution's result completes. Charging query scope instead would hold those bytes to query close and
     * charge again on a second execution, an INLINE STATS run re-listing, with nothing releasing the first.
     * <p>
     * Not because the listing is always dropped once the splits exist. Most of the time it is, but a relation
     * whose discovery produced no splits and was not an exhaustive prune keeps one - the discovered set, which
     * {@code dropCopiedListingState} leaves on such an exec and {@code settledListing} copies back to a fragment's
     * relation - and that relation reads its whole listing. The run still covers it; being dropped is not what makes
     * the budget right.
     */
    private static PlanningMemory discoveryMemory(ExternalPlanningReservation.Run run) {
        return run == null ? PlanningMemory.NONE : run;
    }

    /**
     * Starts Phase-2 split discovery without joining. Completes {@code listener} with the rewritten plan.
     * The inbound thread returns immediately; object-store IO runs on {@code esql_external_io}.
     * <p>
     * Production {@code FROM | LIMIT} is wrapped in {@code FragmentExec}, so this walk sees no
     * {@link org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec} and is a no-op for demand.
     * The row limit reaches discovery on the fragment path via
     * {@link org.elasticsearch.xpack.esql.datasources.SplitDiscoveryPhase#guardedRelations}.
     */
    void startSplitDiscovery(
        PhysicalPlan plan,
        Configuration configuration,
        EsqlExecutionInfo execInfo,
        BooleanSupplier isCancelled,
        ExternalPlanningReservation.Run run,
        TransportVersion plannedFor,
        ActionListener<PhysicalPlan> listener
    ) {
        ActionListener.run(listener, l -> {
            if (operatorFactoryRegistry == null) {
                l.onResponse(plan);
                return;
            }
            chargeResolvedExternalSources(plan, run);
            Executor ioExecutor = ExternalIoExecutors.restoring(
                threadPool.executor(EsqlPlugin.externalBlobStorePool()),
                threadPool.getThreadContext().newRestorableContext(true),
                isCancelled
            );
            try (var ignored = activatePlanningIo(execInfo)) {
                DiscoveryNodes nodes = clusterService.state().nodes();
                DiscoveryNode localNode = clusterService.localNode();
                QueryPragmas pragmas = configuration.pragmas();
                boolean multiNodePaged = multiNodePagedReducer(plan, pragmas, nodes, localNode, formatReaderRegistry, plannedFor);
                boolean allowSpeculativeLookAhead = multiNodePaged == false;
                boolean pagedListing = requestPagedListing(plan, pragmas, nodes, localNode, formatReaderRegistry, plannedFor);
                SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                    plan,
                    operatorFactoryRegistry.sourceFactories(),
                    maxRecordBytes(configuration),
                    isCancelled,
                    List.of(),
                    FormatReader.NO_LIMIT,
                    discoveryMemory(run),
                    pragmas.taskConcurrency(clusterService.getSettings()),
                    plannedFor,
                    false,
                    pagedListing,
                    ExternalDistributionStrategy.hasReducingOperator(plan),
                    allowSpeculativeLookAhead,
                    ioExecutor,
                    ActionListener.wrap(result -> {
                        try {
                            recordExternalScanStats(execInfo, result);
                            l.onResponse(
                                coalesceSplits(
                                    stampReducingContinuations(plan, result.plan()),
                                    () -> externalCoalesceFloor(configuration),
                                    () -> externalAffinityNodeIds(configuration)
                                )
                            );
                        } catch (TaskCancelledException e) {
                            SplitDiscoveryPhase.closeContinuations(result.plan());
                            l.onFailure(e);
                        } catch (Exception e) {
                            SplitDiscoveryPhase.closeContinuations(result.plan());
                            LOGGER.warn("split discovery failed for external source", e);
                            l.onFailure(e);
                        }
                    }, e -> {
                        if (e instanceof TaskCancelledException) {
                            l.onFailure(e);
                            return;
                        }
                        LOGGER.warn("split discovery failed for external source", e);
                        l.onFailure(e);
                    })
                );
            }
        });
    }

    /**
     * Raises what split discovery found onto the response.
     * <p>
     * A partition value the dataset's own type cannot hold reads null in the rows a query gets back, and the node
     * log cannot serve that: it is the answer that changed, so its author is the one who has to hear about it.
     * Safe to raise here because this runs under the request's restored thread context - the completion listener
     * wraps it - which is the thing a header warning needs to reach the response at all.
     */
    private static void raiseDiscoveryWarnings(SplitDiscoveryPhase.Result result) {
        for (String warning : result.warnings()) {
            HeaderWarning.addWarning(warning);
        }
    }

    /**
     * Adds the post-prune external scan accounting to the query profile. The counts are captured
     * before split coalescing, so {@code splits_scanned} reflects the pre-coalesce discovered split
     * count rather than the smaller post-coalesce count.
     */
    private static void recordExternalScanStats(EsqlExecutionInfo execInfo, SplitDiscoveryPhase.Result result) {
        raiseDiscoveryWarnings(result);
        if (execInfo != null && result.hasExternalScan()) {
            execInfo.queryProfile()
                .recordExternalListingMode(
                    result.usedPagedListing()
                        ? EsqlQueryProfile.ExternalListingMode.PAGED_LOCAL
                        : EsqlQueryProfile.ExternalListingMode.EAGER
                );
        }
        if (execInfo != null && result.splitsScanned() > 0) {
            execInfo.queryProfile().addExternalScanStats(result.filesScanned(), result.splitsScanned(), result.bytesPlanned());
        }
        if (execInfo != null && result.cpuNanos() > 0) {
            execInfo.queryProfile().addSplitDiscoveryCpuNanos(result.cpuNanos());
        }
        if (execInfo != null && result.splitDiscoveryProbes() > 0) {
            execInfo.queryProfile().addSplitDiscoveryProbes(result.splitDiscoveryProbes());
        }
        if (execInfo != null) {
            execInfo.queryProfile().foldPlanningIo(execInfo.externalPlanning());
        }
    }

    private static Releasable activatePlanningIo(EsqlExecutionInfo execInfo) {
        ExternalPlanningIo io = execInfo == null || execInfo.externalPlanning() == null ? null : execInfo.externalPlanning().planningIo();
        return ExternalPlanningIo.activate(io);
    }

    /**
     * Applies the coalescing floor to every external source in the plan. The floor is resolved through a supplier and
     * at most once per plan, because resolving it reads cluster state and thread-pool info while the overwhelming
     * majority of queries carry no external source that needs coalescing at all.
     */
    static PhysicalPlan coalesceSplits(PhysicalPlan plan, IntSupplier minGroupCount) {
        return coalesceSplits(plan, minGroupCount, List::of);
    }

    static PhysicalPlan coalesceSplits(PhysicalPlan plan, IntSupplier minGroupCount, Supplier<List<String>> affinityNodeIds) {
        boolean limitOnly = hasLimit(plan) && ExternalDistributionStrategy.hasReducingOperator(plan) == false;
        // externalCoalesceFloor never returns less than one, so zero is a safe "not yet resolved" marker.
        int[] resolvedFloor = new int[1];
        List<List<String>> resolvedAffinity = new ArrayList<>(1);
        return plan.transformUp(ExternalSourceExec.class, exec -> {
            if (exec.listingContinuation() != null && (limitOnly || exec.listingContinuation().reducing())) {
                return exec;
            }
            List<ExternalSplit> splits = exec.splits();
            if (SplitCoalescer.shouldCoalesce(splits.size()) == false) {
                return exec;
            }
            if (resolvedFloor[0] == 0) {
                resolvedFloor[0] = minGroupCount.getAsInt();
                resolvedAffinity.add(affinityNodeIds.get());
            }
            return exec.withSplits(SplitCoalescer.coalesce(splits, resolvedFloor[0], resolvedAffinity.getFirst()));
        });
    }

    private List<String> externalAffinityNodeIds(Configuration configuration) {
        if (useSoftAffinity(configuration.pragmas(), distributionAffinityEnabled) == false) {
            return List.of();
        }
        return eligibleNodeIds(clusterService.state().nodes());
    }

    private static List<String> eligibleNodeIds(DiscoveryNodes availableNodes) {
        List<DiscoveryNode> eligible = NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(availableNodes);
        List<String> ids = new ArrayList<>(eligible.size());
        for (DiscoveryNode node : eligible) {
            ids.add(node.getId());
        }
        return ids;
    }

    private int externalCoalesceFloor(Configuration configuration) {
        int taskConcurrency = configuration.pragmas().taskConcurrency(clusterService.getSettings());
        // Cap against the live esql_worker pool so the floor never creates more groups than there are
        // workers to drain them. Still needed when esql.worker.thread_pool_size is overridden below the
        // search-formula default. ThreadPool#info returns null for a pool this node did not register,
        // in which case there is no pool size to cap against and the pragma value stands on its own.
        ThreadPool.Info computePoolInfo = threadPool.info(EsqlPlugin.computePool());
        int effectiveConcurrency = computePoolInfo == null ? taskConcurrency : Math.min(taskConcurrency, computePoolInfo.getMax());
        return externalCoalesceFloor(effectiveConcurrency, clusterService.state().nodes());
    }

    /**
     * Nodes that can receive external splits now, excluding nodes that are still joining.
     */
    private DiscoveryNodes externalWorkers() {
        return externalWorkerReadiness.readyNodes(clusterService.state().nodes());
    }

    /** The eligible external workers of the current cluster state that may be given splits now, for a walk that ran out of them. */
    List<DiscoveryNode> readyExternalWorkers() {
        return NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(externalWorkers());
    }

    /**
     * Waits until {@code satisfied} holds, for a walk of external splits that ran out of workers; see
     * {@link ExternalWorkerReadiness#awaitEligibleWorker}, whose handle it returns.
     */
    Runnable awaitExternalWorker(BooleanSupplier satisfied, CancellableTask task, String what, ActionListener<Void> listener) {
        return externalWorkerReadiness.awaitEligibleWorker(satisfied, task, what, listener);
    }

    /**
     * The minimum number of coalesced groups to keep for an external scan, so read parallelism is not collapsed
     * to a single unit. It is the per-node driver cap ({@code task_concurrency}) times the number of eligible
     * remote workers: after distribution each worker receives about {@code task_concurrency} groups and runs that
     * many scan drivers. Index nodes contribute no remote external-scan capacity, so they are omitted. On an
     * index-only cluster the eligible-worker count is zero and is normalised to one, which holds the floor at
     * {@code task_concurrency}: the scan is about to run on the coordinator alone, and that one node still fills
     * {@code task_concurrency} scan drivers. Normalising the product instead would drop the floor to one and leave
     * the coordinator with fewer groups than it has drivers. {@link SplitCoalescer} clamps the result to the input
     * split count. The value is held at or above one (a degenerate {@code task_concurrency} of zero or below still
     * leaves the scan coalescible) and at or below {@link Integer#MAX_VALUE} on an implausibly wide cluster.
     *
     * <p>Deliberately counts the whole eligible cluster, joining nodes included ({@link ExternalWorkerReadiness}), even
     * for a scan that ends up staying local: coalescing runs before the distribution decision, and the group count is
     * itself an input to that decision ({@code AdaptiveStrategy} weighs splits against nodes). When eligible remote
     * workers exist, a local scan therefore gets more groups than its one node can occupy. That overshoot is harmless —
     * the groups become slices in a shared queue and the driver count is still capped at
     * {@code min(groupCount, task_concurrency)} — whereas undershooting would leave a distributable scan unable to fill
     * the cluster, including one that waited for a joining worker to be released.
     */
    static int externalCoalesceFloor(int taskConcurrency, DiscoveryNodes availableNodes) {
        int eligibleNodeCount = NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(availableNodes).size();
        return externalCoalesceFloor(taskConcurrency, eligibleNodeCount);
    }

    static int externalCoalesceFloor(int taskConcurrency, int eligibleNodeCount) {
        long floor = (long) taskConcurrency * Math.max(1, eligibleNodeCount);
        return (int) Math.max(1, Math.min(floor, Integer.MAX_VALUE));
    }

    /** The {@link QueryPragmas#EXTERNAL_DISTRIBUTION} value that keeps every external split on the coordinator. */
    static final String COORDINATOR_ONLY_DISTRIBUTION = "coordinator_only";
    /** The {@link QueryPragmas#EXTERNAL_DISTRIBUTION} value that enables HRW soft-affinity adaptive distribution. */
    static final String ADAPTIVE_AFFINITY_DISTRIBUTION = "adaptive_affinity";

    static boolean useSoftAffinity(QueryPragmas pragmas, boolean affinityEnabled) {
        String value = pragmas.externalDistribution();
        return switch (value) {
            case ADAPTIVE_AFFINITY_DISTRIBUTION -> true;
            case "", "adaptive" -> affinityEnabled;
            case COORDINATOR_ONLY_DISTRIBUTION, "round_robin", "weighted_round_robin" -> false;
            default -> affinityEnabled;
        };
    }

    static ExternalDistributionStrategy resolveExternalDistributionStrategy(QueryPragmas pragmas) {
        return resolveExternalDistributionStrategy(pragmas, false);
    }

    static ExternalDistributionStrategy resolveExternalDistributionStrategy(QueryPragmas pragmas, boolean affinityEnabled) {
        String value = pragmas.externalDistribution();
        return switch (value) {
            case "", "adaptive" -> new AdaptiveStrategy(affinityEnabled);
            case ADAPTIVE_AFFINITY_DISTRIBUTION -> new AdaptiveStrategy(true);
            case COORDINATOR_ONLY_DISTRIBUTION -> CoordinatorOnlyStrategy.INSTANCE;
            case "round_robin" -> new RoundRobinStrategy();
            case "weighted_round_robin" -> new WeightedRoundRobinStrategy();
            default -> {
                LOGGER.warn("unknown external_distribution pragma value [{}]; falling back to adaptive", value);
                yield new AdaptiveStrategy(affinityEnabled);
            }
        };
    }

    /**
     * Whether every eligible external worker has just joined and is still held back ({@link ExternalWorkerReadiness}), so
     * there is nobody to distribute external splits over for now. False with a ready worker, and with no eligible worker
     * at all, in which case the scan stays on the coordinator as it always has. Never true on a coordinator that is itself
     * an eligible worker, which is never held back.
     *
     * @param ready the nodes less those held back, computed from {@code nodes}
     */
    static boolean allExternalWorkersJoining(DiscoveryNodes nodes, UnaryOperator<DiscoveryNodes> ready) {
        return NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(ready.apply(nodes)).isEmpty()
            && NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(nodes).isEmpty() == false;
    }

    /** Whether the query asked for its external splits to be read on the coordinator, so no worker is waited for. */
    static boolean pinnedToCoordinator(QueryPragmas pragmas) {
        return COORDINATOR_ONLY_DISTRIBUTION.equals(pragmas.externalDistribution());
    }

    /**
     * Whether Phase-2 should list one page and return a resume. LIMIT-only queries that stay on the
     * coordinator (adaptive or {@code coordinator_only}) can page, including {@code WHERE | LIMIT}.
     * A reducing operator ({@code STATS}, {@code SORT}/{@code TopN}, {@code LIMIT BY}) stays eager
     * unless {@link #requestPagedListing(PhysicalPlan, QueryPragmas, DiscoveryNodes, DiscoveryNode, FormatReaderRegistry, TransportVersion)
     * the overload} is used with {@code external_paged_reducers} and a coordinator-only or
     * broker-supported multi-node scan. A distributing pragma stays eager.
     */
    static boolean requestPagedListing(PhysicalPlan plan, QueryPragmas pragmas) {
        return requestPagedListing(plan, pragmas, DiscoveryNodes.EMPTY_NODES, null, null, TransportVersion.current());
    }

    /**
     * Whether Phase-2 should list one page and return a resume, gating multi-node paged reducers on
     * {@code plannedFor} supporting {@link DynamicSplitSourceRef#ESQL_EXTERNAL_SPLIT_BROKER}.
     * Pure: cluster state is passed in, not read here.
     * <p>
     * LIMIT-only is unchanged from {@link #requestPagedListing(PhysicalPlan, QueryPragmas)}. A reducing
     * plan pages only when {@code external_paged_reducers} is on, {@link #canSkipSplitDiscovery} is
     * false, and either the scan is guaranteed on the coordinator ({@link #pinnedToCoordinator} or
     * eligible workers ⊆ {local}) or {@link #multiNodePagedReducer} is true.
     * <p>
     * Eligible workers are the cluster-state set, joining nodes included. Using ready-only nodes
     * would treat a joining remote as "no worker" and page a reducing scan on the coordinator
     * instead of waiting to distribute.
     */
    public static boolean requestPagedListing(
        PhysicalPlan plan,
        QueryPragmas pragmas,
        DiscoveryNodes externalWorkers,
        @Nullable DiscoveryNode localNode,
        @Nullable FormatReaderRegistry formatReaderRegistry,
        TransportVersion plannedFor
    ) {
        String value = pragmas.externalDistribution();
        if ("round_robin".equals(value) || "weighted_round_robin".equals(value)) {
            return false;
        }
        if (ExternalDistributionStrategy.hasReducingOperator(plan)) {
            if (pragmas.externalPagedReducers() == false || canSkipSplitDiscovery(plan, formatReaderRegistry)) {
                return false;
            }
            if (coordinatorOnlyScan(pragmas, externalWorkers, localNode)) {
                return true;
            }
            return multiNodePagedReducer(plan, pragmas, externalWorkers, localNode, formatReaderRegistry, plannedFor);
        }
        return hasLimit(plan);
    }

    /**
     * Whether {@code plan} should run via a coordinator-owned {@link ExternalSplitBroker} with
     * work-stealing multi-node pull workers. Restricted to {@code STATS} and {@code LIMIT BY}
     * plans (preserving prior eligibility regardless of exchange placement), or {@code TopN} and
     * {@code TopNBy} plans whose reduction runs in the data-node subtree below a collapsible
     * {@link ExchangeExec}, single external source, no ES indices, no {@code writesInto},
     * adaptive/default distribution, and all participating nodes supporting
     * {@link DynamicSplitSourceRef#ESQL_EXTERNAL_SPLIT_BROKER} (plus
     * {@link DynamicSplitSourceRef#ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL} when {@code TopN} or
     * {@code TopNBy} runs in the data-node subtree).
     */
    static boolean multiNodePagedReducer(
        PhysicalPlan plan,
        QueryPragmas pragmas,
        DiscoveryNodes externalWorkers,
        @Nullable DiscoveryNode localNode,
        @Nullable FormatReaderRegistry formatReaderRegistry,
        TransportVersion plannedFor
    ) {
        String extDist = pragmas.externalDistribution();
        if ("".equals(extDist) == false && "adaptive".equals(extDist) == false && ADAPTIVE_AFFINITY_DISTRIBUTION.equals(extDist) == false) {
            return false;
        }
        if (pragmas.externalPagedReducers() == false
            || coordinatorOnlyScan(pragmas, externalWorkers, localNode)
            || plannedFor == null
            || plannedFor.supports(DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER) == false
            || canSkipSplitDiscovery(plan, formatReaderRegistry)
            || hasCollapsibleExternalExchange(plan) == false
            || hasSpeculativeContinuation(plan)
            || DataNodeComputeHandler.writesInto(plan)) {
            return false;
        }
        MultiNodePlanFacts facts = new MultiNodePlanFacts();
        collectMultiNodePlanFacts(plan, false, facts);
        if (facts.hasEs || facts.externalSources != 1 || (facts.hasStatsOrLimitBy == false && facts.hasTopNUnderExchange == false)) {
            return false;
        }
        return facts.hasTopNUnderExchange == false || plannedFor.supports(DynamicSplitSourceRef.ESQL_EXTERNAL_SPLIT_BROKER_RANKED_PULL);
    }

    private static final class MultiNodePlanFacts {
        int externalSources;
        boolean hasEs;
        boolean hasStatsOrLimitBy;
        boolean hasTopNUnderExchange;
    }

    private static void collectMultiNodePlanFacts(PhysicalPlan node, boolean underExchange, MultiNodePlanFacts facts) {
        boolean nextUnderExchange = underExchange;
        if (node instanceof ExchangeExec) {
            nextUnderExchange = true;
        } else if (node instanceof ExternalSourceExec) {
            facts.externalSources++;
        } else if (node instanceof EsQueryExec) {
            facts.hasEs = true;
        } else if (node instanceof AggregateExec || node instanceof LimitByExec) {
            facts.hasStatsOrLimitBy = true;
        } else if (underExchange && (node instanceof TopNExec || node instanceof TopNByExec)) {
            facts.hasTopNUnderExchange = true;
        } else if (node instanceof FragmentExec fragment) {
            final boolean inExchange = underExchange;
            fragment.fragment().forEachDown(LogicalPlan.class, logical -> {
                if (logical instanceof ExternalRelation) {
                    facts.externalSources++;
                } else if (logical instanceof EsRelation) {
                    facts.hasEs = true;
                } else if (logical instanceof Aggregate || logical instanceof LimitBy) {
                    facts.hasStatsOrLimitBy = true;
                } else if (inExchange && (logical instanceof TopN || logical instanceof TopNBy)) {
                    facts.hasTopNUnderExchange = true;
                }
            });
        }
        for (PhysicalPlan child : node.children()) {
            collectMultiNodePlanFacts(child, nextUnderExchange, facts);
        }
    }

    private static void forEachExternalSource(PhysicalPlan plan, BiConsumer<ExternalSourceExec, ExternalRelation> consumer) {
        plan.forEachDown(PhysicalPlan.class, node -> {
            if (node instanceof ExternalSourceExec exec) {
                consumer.accept(exec, null);
            } else if (node instanceof FragmentExec fragment) {
                fragment.fragment().forEachDown(ExternalRelation.class, rel -> consumer.accept(null, rel));
            }
        });
    }

    private static PhysicalPlan transformExternalSources(
        PhysicalPlan plan,
        UnaryOperator<ExternalSourceExec> execTransform,
        UnaryOperator<ExternalRelation> relTransform
    ) {
        return plan.transformDown(PhysicalPlan.class, node -> {
            if (node instanceof ExternalSourceExec exec) {
                return execTransform.apply(exec);
            }
            if (node instanceof FragmentExec fragment) {
                return fragment.withFragment(fragment.fragment().transformDown(ExternalRelation.class, relTransform));
            }
            return node;
        });
    }

    /**
     * Stamps {@link ListingContinuation#reducing()} on discovered sources so the scan fragment,
     * which has no AggregateExec, still starts low-water refill. The request pragma is not this
     * signal: unpushed WHERE | LIMIT also pages with {@code pushedLimit == NO_LIMIT}.
     */
    static PhysicalPlan stampReducingContinuations(PhysicalPlan originalPlan, PhysicalPlan discovered) {
        if (ExternalDistributionStrategy.hasReducingOperator(originalPlan) == false) {
            return discovered;
        }
        return discovered.transformDown(ExternalSourceExec.class, exec -> stampReducingContinuation(true, exec));
    }

    static ExternalSourceExec stampReducingContinuation(boolean reducing, ExternalSourceExec exec) {
        if (reducing == false) {
            return exec;
        }
        ListingContinuation continuation = exec.listingContinuation();
        if (continuation == null || continuation.reducing()) {
            return exec;
        }
        return exec.withListingContinuation(continuation.withReducing(true));
    }

    /**
     * True when every eligible external worker is the local node (or there is none), so a reducing
     * scan cannot leave this coordinator. Pass the cluster-state nodes, not the ready subset:
     * joining remotes still mean the scan is not guaranteed local. {@code localNode == null} is
     * not coordinator-only unless the query pinned {@code coordinator_only}.
     */
    static boolean coordinatorOnlyScan(QueryPragmas pragmas, DiscoveryNodes externalWorkers, @Nullable DiscoveryNode localNode) {
        if (pinnedToCoordinator(pragmas)) {
            return true;
        }
        if (localNode == null) {
            return false;
        }
        String localId = localNode.getId();
        for (DiscoveryNode node : NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(externalWorkers)) {
            if (localId.equals(node.getId()) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasLimit(PhysicalPlan plan) {
        return plan.anyMatch(
            n -> n instanceof LimitExec || (n instanceof FragmentExec fragment && fragment.fragment().anyMatch(Limit.class::isInstance))
        );
    }

    /**
     * Paged LIMIT keeps provider listing order. {@link SplitCoalescer} otherwise sorts
     * largest-first, so a dense filter on the first listed file opened 21–25 files.
     * Eager LIMIT (including implicit 1000) still coalesces. {@link #coalesceSplits}
     * applies this per {@link ExternalSourceExec}: a continuation on one source does
     * not skip coalescing another.
     */
    static boolean keepListingOrder(PhysicalPlan plan) {
        return hasListingContinuation(plan) && hasLimit(plan) && ExternalDistributionStrategy.hasReducingOperator(plan) == false;
    }

    /** True when any relation or exec on {@code plan} still holds a paged-listing resume. */
    static boolean hasListingContinuation(PhysicalPlan plan) {
        boolean[] found = { false };
        forEachExternalSource(plan, (exec, rel) -> {
            if ((exec != null && exec.listingContinuation() != null) || (rel != null && rel.listingContinuation() != null)) {
                found[0] = true;
            }
        });
        return found[0];
    }

    /**
     * True when any relation or exec on {@code plan} holds a continuation whose fan-out coordinator
     * was started with speculative slot look-ahead enabled.
     */
    static boolean hasSpeculativeContinuation(PhysicalPlan plan) {
        boolean[] speculative = { false };
        forEachExternalSource(plan, (exec, rel) -> {
            ListingContinuation cont = exec != null ? exec.listingContinuation() : rel.listingContinuation();
            if (cont != null && FileSplitProvider.hasSpeculativeLookAhead(cont.resume().fanOut())) {
                speculative[0] = true;
            }
        });
        return speculative[0];
    }

    /**
     * CPU-only distribution after splits are already collected. Must not perform object-store IO.
     */
    ExternalDistributionResult applyExternalDistributionStrategy(
        CollectedSplits collected,
        Configuration configuration,
        SiblingPlacement placement,
        boolean multiNodePaged
    ) {
        return applyExternalDistributionStrategy(
            collected,
            configuration,
            placement,
            multiNodePaged,
            clusterService.localNode().getId(),
            readyExternalWorkers(),
            externalWorkers(),
            distributionAffinityEnabled
        );
    }

    static ExternalDistributionResult applyExternalDistributionStrategy(
        CollectedSplits collected,
        Configuration configuration,
        SiblingPlacement placement,
        boolean multiNodePaged,
        String localNodeId,
        List<DiscoveryNode> readyWorkers,
        DiscoveryNodes externalWorkers
    ) {
        return applyExternalDistributionStrategy(
            collected,
            configuration,
            placement,
            multiNodePaged,
            localNodeId,
            readyWorkers,
            externalWorkers,
            false
        );
    }

    static ExternalDistributionResult applyExternalDistributionStrategy(
        CollectedSplits collected,
        Configuration configuration,
        SiblingPlacement placement,
        boolean multiNodePaged,
        String localNodeId,
        List<DiscoveryNode> readyWorkers,
        DiscoveryNodes externalWorkers,
        boolean affinityEnabled
    ) {
        // Fragment-path discovery may have rewritten exhaustively-pruned relations to FileList.EMPTY; use the
        // rewritten plan from here on so the empty-splits (coordinator-local) and distributed paths both read nothing
        // for those relations instead of scanning the whole dataset only to have a downstream row filter drop it all.
        PhysicalPlan resolvedPlan = collected.plan();
        List<ExternalSplit> externalSplits = collected.splits();
        // A continuation stays on this node unless multiNodePaged is true, it did not start speculative
        // look-ahead, and remote workers are ready.
        if (hasListingContinuation(resolvedPlan)) {
            if (multiNodePaged && hasSpeculativeContinuation(resolvedPlan) == false) {
                if (readyWorkers.isEmpty() == false
                    && (readyWorkers.size() > 1 || localNodeId.equals(readyWorkers.getFirst().getId()) == false)) {
                    boolean keepSiblingStride = externalSplits.size() < readyWorkers.size() && placement.count() > 1;
                    final ExternalDistributionPlan distributionPlan;
                    if (useSoftAffinity(configuration.pragmas(), affinityEnabled) && keepSiblingStride == false) {
                        boolean allHaveSize = true;
                        for (ExternalSplit split : externalSplits) {
                            if (split.estimatedSizeInBytes() < 0) {
                                allHaveSize = false;
                                break;
                            }
                        }
                        distributionPlan = new ExternalDistributionPlan(
                            RendezvousSplitAssigner.assign(externalSplits, readyWorkers, allHaveSize),
                            true
                        );
                    } else {
                        distributionPlan = RoundRobinStrategy.assignRoundRobin(
                            externalSplits,
                            readyWorkers,
                            placement.stride(externalSplits.size(), readyWorkers.size())
                        );
                    }
                    LOGGER.debug(
                        "external distribution: distributing {} initial splits across {} nodes for paged reducer",
                        externalSplits.size(),
                        distributionPlan.nodeAssignments().size()
                    );
                    return new ExternalDistributionResult(resolvedPlan, distributionPlan, List.of());
                }
            }
            ExternalDistributionResult local = placeCoordinatorScan(resolvedPlan, externalSplits, localNodeId);
            if (local.distributionPlan() != null
                && local.distributionPlan().nodeAssignments().keySet().equals(Set.of(localNodeId)) == false) {
                assert false : "paged listing continuation cannot be distributed";
                return localExternalScanResult(resolvedPlan, externalSplits, localNodeId);
            }
            return local;
        }
        if (externalSplits.isEmpty()) {
            return new ExternalDistributionResult(collapseExternalSourceExchanges(resolvedPlan), null, List.of());
        }

        ExternalDistributionStrategy strategy = resolveExternalDistributionStrategy(configuration.pragmas(), affinityEnabled);
        ExternalDistributionContext context = new ExternalDistributionContext(
            resolvedPlan,
            externalSplits,
            externalWorkers,
            configuration.pragmas(),
            placement
        );

        ExternalDistributionPlan distributionPlan = strategy.planDistribution(context);
        if (distributionPlan.distributed()) {
            LOGGER.debug(
                "external distribution: distributing {} splits across {} nodes",
                externalSplits.size(),
                distributionPlan.nodeAssignments().size()
            );
            return new ExternalDistributionResult(resolvedPlan, distributionPlan, List.of());
        }

        return localExternalScanResult(resolvedPlan, externalSplits, localNodeId);
    }

    /**
     * Coordinator placement that still self-assigns a gather-boundary continuation when the first
     * page planned zero splits. Without a continuation, empty splits collapse as they always have.
     */
    static ExternalDistributionResult placeCoordinatorScan(
        PhysicalPlan resolvedPlan,
        List<ExternalSplit> externalSplits,
        String localNodeId
    ) {
        if (hasListingContinuation(resolvedPlan) == false && externalSplits.isEmpty()) {
            return new ExternalDistributionResult(collapseExternalSourceExchanges(resolvedPlan), null, List.of());
        }
        return localExternalScanResult(resolvedPlan, externalSplits, localNodeId);
    }

    /**
     * Coordinator-local placement after a strategy returned {@code LOCAL}. A gather-boundary plan
     * with more than one split, or with a listing continuation (including 0 or 1 splits), is
     * self-assigned on the coordinator so the exchange stays in place; everything else is collapsed
     * onto local drivers. The coordinator is not added to the worker list to reach this path --
     * {@code LOCAL} already means "run here".
     */
    static ExternalDistributionResult localExternalScanResult(
        PhysicalPlan resolvedPlan,
        List<ExternalSplit> externalSplits,
        String localNodeId
    ) {
        // Staying local but a gather is required: preserve the exchange and run the partial-aggregation stage on the local
        // (coordinator) node via the same path the distributed modes use, so the parallel per-group drivers are gathered into a
        // single final aggregation. Collapsing here instead would drop the gather boundary and emit one row per split group.
        // Restricted to plans that actually hold an operator unsafe to replicate per driver: a collapsed scan is the cheaper
        // path (no exchange, no self transport hop), and it stays correct for everything else — notably a limit-only plan,
        // where all drivers share one Limiter. Widening this would reroute queries that were never broken.
        // A listing continuation always self-assigns when a gather is required, including 0 or 1 splits:
        // collapsing would drop the exchange and emit one partial row per driver as later pages arrive.
        boolean selfAssign = ExternalDistributionStrategy.needsGatherBoundary(resolvedPlan)
            && hasCollapsibleExternalExchange(resolvedPlan)
            && (hasListingContinuation(resolvedPlan) || externalSplits.size() > 1);
        if (selfAssign) {
            ExternalDistributionPlan localNodePlan = new ExternalDistributionPlan(Map.of(localNodeId, externalSplits), true);
            return new ExternalDistributionResult(resolvedPlan, localNodePlan, List.of());
        }

        return new ExternalDistributionResult(collapseExternalSourceExchanges(resolvedPlan), null, externalSplits);
    }

    /**
     * Whether this data-node request is an external scan, including a 0-split first page that still
     * holds a listing continuation, the serialized {@code pagedListing} flag, or a
     * {@link DynamicSplitSourceRef} pointing back to the coordinator's split broker. Empty shards plus
     * empty splits without any of those is not external and follows the indexed path.
     */
    static boolean isExternalSourceCompute(
        List<ExternalSplit> splits,
        PhysicalPlan plan,
        @Nullable DynamicSplitSourceRef dynamicSplitSourceRef
    ) {
        return splits.isEmpty() == false || hasPagedListing(plan) || dynamicSplitSourceRef != null;
    }

    /**
     * True when any relation or exec on {@code plan} still holds a paged-listing resume, or the
     * serialized {@code pagedListing} flag that survives a hop which dropped the resume object.
     */
    static boolean hasPagedListing(PhysicalPlan plan) {
        boolean[] found = { false };
        forEachExternalSource(plan, (exec, rel) -> {
            if ((exec != null && (exec.pagedListing() || exec.listingContinuation() != null))
                || (rel != null && (rel.pagedListing() || rel.listingContinuation() != null))) {
                found[0] = true;
            }
        });
        return found[0];
    }

    /** Clears {@code listingContinuation} and {@code pagedListing} across both execs and fragment relations. */
    static PhysicalPlan withoutPagedListing(PhysicalPlan plan) {
        return transformExternalSources(plan, ExternalSourceExec::withoutPagedListing, ExternalRelation::withoutPagedListing);
    }

    private record ListingSource(ListingContinuation continuation, String sourceType) {}

    private static List<ListingSource> extractListingSources(PhysicalPlan plan) {
        List<ListingSource> sources = new ArrayList<>();
        forEachExternalSource(plan, (exec, rel) -> {
            if (exec != null && exec.listingContinuation() != null) {
                sources.add(new ListingSource(exec.listingContinuation(), exec.sourceType()));
            } else if (rel != null && rel.listingContinuation() != null) {
                sources.add(new ListingSource(rel.listingContinuation(), rel.sourceType()));
            }
        });
        return sources;
    }

    /**
     * Fail closed when paging was requested and the continuation is gone. A serialized hop drops
     * the coordinator-only continuation but keeps {@code pagedListing}; scanning that plan would
     * return page 1 only. {@code sendLocalRequest} passes the same object, so the live hop still
     * has the continuation; this is the backstop if transport starts copying the request. No
     * session registry.
     */
    static void requirePagedListingHasContinuation(PhysicalPlan plan) {
        if (hasPagedListing(plan) && hasListingContinuation(plan) == false) {
            throw new IllegalStateException(
                "paged listing flag is set but the continuation is missing; refusing to run a page-1-only scan"
            );
        }
    }

    /**
     * Fail closed when the incoming plan asked for paging and local planning dropped the
     * continuation. Covers a live hop whose continuation {@code localPlan} stripped, and a
     * serialized hop whose incoming plan already has only the flag.
     */
    static void requireListingContinuationAfterLocalPlan(PhysicalPlan incoming, PhysicalPlan planned) {
        if (hasPagedListing(incoming) && hasListingContinuation(planned) == false) {
            throw new IllegalStateException(
                "paged listing continuation was dropped during local planning; refusing to run a page-1-only scan"
            );
        }
    }

    static boolean hasNonEmptyExternalSplits(ExternalDistributionResult result) {
        return result.coordinatorSplits().isEmpty() == false || result.distributionPlan() != null;
    }

    /**
     * Whether a non-empty external scan reads on the coordinator rather than on remote workers. Both
     * coordinator-local shapes count: splits collapsed onto local drivers, and the gather-boundary
     * self-assignment that keeps the exchange in place but still reads here.
     */
    static boolean runsExternalScanLocally(ExternalDistributionResult result, String localNodeId) {
        if (result.coordinatorSplits().isEmpty() == false) {
            return true;
        }
        ExternalDistributionPlan plan = result.distributionPlan();
        return plan != null && plan.nodeAssignments().keySet().equals(Set.of(localNodeId));
    }

    /**
     * Logs at most once per top-level request when an index node reads an external scan itself. An index node
     * that coordinates and hands the scan to eligible workers is the normal split-role path and is not logged;
     * this fires whenever the selected placement keeps the read on the coordinator, including an explicit or
     * adaptive local placement and the fallback when no worker is eligible. Such execution is allowed -- this is
     * visibility for a transition-state routing choice, not a placement violation.
     */
    static void warnIndexCoordinatorOnce(DiscoveryNode localNode, AtomicBoolean alreadyWarned) {
        if (localNode.hasRole(DiscoveryNodeRole.INDEX_ROLE.roleName()) && alreadyWarned.compareAndSet(false, true)) {
            LOGGER.warn(
                "index node [{}] is running an external ES|QL scan locally; this is expected only as a transition state",
                localNode.getId()
            );
        }
    }

    static Runnable newIndexCoordinatorWarningCallback(DiscoveryNode localNode) {
        // Only an index node can ever warn, and the role set is fixed for the lifetime of the node. Skipping the
        // per-request state for every other node keeps the callback off the allocation path of the common query.
        if (localNode.hasRole(DiscoveryNodeRole.INDEX_ROLE.roleName()) == false) {
            return () -> {};
        }
        AtomicBoolean alreadyWarned = new AtomicBoolean();
        return () -> warnIndexCoordinatorOnce(localNode, alreadyWarned);
    }

    /**
     * Bundles the (possibly rewritten) plan produced by split discovery with the splits collected from it.
     *
     * @param plannedFor the minimum transport version the splits were shaped for: a worker below it is not given them
     */
    record CollectedSplits(PhysicalPlan plan, List<ExternalSplit> splits, TransportVersion plannedFor) {}

    record ExternalDistributionResult(PhysicalPlan plan, ExternalDistributionPlan distributionPlan, List<ExternalSplit> coordinatorSplits) {
        boolean isDistributed() {
            return distributionPlan != null && distributionPlan.distributed();
        }
    }

    /**
     * Fragment-path footer/probe IO must not run on
     * {@code SEARCH}; this returns immediately and completes {@code listener} when collection is done.
     */
    private void collectExternalSplitsAsync(
        PhysicalPlan plan,
        Configuration configuration,
        EsqlExecutionInfo execInfo,
        BooleanSupplier isCancelled,
        ExternalPlanningReservation.Run run,
        TransportVersion plannedFor,
        ActionListener<CollectedSplits> listener
    ) {
        List<ExternalSplit> splits = new ArrayList<>();
        plan.forEachDown(ExternalSourceExec.class, exec -> splits.addAll(exec.splits()));
        if (splits.isEmpty() == false) {
            listener.onResponse(new CollectedSplits(dropCopiedListingState(plan), splits, plannedFor));
            return;
        }
        if (canSkipSplitDiscovery(plan, formatReaderRegistry)) {
            recordExternalWarmAggregates(execInfo, plan);
            listener.onResponse(new CollectedSplits(plan, splits, plannedFor));
            return;
        }
        DiscoveryNodes nodes = clusterService.state().nodes();
        DiscoveryNode localNode = clusterService.localNode();
        QueryPragmas pragmas = configuration.pragmas();
        boolean allowSpeculativeLookAhead = multiNodePagedReducer(
            plan,
            pragmas,
            nodes,
            localNode,
            formatReaderRegistry,
            plannedFor
        ) == false;
        discoverSplitsFromFragmentsAsync(
            plan,
            splits,
            maxRecordBytes(configuration),
            execInfo,
            isCancelled,
            run,
            pragmas.taskConcurrency(clusterService.getSettings()),
            requestPagedListing(plan, pragmas, nodes, localNode, formatReaderRegistry, plannedFor),
            ExternalDistributionStrategy.hasReducingOperator(plan),
            allowSpeculativeLookAhead,
            plannedFor,
            ActionListener.wrap(rewritten -> {
                if (hasListingContinuation(rewritten) == false && SplitCoalescer.shouldCoalesce(splits.size())) {
                    List<ExternalSplit> coalesced = SplitCoalescer.coalesce(
                        splits,
                        externalCoalesceFloor(configuration),
                        externalAffinityNodeIds(configuration)
                    );
                    splits.clear();
                    splits.addAll(coalesced);
                }
                listener.onResponse(new CollectedSplits(rewritten, splits, plannedFor));
            }, listener::onFailure)
        );
    }

    /**
     * Records, on the query profile, that the warm short-circuit fired for this plan — counting the
     * external-relation aggregate fragments that were served from statistics rather than scanned. Only
     * invoked when {@link #canSkipSplitDiscovery} returned {@code true}, so every {@link ExternalRelation}
     * fragment is an ungrouped {@code Aggregate -> ExternalRelation} the optimizer will fold to constants.
     */
    private static void recordExternalWarmAggregates(EsqlExecutionInfo execInfo, PhysicalPlan plan) {
        if (execInfo == null) {
            return;
        }
        int[] warm = { 0 };
        plan.forEachDown(FragmentExec.class, fragment -> {
            if (fragment.fragment() instanceof Aggregate agg && agg.groupings().isEmpty() && agg.child() instanceof ExternalRelation) {
                warm[0]++;
            }
        });
        if (warm[0] > 0) {
            execInfo.queryProfile().addExternalWarmAggregates(warm[0]);
        }
    }

    /**
     * Returns {@code true} when split discovery (Phase 2 footer reads) can be skipped because
     * every fragment in {@code plan} that references an {@link ExternalRelation} is a pure
     * ungrouped {@link Aggregate} directly over that relation, the relation's
     * {@code sourceMetadata} already contains complete (non-partial) statistics, and the
     * fragment's aggregate functions are metadata-pushable for that source's format reader
     * (i.e. {@link AggregatePushdownSupport#canPushAggregates} returns {@code YES}).
     * <p>
     * When eligible, the local physical optimizer uses {@code sourceMetadata} statistics to
     * evaluate the aggregates (COUNT/MIN/MAX) without reading any data files. Skipping
     * discovery for non-pushable aggregates (e.g. {@code SUM}, {@code AVG}) would force the
     * data node to fall back to a single-path read with no slice queue, which is typically
     * less parallel than per-row-group splits — hence the explicit pushability check.
     * <p>
     * This method is conservative: if the registry has no reader for the source type, if any
     * fragment containing an {@link ExternalRelation} does not match the
     * {@code Aggregate -> ExternalRelation} shape, or if any required statistic is missing,
     * it returns {@code false} so that normal split discovery proceeds.
     */
    public static boolean canSkipSplitDiscovery(PhysicalPlan plan, FormatReaderRegistry formatReaderRegistry) {
        boolean[] foundAny = { false };
        boolean[] allCanSkip = { true };

        plan.forEachDown(FragmentExec.class, fragment -> {
            LogicalPlan logical = fragment.fragment();
            if (logical instanceof Aggregate agg && agg.groupings().isEmpty() && agg.child() instanceof ExternalRelation ext) {
                foundAny[0] = true;
                if (canSkipForAggregateOverExternal(agg, ext, formatReaderRegistry) == false) {
                    allCanSkip[0] = false;
                }
            } else if (logical.anyMatch(ExternalRelation.class::isInstance)) {
                // External relation exists but not in the simple Aggregate -> ExternalRelation pattern.
                // Cannot skip split discovery for this fragment.
                foundAny[0] = true;
                allCanSkip[0] = false;
            }
        });

        return foundAny[0] && allCanSkip[0];
    }

    /**
     * Returns {@code true} when the given ungrouped {@code Aggregate} over an
     * {@link ExternalRelation} can rely solely on {@code sourceMetadata} statistics — i.e.
     * stats are complete and every aggregate function is metadata-pushable for the source's
     * format reader.
     */
    private static boolean canSkipForAggregateOverExternal(Aggregate agg, ExternalRelation ext, FormatReaderRegistry registry) {
        if (ext.listingContinuation() != null) {
            return false;
        }
        Map<String, Object> meta = ext.metadata().sourceMetadata();
        if (meta == null
            || meta.containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT) == false
            || Boolean.TRUE.equals(meta.get(SourceStatisticsSerializer.STATS_PARTIAL))) {
            return false;
        }
        if (registry == null) {
            return false;
        }
        FormatReader formatReader = registry.findByName(ext.sourceType());
        if (formatReader == null) {
            return false;
        }
        AggregatePushdownSupport support = formatReader.aggregatePushdownSupport();
        if (support == AggregatePushdownSupport.UNSUPPORTED) {
            return false;
        }
        List<Expression> aggFunctions = ExternalSourceAggregatePushdown.extractAggregateFunctions(agg.aggregates());
        // No aggregate functions to push (e.g. only literals): keep normal discovery.
        if (aggFunctions.isEmpty()) {
            return false;
        }
        if (support.canPushAggregates(aggFunctions, List.of()) != AggregatePushdownSupport.Pushability.YES) {
            return false;
        }
        // The type-level canPushAggregates check above is necessary but not sufficient: the fold rule
        // (PushStatsToExternalSource) additionally safe-misses when a column's statistics are unservable
        // (unharvested text column, poisoned/divergent extremum). If the gate skipped discovery while the fold
        // then bailed, the query would run a zero-split scan whose un-pruned union_by_name ColumnMapping trips
        // SchemaAdaptingIterator's width guard (the union_by_name zero-split servability guard). Mirror the fold's exact resolution:
        // on the skip path the fold's effectiveSplitStats() reduces to SplitStats.of(sourceMetadata) (splits are
        // empty and STATS_PARTIAL was excluded above), so probing the same map here guarantees that whenever the
        // gate skips discovery the fold can actually serve every aggregate from stats.
        SplitStats stats = SplitStats.of(meta);
        if (stats == null) {
            return false;
        }
        // Feed the same partition-column set the fold uses (read from serialized sourceMetadata, so it matches the
        // data-node fold): COUNT(partition_col) must safe-miss on both paths, or the gate skips discovery for a
        // fold that then bails -> the zero-split crash above.
        Set<String> pathDerivedColumns = SourceStatisticsSerializer.partitionColumnNames(meta);
        return ExternalSourceAggregatePushdown.canServeAllFromStats(
            agg.aggregates(),
            stats,
            support.appliesImplicitNullsForAbsentColumn(),
            pathDerivedColumns
        );
    }

    /**
     * Fragment-path discovery, synchronously. Not a production path: every query reaches the fragments through
     * {@link #discoverSplitsFromFragmentsAsync}, and this exists so tests can exercise what the two share -
     * {@code guardedRelations}, {@link #settledListing}, {@link #rewriteFragmentListing} - without standing up a
     * whole {@link ComputeService}.
     * <p>
     * Behaviour therefore does not belong here. A rule added to this and not to the async twin is a rule no query
     * runs, which has already happened once on this path: the bounded first attempt was written here first and had
     * to be threaded through the async entry before any query got faster.
     * <p>
     * {@code minTransportVersion} is the async twin's {@link #minTransportVersion()}: the oldest node that may read the
     * splits, so the same split shapes are planned as a query would get.
     */
    static PhysicalPlan discoverSplitsFromFragments(
        PhysicalPlan plan,
        List<ExternalSplit> splits,
        int maxRecordBytes,
        EsqlExecutionInfo execInfo,
        BooleanSupplier isCancelled,
        OperatorFactoryRegistry operatorFactoryRegistry,
        TransportVersion minTransportVersion
    ) {
        if (operatorFactoryRegistry == null) {
            return plan;
        }
        return plan.transformDown(FragmentExec.class, fragment -> {
            // What each relation carries once discovery has run - see settledListing. Identity is stable because
            // guardedRelations returns the relation instances living in the fragment tree, so the transformDown below
            // can swap them by reference.
            List<SettledListing> settled = new ArrayList<>();
            // Each relation is discovered with the Filter conjuncts that guard it inside the fragment. Lowering a
            // relation to a standalone ExternalSourceExec drops the surrounding plan, so those conjuncts have to be
            // recovered before the lowering or partition pruning never sees the predicate at all.
            for (SplitDiscoveryPhase.GuardedRelation guarded : SplitDiscoveryPhase.guardedRelations(fragment.fragment())) {
                SplitDiscoveryPhase.Result result;
                try (var ignored = activatePlanningIo(execInfo)) {
                    result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
                        guarded.relation().toPhysicalExec(),
                        operatorFactoryRegistry.sourceFactories(),
                        maxRecordBytes,
                        isCancelled,
                        guarded.filters(),
                        guarded.rowLimit(),
                        // No reservation reaches the synchronous path, which only tests take.
                        PlanningMemory.NONE,
                        0,
                        minTransportVersion,
                        guarded.filteredLimit()
                    );
                }
                if (result.plan() instanceof ExternalSourceExec withSplits) {
                    splits.addAll(withSplits.splits());
                    settled.add(settledListing(guarded.relation(), withSplits));
                }
                recordExternalScanStats(execInfo, result);
            }
            LogicalPlan rewrittenFragment = rewriteFragmentListing(fragment.fragment(), settled);
            if (rewrittenFragment == fragment.fragment()) {
                return fragment;
            }
            return fragment.withFragment(rewrittenFragment);
        });
    }

    private record FragmentWork(FragmentExec fragment, SplitDiscoveryPhase.GuardedRelation guarded) {}

    /**
     * Async fragment-path discovery. Completes without joining; IO runs on {@code esql_external_io}.
     */
    private void discoverSplitsFromFragmentsAsync(
        PhysicalPlan plan,
        List<ExternalSplit> splits,
        int maxRecordBytes,
        EsqlExecutionInfo execInfo,
        BooleanSupplier isCancelled,
        ExternalPlanningReservation.Run run,
        int taskConcurrency,
        boolean pagedListing,
        boolean reducingScan,
        boolean allowSpeculativeLookAhead,
        TransportVersion plannedFor,
        ActionListener<PhysicalPlan> listener
    ) {
        if (operatorFactoryRegistry == null) {
            listener.onResponse(plan);
            return;
        }
        List<FragmentWork> workItems = new ArrayList<>();
        plan.forEachDown(FragmentExec.class, fragment -> {
            for (SplitDiscoveryPhase.GuardedRelation guarded : SplitDiscoveryPhase.guardedRelations(fragment.fragment())) {
                workItems.add(new FragmentWork(fragment, guarded));
            }
        });
        if (workItems.isEmpty()) {
            listener.onResponse(plan);
            return;
        }
        Map<FragmentExec, List<SettledListing>> settled = new IdentityHashMap<>();
        Executor ioExecutor = ExternalIoExecutors.restoring(
            threadPool.executor(EsqlPlugin.externalBlobStorePool()),
            threadPool.getThreadContext().newRestorableContext(true),
            isCancelled
        );
        discoverFragmentWork(
            workItems,
            0,
            splits,
            settled,
            maxRecordBytes,
            execInfo,
            isCancelled,
            run,
            taskConcurrency,
            pagedListing,
            reducingScan,
            allowSpeculativeLookAhead,
            plannedFor,
            ioExecutor,
            ActionListener.wrap(ignored -> listener.onResponse(rewriteSettledFragments(plan, settled)), listener::onFailure)
        );
    }

    private void discoverFragmentWork(
        List<FragmentWork> workItems,
        int index,
        List<ExternalSplit> splits,
        Map<FragmentExec, List<SettledListing>> settled,
        int maxRecordBytes,
        EsqlExecutionInfo execInfo,
        BooleanSupplier isCancelled,
        ExternalPlanningReservation.Run run,
        int taskConcurrency,
        boolean pagedListing,
        boolean reducingScan,
        boolean allowSpeculativeLookAhead,
        TransportVersion plannedFor,
        Executor ioExecutor,
        ActionListener<Void> listener
    ) {
        if (index >= workItems.size()) {
            listener.onResponse(null);
            return;
        }
        FragmentWork work = workItems.get(index);
        try {
            chargeRelationFileCount(work.guarded().relation(), run);
        } catch (Exception e) {
            closeSettledContinuations(settled);
            listener.onFailure(e);
            return;
        }
        try (var ignored = activatePlanningIo(execInfo)) {
            SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                work.guarded().relation().toPhysicalExec(),
                operatorFactoryRegistry.sourceFactories(),
                maxRecordBytes,
                isCancelled,
                work.guarded().filters(),
                work.guarded().rowLimit(),
                discoveryMemory(run),
                taskConcurrency,
                plannedFor,
                work.guarded().filteredLimit(),
                pagedListing,
                reducingScan,
                allowSpeculativeLookAhead,
                ioExecutor,
                ActionListener.wrap(result -> {
                    try {
                        if (result.plan() instanceof ExternalSourceExec withSplits) {
                            withSplits = stampReducingContinuation(reducingScan, withSplits);
                            splits.addAll(withSplits.splits());
                            settled.computeIfAbsent(work.fragment(), k -> new ArrayList<>())
                                .add(settledListing(work.guarded().relation(), withSplits));
                        }
                        recordExternalScanStats(execInfo, result);
                    } catch (Exception e) {
                        SplitDiscoveryPhase.closeContinuations(result.plan());
                        closeSettledContinuations(settled);
                        listener.onFailure(e);
                        return;
                    }
                    Runnable next = () -> discoverFragmentWork(
                        workItems,
                        index + 1,
                        splits,
                        settled,
                        maxRecordBytes,
                        execInfo,
                        isCancelled,
                        run,
                        taskConcurrency,
                        pagedListing,
                        reducingScan,
                        allowSpeculativeLookAhead,
                        plannedFor,
                        ioExecutor,
                        listener
                    );
                    try {
                        ioExecutor.execute(next);
                    } catch (EsRejectedExecutionException e) {
                        closeSettledContinuations(settled);
                        listener.onFailure(e);
                    }
                }, e -> {
                    closeSettledContinuations(settled);
                    listener.onFailure(e);
                })
            );
        }
    }

    private static void closeSettledContinuations(Map<FragmentExec, List<SettledListing>> settled) {
        for (List<SettledListing> entries : settled.values()) {
            for (SettledListing entry : entries) {
                SplitDiscoveryPhase.closeContinuation(entry.listingContinuation());
            }
        }
    }

    private static PhysicalPlan rewriteSettledFragments(PhysicalPlan plan, Map<FragmentExec, List<SettledListing>> settled) {
        if (settled.isEmpty()) {
            return plan;
        }
        return plan.transformDown(FragmentExec.class, fragment -> {
            List<SettledListing> relations = settled.getOrDefault(fragment, List.of());
            LogicalPlan rewrittenFragment = rewriteFragmentListing(fragment.fragment(), relations);
            if (rewrittenFragment == fragment.fragment()) {
                return fragment;
            }
            return fragment.withFragment(rewrittenFragment);
        });
    }

    /**
     * Drops coordinator listing state once splits have been copied off an {@link ExternalSourceExec}.
     * The split list stays, so this is not an exhaustive prune.
     */
    static PhysicalPlan dropCopiedListingState(PhysicalPlan plan) {
        return plan.transformDown(ExternalSourceExec.class, exec -> {
            if (exec.splits().isEmpty()) {
                return exec;
            }
            return exec.withFileList(FileList.EMPTY).withSchemaMap(Map.of());
        });
    }

    /**
     * The listing a fragment relation carries once discovery has run. The top-level path gets this from
     * {@code SplitDiscoveryPhase.applyDiscoveryResult}, which sets it on the lowered exec; the fragment path lowers a
     * copy of the relation, so it has to carry the answer back to the relation itself.
     */
    private record SettledListing(
        ExternalRelation relation,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        ListingContinuation listingContinuation
    ) {}

    /**
     * What {@code relation} carries after discovery produced {@code discovered}.
     * <p>
     * Splits, when there are any, are the read path, so the listing and schema map go. Otherwise the relation carries
     * what discovery settled on, which {@code applyDiscoveryResult} already put on the exec: {@link FileList#EMPTY} for
     * an exhaustive prune, and for a fall-through the file set discovery listed for itself.
     * <p>
     * That last case is the one keeping the relation's own listing got wrong. When the schema's listing was a prefix,
     * the relation was handed that prefix, and discovery re-listed the dataset. Keeping the original then left the
     * fall-through reading the prefix - files the query's own listing may not contain, and fewer than it did - where
     * the top-level path read what discovery found.
     */
    private static SettledListing settledListing(ExternalRelation relation, ExternalSourceExec discovered) {
        // Continuation is copied even when splits exist: PlannerUtils.localPlan later stamps
        // coordinatorExternalSplits onto a new exec from ExternalRelation.toPhysicalExec, which
        // must still carry the resume. fileList still becomes EMPTY when splits exist.
        ListingContinuation continuation = discovered.listingContinuation();
        if (discovered.splits().isEmpty() == false) {
            return new SettledListing(relation, FileList.EMPTY, Map.of(), continuation);
        }
        return new SettledListing(relation, discovered.fileList(), discovered.schemaMap(), continuation);
    }

    private static LogicalPlan rewriteFragmentListing(LogicalPlan fragment, List<SettledListing> settled) {
        if (settled.isEmpty()) {
            return fragment;
        }
        return fragment.transformDown(ExternalRelation.class, relation -> {
            for (SettledListing candidate : settled) {
                if (candidate.relation() != relation) {
                    continue;
                }
                if (candidate.fileList() == relation.fileList()
                    && candidate.schemaMap() == relation.schemaMap()
                    && candidate.listingContinuation() == relation.listingContinuation()) {
                    return relation;
                }
                return relation.withFileList(candidate.fileList())
                    .withSchemaMap(candidate.schemaMap())
                    .withListingContinuation(candidate.listingContinuation());
            }
            return relation;
        });
    }

    private static int maxRecordBytes(Configuration configuration) {
        return Math.toIntExact(configuration.pragmas().maxRecordSize().getBytes());
    }

    static PhysicalPlan collapseExternalSourceExchanges(PhysicalPlan plan) {
        PhysicalPlan collapsed = plan.transformUp(ExchangeExec.class, exchange -> {
            return isCollapsibleExchange(exchange) ? exchange.child() : exchange;
        });
        return collapsed.transformUp(TopNExec.class, topN -> {
            if (topN.inputOrdering() != InputOrdering.NOT_SORTED && topN.child() instanceof FragmentExec) {
                return topN.withNonSortedInput();
            }
            return topN;
        });
    }

    /**
     * Whether the plan contains an {@link ExchangeExec} that {@link #collapseExternalSourceExchanges} would remove, i.e. an
     * exchange sitting directly above an external source. Such an exchange is the gather boundary between the parallel
     * partial-aggregation drivers and the single final-aggregation driver, so it must be preserved when the external source
     * runs with more than one split group.
     */
    static boolean hasCollapsibleExternalExchange(PhysicalPlan plan) {
        return plan.anyMatch(p -> p instanceof ExchangeExec exchange && isCollapsibleExchange(exchange));
    }

    /**
     * Whether {@code exchange} is one that sits directly above an external source — either a top-level
     * {@link ExternalSourceExec} or a {@link FragmentExec} wrapping an {@link ExternalRelation}. Both
     * {@link #collapseExternalSourceExchanges} and {@link #hasCollapsibleExternalExchange} use this predicate
     * so the two stay in sync: if either ever diverges, a multi-split-group STATS query would silently emit
     * one row per split group instead of a single merged row.
     */
    private static boolean isCollapsibleExchange(ExchangeExec exchange) {
        return exchange.child() instanceof ExternalSourceExec
            || (exchange.child() instanceof FragmentExec fragment && fragment.fragment().anyMatch(ExternalRelation.class::isInstance));
    }

    /**
     * Executes {@code physicalPlan} and collects its result pages on the coordinator.
     *
     * @param resultLimit limit on the collected result pages, or {@code null} for no limit. The execution fails as soon as the
     *                    pages exceed it, see {@link BoundedPageCollector}.
     */
    public void execute(
        String sessionId,
        CancellableTask rootTask,
        EsqlFlags flags,
        PhysicalPlan physicalPlan,
        Configuration configuration,
        FoldContext foldContext,
        EsqlExecutionInfo execInfo,
        PlanTimeProfile planTimeProfile,
        @Nullable SubPlanResultLimit resultLimit,
        ActionListener<Result> listener
    ) {
        assert ThreadPool.assertCurrentThreadPool(
            ThreadPool.Names.SYSTEM_READ,
            ThreadPool.Names.SEARCH,
            ThreadPool.Names.SEARCH_COORDINATION,
            // execute() is invoked downstream of EsqlSession's analyzed-plan callback, which may complete on the
            // external blob-store pool after ExternalSourceResolver dispatches resolution there.
            EsqlPlugin.externalBlobStorePool()
        );
        final SubPlan executionPlan;
        final Map<String, EsqlExecutionInfo.Cluster.Status> initialClusterStatuses;
        final Runnable warnIndexCoordinatorOnce = newIndexCoordinatorWarningCallback(clusterService.localNode());
        try {
            executionPlan = PlannerUtils.buildSubPlan(physicalPlan);
            // take a snapshot of the initial cluster statuses, this is the status after index resolutions,
            // and it will be checked before executing data node plan on remote clusters
            initialClusterStatuses = new HashMap<>(execInfo.clusterInfo.size());
            for (Map.Entry<String, EsqlExecutionInfo.Cluster> entry : execInfo.clusterInfo.entrySet()) {
                initialClusterStatuses.put(entry.getKey(), entry.getValue().getStatus());
            }
            execInfo.clearClustersReturningEvents();
            execInfo.capturePlanningClusterStatuses(initialClusterStatuses);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        final ActionListener<Result> dispatchListener = ActionListener.notifyOnce(listener);
        if (completeIfStopped(execInfo, physicalPlan, configuration, null, dispatchListener)) {
            return;
        }
        try {
            switch (executionPlan) {
                case SubPlan.Leaf leaf -> executePlan(
                    sessionId,
                    rootTask,
                    flags,
                    leaf.plan(),
                    configuration,
                    foldContext,
                    execInfo,
                    null,
                    dispatchListener,
                    null,
                    initialClusterStatuses,
                    planTimeProfile,
                    warnIndexCoordinatorOnce,
                    SiblingPlacement.SINGLE,
                    resultLimit
                );
                case SubPlan.Merge merge -> new SubPlansExecutor(
                    this,
                    exchangeService,
                    sessionId,
                    rootTask,
                    flags,
                    configuration,
                    foldContext,
                    execInfo,
                    initialClusterStatuses,
                    warnIndexCoordinatorOnce,
                    planTimeProfile,
                    merge,
                    resultLimit,
                    dispatchListener
                ).executePlan();
            }
        } catch (Exception e) {
            // executePlan does planning work outside its own try/catch (breakPlanBetweenCoordinatorAndDataNode, getIndices), so a
            // legitimate planning error lands here. SubPlansExecutor can also settle the listener from a finally and then throw out
            // of that same finally; notifyOnce drops that second completion.
            dispatchListener.onFailure(e);
        }
    }

    /**
     * Completes {@code listener} with an empty result when async STOP already landed, so the query does not
     * start discovery, register an exchange, or run drivers. Returns {@code true} when the caller must return.
     * <p>
     * Only the dispatch entry ({@link #execute}) and the post-discovery hop call this, and only when
     * {@link EsqlExecutionInfo#hasComputeStarted()} is still false. A later {@code execute()} for INLINE
     * STATS or a subquery must still run so STOP can cut live work instead of replacing in-flight pages
     * with an empty result.
     */
    static boolean completeIfStopped(
        EsqlExecutionInfo execInfo,
        PhysicalPlan plan,
        Configuration configuration,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        ActionListener<Result> listener
    ) {
        if (execInfo == null || execInfo.isStopped() == false || execInfo.hasComputeStarted()) {
            return false;
        }
        execInfo.markPartial();
        if (exchangeSinkSupplier == null) {
            execInfo.markEndQuery();
        }
        listener.onResponse(new Result(plan.output(), List.of(), null, configuration, DriverCompletionInfo.EMPTY, execInfo, null));
        return true;
    }

    /**
     * Runs one producer after split discovery, placing it with {@code placement} so sibling
     * UNION leaves rotate and hop instead of stacking on the coordinator.
     *
     * @param resultLimit limit on the result pages collected when {@code exchangeSinkSupplier} is {@code null}, or
     *                    {@code null} for no limit, see {@link BoundedPageCollector}
     */
    public void executePlan(
        String sessionId,
        CancellableTask rootTask,
        EsqlFlags flags,
        PhysicalPlan physicalPlan,
        Configuration configuration,
        FoldContext foldContext,
        EsqlExecutionInfo execInfo,
        String profileQualifier,
        ActionListener<Result> listener,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        Map<String, EsqlExecutionInfo.Cluster.Status> initialClusterStatuses,
        PlanTimeProfile planTimeProfile,
        Runnable warnIndexCoordinatorOnce,
        SiblingPlacement placement,
        @Nullable SubPlanResultLimit resultLimit
    ) {
        final long splitDiscoveryStart = System.nanoTime();
        ExternalPlanningReservation reservation = execInfo == null ? null : execInfo.externalPlanning();
        ExternalPlanningReservation.Run run = reservation == null ? null : reservation.openRun();
        ActionListener<Result> releasing = ActionListener.wrap(result -> {
            Releasables.close(run);
            listener.onResponse(result);
        }, e -> {
            Releasables.close(run);
            listener.onFailure(e);
        });
        // Capture the inbound ThreadContext before Phase-2 hops to esql_external_io / SDK
        // threads. Those completions have no security user; SEARCH's executor would then
        // preserve the empty context into runCompute. Same pattern as ExternalSourceResolver.
        ActionListener<CollectedSplits> afterDiscovery = restoreContextOnCompletion(ActionListener.wrap(collected -> {
            if (completeIfStopped(execInfo, collected.plan(), configuration, exchangeSinkSupplier, releasing)) {
                SplitDiscoveryPhase.closeContinuations(collected.plan());
                return;
            }
            // The discovery clock stops here: a wait for a worker below is not object-store time.
            final long discoveryEnd = System.nanoTime();
            final boolean multiNodePaged = multiNodePagedReducer(
                collected.plan(),
                configuration.pragmas(),
                clusterService.state().nodes(),
                clusterService.localNode(),
                formatReaderRegistry,
                collected.plannedFor()
            );
            final LongConsumer runAfterDiscovery = waitedNanos -> runOnSearch(
                () -> executePlanAfterDiscovery(
                    sessionId,
                    rootTask,
                    flags,
                    collected,
                    configuration,
                    foldContext,
                    execInfo,
                    profileQualifier,
                    releasing,
                    exchangeSinkSupplier,
                    initialClusterStatuses,
                    planTimeProfile,
                    warnIndexCoordinatorOnce,
                    splitDiscoveryStart + waitedNanos,
                    placement,
                    resultLimit,
                    multiNodePaged
                ),
                ActionListener.wrap(ignored -> {}, e -> {
                    SplitDiscoveryPhase.closeContinuations(collected.plan());
                    releasing.onFailure(e);
                })
            );
            final UnaryOperator<DiscoveryNodes> ready = externalWorkerReadiness::readyNodes;
            if (shouldAwaitExternalWorker(
                collected,
                configuration.pragmas(),
                clusterService.state().nodes(),
                clusterService.localNode(),
                formatReaderRegistry,
                ready,
                multiNodePaged
            ) == false) {
                runAfterDiscovery.accept(0L);
                return;
            }
            // Every worker has just joined: wait for one rather than scan on a coordinator that may be thin.
            externalWorkerReadiness.awaitEligibleWorker(
                () -> allExternalWorkersJoining(clusterService.state().nodes(), ready) == false,
                rootTask,
                "distributing [" + collected.splits().size() + "] external splits, session [" + sessionId + "]",
                ActionListener.wrap(ignored -> runAfterDiscovery.accept(System.nanoTime() - discoveryEnd), e -> {
                    SplitDiscoveryPhase.closeContinuations(collected.plan());
                    releasing.onFailure(e);
                })
            );
        }, releasing::onFailure), threadPool.getThreadContext());
        // Skip-path: no footer/probe scheduling. SEARCH inbound stays inline (sync-fast).
        if (operatorFactoryRegistry == null) {
            afterDiscovery.onResponse(new CollectedSplits(physicalPlan, List.of(), minTransportVersion()));
            return;
        }
        startPhase2OrSkip(physicalPlan, configuration, execInfo, rootTask::isCancelled, run, afterDiscovery);
    }

    /**
     * Runs phase-2 discovery, or returns the plan unchanged when {@link #canSkipSplitDiscovery} is true.
     * The skip path never charges survivor or split memory. {@code run} is closed by the compute execution
     * that opened it, not here.
     */
    void startPhase2OrSkip(
        PhysicalPlan physicalPlan,
        Configuration configuration,
        EsqlExecutionInfo execInfo,
        BooleanSupplier isCancelled,
        ExternalPlanningReservation.Run run,
        ActionListener<CollectedSplits> afterDiscovery
    ) {
        // read once, so that every split of the query is shaped for the version the dispatch then holds workers to
        final TransportVersion plannedFor = minTransportVersion();
        if (execInfo != null && execInfo.isStopped()) {
            afterDiscovery.onResponse(new CollectedSplits(physicalPlan, List.of(), plannedFor));
            return;
        }
        if (canSkipSplitDiscovery(physicalPlan, formatReaderRegistry)) {
            recordExternalWarmAggregates(execInfo, physicalPlan);
            afterDiscovery.onResponse(new CollectedSplits(physicalPlan, List.of(), plannedFor));
            return;
        }
        startSplitDiscovery(
            physicalPlan,
            configuration,
            execInfo,
            isCancelled,
            run,
            plannedFor,
            afterDiscovery.delegateFailureAndWrap(
                (l, splitPlan) -> collectExternalSplitsAsync(
                    splitPlan,
                    configuration,
                    execInfo,
                    isCancelled,
                    run,
                    plannedFor,
                    ActionListener.wrap(l::onResponse, e -> {
                        SplitDiscoveryPhase.closeContinuations(splitPlan);
                        l.onFailure(e);
                    })
                )
            )
        );
    }

    /**
     * Snapshots {@code threadContext} now and restores it when {@code listener} is invoked.
     * Phase-2 discovery completes on SDK/Netty threads that never had the inbound user;
     * restoring here means {@link #runOnSearch} submits to SEARCH with that user installed
     * so the SEARCH executor preserves it instead of an empty SDK context.
     */
    static <T> ActionListener<T> restoreContextOnCompletion(ActionListener<T> listener, ThreadContext threadContext) {
        return ContextPreservingActionListener.wrapPreservingContext(listener, threadContext);
    }

    /**
     * Runs {@code cpuWork} on {@code SEARCH}. Already-SEARCH callers run inline (no hop). Object-store IO
     * must already have finished: this hop is CPU only, not a wait for discovery.
     * <p>
     * The SEARCH executor snapshots {@link ThreadContext} at {@code execute} time. Callers hopping
     * from a non-ES thread must restore the inbound context first ({@link #restoreContextOnCompletion});
     * otherwise SEARCH preserves an empty context into {@code runCompute}.
     */
    static void runOnSearch(Executor searchExecutor, Runnable cpuWork, ActionListener<?> failureListener) {
        Runnable guarded = () -> {
            try {
                cpuWork.run();
            } catch (Exception e) {
                failureListener.onFailure(e);
            }
        };
        if (ThreadPool.Names.SEARCH.equals(EsExecutors.executorName(Thread.currentThread()))) {
            guarded.run();
            return;
        }
        try {
            searchExecutor.execute(guarded);
        } catch (EsRejectedExecutionException e) {
            failureListener.onFailure(e);
        }
    }

    private void runOnSearch(Runnable cpuWork, ActionListener<?> failureListener) {
        runOnSearch(searchExecutor, cpuWork, failureListener);
    }

    static boolean shouldAwaitExternalWorker(
        CollectedSplits collected,
        QueryPragmas pragmas,
        DiscoveryNodes nodes,
        @Nullable DiscoveryNode localNode,
        @Nullable FormatReaderRegistry formatReaderRegistry,
        UnaryOperator<DiscoveryNodes> ready,
        boolean multiNodePaged
    ) {
        if (allExternalWorkersJoining(nodes, ready) == false || pinnedToCoordinator(pragmas)) {
            return false;
        }
        if (multiNodePaged) {
            return hasListingContinuation(collected.plan()) || collected.splits().isEmpty() == false;
        }
        return collected.splits().isEmpty() == false
            && hasListingContinuation(collected.plan()) == false
            && requestPagedListing(collected.plan(), pragmas, nodes, localNode, formatReaderRegistry, collected.plannedFor()) == false;
    }

    private void executePlanAfterDiscovery(
        String sessionId,
        CancellableTask rootTask,
        EsqlFlags flags,
        CollectedSplits collected,
        Configuration configuration,
        FoldContext foldContext,
        EsqlExecutionInfo execInfo,
        String profileQualifier,
        ActionListener<Result> listener,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        Map<String, EsqlExecutionInfo.Cluster.Status> initialClusterStatuses,
        PlanTimeProfile planTimeProfile,
        Runnable warnIndexCoordinatorOnce,
        long splitDiscoveryStart,
        SiblingPlacement placement,
        @Nullable SubPlanResultLimit resultLimit,
        boolean multiNodePaged
    ) {
        final ExternalDistributionResult distributionResult;
        try {
            // SEARCH-thread CPU after the IO hop (distribution / coalesce). Footer and probe CPU
            // already landed via recordExternalScanStats from the fan-out executor. Do not start
            // this timer before the hop: start and completion would be different threads.
            long splitDiscoveryCpuStart = ThreadCpuTimer.currentNanos();
            distributionResult = applyExternalDistributionStrategy(collected, configuration, placement, multiNodePaged);
            if (runsExternalScanLocally(distributionResult, clusterService.localNode().getId())) {
                warnIndexCoordinatorOnce.run();
            }
            if (execInfo != null && hasNonEmptyExternalSplits(distributionResult)) {
                if (splitDiscoveryCpuStart >= 0) {
                    execInfo.queryProfile().addSplitDiscoveryCpuNanos(ThreadCpuTimer.elapsedNanos(splitDiscoveryCpuStart));
                }
                execInfo.queryProfile().addSplitDiscoveryNanos(System.nanoTime() - splitDiscoveryStart);
            }
        } catch (Exception e) {
            SplitDiscoveryPhase.closeContinuations(collected.plan());
            listener.onFailure(e);
            return;
        }
        final PhysicalPlan resolvedPlan = distributionResult.plan();
        final BoundedPageCollector pageCollector = new BoundedPageCollector(resultLimit);
        final List<Page> collectedPages = pageCollector.pages();
        listener = listener.delegateResponse((l, e) -> {
            collectedPages.forEach(p -> Releasables.closeExpectNoException(p::releaseBlocks));
            l.onFailure(e);
        });
        Map<String, OriginalIndices> clusterToConcreteIndices = getIndices(resolvedPlan, EsRelation::concreteIndices);
        boolean hasConcreteIndices = clusterToConcreteIndices.values().stream().anyMatch(indices -> indices.indices().length > 0);
        var coordinatorAndDataNode = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(resolvedPlan, configuration);
        PhysicalPlan coordinatorPlan = coordinatorAndDataNode.v1();

        final PageStreamPublisher streamPublisher = coordinatorPlan instanceof StreamingOutputExec streaming
            ? streaming.pageStream()
            : null;
        if (exchangeSinkSupplier == null
            && coordinatorPlan instanceof StreamingOutputExec == false
            && coordinatorPlan instanceof OutputExec == false) {
            coordinatorPlan = new OutputExec(coordinatorPlan, pageCollector);
        }

        PhysicalPlan dataNodePlan = coordinatorAndDataNode.v2();
        if (dataNodePlan != null && dataNodePlan instanceof ExchangeSinkExec == false) {
            assert false : "expected data node plan starts with an ExchangeSink; got " + dataNodePlan;
            listener.onFailure(new IllegalStateException("expected data node plan starts with an ExchangeSink; got " + dataNodePlan));
            return;
        }
        Runnable cancelQueryOnFailure = cancelQueryOnFailure(rootTask);
        if (dataNodePlan == null) {
            if (hasConcreteIndices) {
                String error = "expected no concrete indices without data node plan; got " + clusterToConcreteIndices;
                assert false : error;
                listener.onFailure(new IllegalStateException(error));
                return;
            }
            DatasetLoad singleLoad = coordinatorSingleLoad(projectResolver.getProjectId(), coordinatorPlan, formatReaderRegistry);
            var computeContext = new ComputeContext(
                newChildSession(sessionId),
                queryId(rootTask),
                profileDescription(profileQualifier, "single"),
                LOCAL_CLUSTER,
                flags,
                EmptyIndexedByShardId.instance(),
                configuration,
                foldContext,
                null,
                exchangeSinkSupplier,
                false,
                null,
                singleLoad,
                FetchOperatorProvider.UNSUPPORTED,
                execInfo,
                new QueryLoad(),
                null,
                null
            );
            updateShardCountForCoordinatorOnlyQuery(execInfo);
            final AtomicReference<Releasable> trackedCpu = new AtomicReference<>();
            try (var computeListener = new ComputeListener(cancelQueryOnFailure, ActionListener.runBefore(listener, () -> {
                Releasables.close(trackedCpu.get());
            }).map(completionInfo -> {
                updateExecutionInfoAfterCoordinatorOnlyQuery(execInfo, exchangeSinkSupplier == null);
                if (exchangeSinkSupplier == null) {
                    failIfAllShardsFailedUnlessStreamed(execInfo, collectedPages, streamPublisher, completionInfo);
                }
                return new Result(resolvedPlan.output(), collectedPages, null, configuration, completionInfo, execInfo, null);
            }), execInfo::addFailedWork)) {
                trackedCpu.set(execInfo.trackPhaseCpu(computeListener::executionCpuNanosSoFar));
                runCompute(
                    rootTask,
                    computeContext,
                    coordinatorPlan,
                    plannerSettings.get(),
                    LocalPhysicalOptimization.ENABLED,
                    distributionResult.coordinatorSplits(),
                    planTimeProfile,
                    null,
                    computeListener.acquireCompute()
                );
                return;
            }
        }
        // External source distribution: data node plan exists but no ES indices
        if (distributionResult.isDistributed() && hasConcreteIndices == false) {
            executeExternalDistribution(
                sessionId,
                rootTask,
                flags,
                configuration,
                foldContext,
                (ExchangeSinkExec) dataNodePlan,
                coordinatorPlan,
                resolvedPlan,
                distributionResult.distributionPlan(),
                collected.plannedFor(),
                collectedPages,
                execInfo,
                profileQualifier,
                cancelQueryOnFailure,
                exchangeSinkSupplier,
                planTimeProfile,
                listener
            );
            return;
        }
        if (hasConcreteIndices == false) {
            var error = "expected concrete indices with data node plan but got empty; data node plan " + dataNodePlan;
            assert false : error;
            listener.onFailure(new IllegalStateException(error));
            return;
        }
        Map<String, OriginalIndices> clusterToOriginalIndices = getIndices(resolvedPlan, EsRelation::originalIndices);
        // documents that leave the data nodes name the readers the fetch phase reads again. Without a snapshot they're
        // contexts the data nodes keep for this execution, which it frees once it no longer reads them, and at the latest
        // once its computes ended. The readers of the query's snapshot stay open until the query ends.
        final boolean sendsDocuments = dataNodePlan.output().stream().anyMatch(EsQueryExec::isDocAttribute);
        final boolean readsSnapshot = execInfo != null && execInfo.querySnapshot() != null;
        final boolean fetchesHere = coordinatorPlan.anyMatch(FetchExec.class::isInstance);
        if (sendsDocuments && fetchesHere == false && readsSnapshot == false) {
            // the fetch after the merge of a FORK reads the documents of its branches once they ended. Only the query's
            // snapshot keeps their readers open that long, see PlanFetch.
            var error = "documents leave the data nodes for a fetch after this execution, but the query reads no snapshot: "
                + coordinatorPlan;
            assert false : error;
            listener.onFailure(new IllegalStateException(error));
            return;
        }
        final FetchContextTracker fetchContexts = sendsDocuments && readsSnapshot == false
            ? new FetchContextTracker(searchTransportService, clusterService)
            : null;
        final FetchFailures fetchFailures = FetchFailures.of(execInfo);
        var localOriginalIndices = clusterToOriginalIndices.remove(LOCAL_CLUSTER);
        var localConcreteIndices = clusterToConcreteIndices.remove(LOCAL_CLUSTER);
        /*
         * Grab the output attributes here, so we can pass them to
         * the listener without holding on to a reference to the
         * entire plan.
         */
        List<Attribute> outputAttributes = resolvedPlan.output();
        var exchangeSource = new ExchangeSourceHandler(configuration.pragmas().exchangeBufferSize(), searchExecutor);
        listener = ActionListener.runBefore(listener, () -> exchangeService.removeExchangeSourceHandler(sessionId));
        exchangeService.addExchangeSourceHandler(sessionId, exchangeSource);
        try (var computeListener = new ComputeListener(cancelQueryOnFailure, listener.delegateFailureAndWrap((l, completionInfo) -> {
            // A non-null sink means this executePlan is one FORK / UNION ALL / FROM-subquery branch. Skip the query-wide all-targets check
            // and markEndQuery; the root merge listener runs both after every branch has reported.
            if (exchangeSinkSupplier == null) {
                fetchFailures.applyTo(execInfo);
                failIfAllShardsFailedUnlessStreamed(execInfo, collectedPages, streamPublisher, completionInfo);
                execInfo.markEndQuery();
            }
            l.onResponse(new Result(outputAttributes, collectedPages, null, configuration, completionInfo, execInfo, null));
        }), execInfo::addFailedWork)) {
            try (Releasable ignored = exchangeSource.addEmptySink()) {
                // run compute on the coordinator
                final AtomicBoolean localClusterWasInterrupted = new AtomicBoolean();
                try (
                    var localListener = new ComputeListener(
                        cancelQueryOnFailure,
                        closingFetchContexts(computeListener.acquireCompute(), fetchContexts).delegateFailure((l, completionInfo) -> {
                            boolean mainPlanSearchedLocal = localConcreteIndices != null && localConcreteIndices.indices().length > 0;
                            finalizeLocalClusterAfterDistributedPlan(execInfo, mainPlanSearchedLocal, localClusterWasInterrupted.get());
                            l.onResponse(completionInfo);
                        }),
                        execInfo::addFailedWork
                    )
                ) {
                    final FetchOperatorProvider fetchOperators;
                    if (sendsDocuments == false) {
                        fetchOperators = FetchOperatorProvider.UNSUPPORTED;
                    } else if (fetchesHere) {
                        // the fetches of the query send their requests as children of its task, and count their drivers as its own
                        fetchOperators = fetchService.operatorProvider(
                            new QueryFetchScope(
                                rootTask,
                                sessionId,
                                configuration,
                                localListener::acquireCompute,
                                fetchContexts == null ? QueryFetchContexts.QUERY_SNAPSHOT : fetchContexts,
                                fetchFailures
                            )
                        );
                    } else {
                        // a branch of a FORK, whose documents the fetch after the merge reads
                        fetchOperators = FetchOperatorProvider.DETACHED_DOCUMENTS;
                    }
                    runCompute(
                        rootTask,
                        new ComputeContext(
                            sessionId,
                            queryId(rootTask),
                            profileDescription(profileQualifier, "final"),
                            LOCAL_CLUSTER,
                            flags,
                            EmptyIndexedByShardId.instance(),
                            configuration,
                            foldContext,
                            exchangeSource::createExchangeSource,
                            exchangeSinkSupplier,
                            false,
                            null,
                            null,
                            fetchOperators,
                            execInfo,
                            new QueryLoad(),
                            null,
                            null
                        ),
                        coordinatorPlan,
                        plannerSettings.get(),
                        LocalPhysicalOptimization.ENABLED,
                        planTimeProfile,
                        localListener.acquireCompute()
                    );
                    // starts computes on data nodes on the main cluster
                    if (localConcreteIndices != null && localConcreteIndices.indices().length > 0) {
                        final var dataNodesListener = localListener.acquireCompute();
                        dataNodeComputeHandler.startComputeOnDataNodes(
                            sessionId,
                            LOCAL_CLUSTER,
                            rootTask,
                            flags,
                            configuration,
                            dataNodePlan,
                            Set.of(localConcreteIndices.indices()),
                            localOriginalIndices,
                            exchangeSource,
                            fetchContexts,
                            // the documents name either the contexts the data nodes keep or the readers of the snapshot
                            fetchContexts == null ? snapshotReaders(execInfo, LOCAL_CLUSTER) : null,
                            cancelQueryOnFailure,
                            // what the workers that succeeded did is lost with the failure of the query unless it is reported here
                            execInfo::addFailedWork,
                            ActionListener.wrap(r -> {
                                localClusterWasInterrupted.set(execInfo.isStopped());
                                execInfo.swapCluster(LOCAL_CLUSTER, (k, v) -> {
                                    var builder = new EsqlExecutionInfo.Cluster.Builder(v);
                                    EsqlExecutionInfo.applyShardCounts(
                                        builder,
                                        v,
                                        r.getTotalShards(),
                                        r.getSuccessfulShards(),
                                        r.getSkippedShards(),
                                        r.getFailedShards(),
                                        exchangeSinkSupplier != null
                                    );
                                    return builder.addFailures(r.failures).build();
                                });
                                dataNodesListener.onResponse(r.getCompletionInfo());
                            }, e -> {
                                if (configuration.allowPartialResults() && EsqlCCSUtils.canAllowPartial(e)) {
                                    execInfo.swapCluster(
                                        LOCAL_CLUSTER,
                                        (k, v) -> new EsqlExecutionInfo.Cluster.Builder(v).setStatus(
                                            EsqlExecutionInfo.Cluster.Status.PARTIAL
                                        ).addFailures(List.of(new ShardSearchFailure(e))).build()
                                    );
                                    dataNodesListener.onResponse(DriverCompletionInfo.EMPTY);
                                } else {
                                    dataNodesListener.onFailure(e);
                                }
                            })
                        );
                    }
                }
                // starts computes on remote clusters
                final var remoteClusters = clusterComputeHandler.getRemoteClusters(
                    clusterToConcreteIndices,
                    clusterToOriginalIndices,
                    execInfo
                );
                for (ClusterComputeHandler.RemoteCluster cluster : remoteClusters) {
                    String clusterAlias = cluster.clusterAlias();
                    // Check the initial cluster status set by planning phase before executing the data node plan on remote clusters,
                    // only if this is a fork or subquery branch (exchangeSinkSupplier is not null).
                    EsqlExecutionInfo.Cluster.Status clusterStatus = exchangeSinkSupplier != null
                        ? initialClusterStatuses.get(clusterAlias)
                        : execInfo.getCluster(clusterAlias).getStatus();
                    if (clusterStatus != EsqlExecutionInfo.Cluster.Status.RUNNING) {
                        // if the cluster is already in the terminal state from the planning stage, no need to call it
                        // the initial cluster status is collected before the query is executed
                        LOGGER.trace(
                            "skipping execution on remote cluster [{}] since its initial status is [{}]",
                            clusterAlias,
                            clusterStatus
                        );
                        continue;
                    }
                    clusterComputeHandler.startComputeOnRemoteCluster(
                        sessionId,
                        rootTask,
                        configuration,
                        dataNodePlan,
                        exchangeSource,
                        cluster,
                        cancelQueryOnFailure,
                        execInfo,
                        exchangeSinkSupplier != null,
                        computeListener.acquireCompute().delegateResponse((l, ex) -> {
                            /*
                             * At various points, when collecting failures before sending a response, we manually check
                             * if an ex is a transport error and if it is, we unwrap it. Because we're wrapping an ex
                             * in RemoteException, the checks fail and unwrapping does not happen. We offload the
                             * unwrapping to here.
                             *
                             * Note: The other error we explicitly check for is TaskCancelledException which is never
                             * wrapped.
                             */
                            if (ex instanceof TransportException te) {
                                l.onFailure(new RemoteException(cluster.clusterAlias(), FailureCollector.unwrapTransportException(te)));
                            } else {
                                l.onFailure(new RemoteException(cluster.clusterAlias(), ex));
                            }
                        })
                    );
                }
            }
        }
    }

    private void executeExternalDistribution(
        String sessionId,
        CancellableTask rootTask,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldContext,
        ExchangeSinkExec dataNodePlan,
        PhysicalPlan coordinatorPlan,
        PhysicalPlan resolvedPlan,
        ExternalDistributionPlan distributionPlan,
        TransportVersion plannedFor,
        List<Page> collectedPages,
        EsqlExecutionInfo execInfo,
        String profileQualifier,
        Runnable cancelQueryOnFailure,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        PlanTimeProfile planTimeProfile,
        ActionListener<Result> listener
    ) {
        List<Attribute> outputAttributes = resolvedPlan.output();
        var exchangeSource = new ExchangeSourceHandler(configuration.pragmas().exchangeBufferSize(), searchExecutor);
        // what every group and the drivers of this node report to is what the cap on the CPU of the query adds up while this runs
        final AtomicReference<Releasable> trackedCpu = new AtomicReference<>();
        final AtomicReference<ExternalSplitBroker> splitBrokerRef = new AtomicReference<>();
        final AtomicReference<Releasable> firstPageReservationRef = new AtomicReference<>();
        boolean handedToListener = false;
        boolean handedToDispatch = false;
        try {
            final DynamicSplitSourceRef splitSourceRef;
            final ExchangeSinkExec dispatchDataNodePlan;
            boolean useSplitBroker = hasListingContinuation(dataNodePlan)
                && distributionPlan.nodeAssignments().keySet().equals(Set.of(clusterService.localNode().getId())) == false;
            if (useSplitBroker) {
                int batchSize = Math.max(1, configuration.pragmas().taskConcurrency(clusterService.getSettings()));
                TopKBoundRelay topKBoundRelay = TopKBoundRelay.isEnabled(
                    plannerSettings.get().crossNodeTopKBoundEnabled(),
                    configuration.allowPartialResults(),
                    distributionPlan.nodeAssignments().size()
                ) && TopKBoundRelay.isEligiblePlan(dataNodePlan) ? new TopKBoundRelay() : null;
                SplitBrokerSetup brokerSetup = setupSplitBroker(
                    sessionId,
                    clusterService.localNode().getId(),
                    dataNodePlan,
                    distributionPlan,
                    externalCoalesceFloor(configuration),
                    batchSize,
                    rootTask::isCancelled,
                    operatorFactoryRegistry,
                    externalSplitBrokerRegistry,
                    splitBrokerRef,
                    useSoftAffinity(configuration.pragmas(), distributionAffinityEnabled),
                    topKBoundRelay
                );
                if (execInfo != null) {
                    execInfo.queryProfile().recordExternalListingMode(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER);
                }
                splitSourceRef = brokerSetup.splitSourceRef();
                Releasable rawFirstPage = brokerSetup.firstPageReservation();
                if (rawFirstPage != null) {
                    firstPageReservationRef.set(Releasables.releaseOnce(rawFirstPage));
                }
                dispatchDataNodePlan = (ExchangeSinkExec) withoutPagedListing(dataNodePlan);
            } else {
                splitSourceRef = null;
                dispatchDataNodePlan = dataNodePlan;
            }
            listener = ActionListener.runBefore(
                listener,
                () -> cleanupExternalDistribution(
                    sessionId,
                    () -> exchangeService.removeExchangeSourceHandler(sessionId),
                    trackedCpu,
                    externalSplitBrokerRegistry,
                    splitBrokerRef.get(),
                    firstPageReservationRef
                )
            );
            exchangeService.addExchangeSourceHandler(sessionId, exchangeSource);
            handedToListener = true;
            try (var computeListener = new ComputeListener(cancelQueryOnFailure, listener.delegateFailureAndWrap((l, completionInfo) -> {
                if (exchangeSinkSupplier == null) {
                    execInfo.markEndQuery();
                }
                l.onResponse(new Result(outputAttributes, collectedPages, null, configuration, completionInfo, execInfo, null));
            }), execInfo::addFailedWork)) {
                // Run the coordinator plan
                runCompute(
                    rootTask,
                    new ComputeContext(
                        sessionId,
                        queryId(rootTask),
                        profileDescription(profileQualifier, "final"),
                        LOCAL_CLUSTER,
                        flags,
                        EmptyIndexedByShardId.instance(),
                        configuration,
                        foldContext,
                        exchangeSource::createExchangeSource,
                        exchangeSinkSupplier,
                        false,
                        null,
                        null,
                        FetchOperatorProvider.UNSUPPORTED,
                        execInfo,
                        new QueryLoad(),
                        null,
                        null
                    ),
                    coordinatorPlan,
                    plannerSettings.get(),
                    LocalPhysicalOptimization.ENABLED,
                    planTimeProfile,
                    computeListener.acquireCompute()
                );
                trackedCpu.set(execInfo.trackPhaseCpu(computeListener::executionCpuNanosSoFar));
                // Hand ownership of firstPageReservation to dispatch once startExternalComputeOnDataNodes is entered.
                Releasable firstPageReservation = firstPageReservationRef.get();
                handedToDispatch = true;
                // Dispatch to each data node with its assigned splits
                dataNodeComputeHandler.startExternalComputeOnDataNodes(
                    sessionId,
                    rootTask,
                    flags,
                    configuration,
                    dispatchDataNodePlan,
                    distributionPlan,
                    plannedFor,
                    exchangeSource,
                    cancelQueryOnFailure,
                    computeListener,
                    splitSourceRef,
                    firstPageReservation
                );
            }
        } finally {
            try {
                if (handedToDispatch == false) {
                    Releasables.close(firstPageReservationRef.getAndSet(null));
                }
            } finally {
                if (handedToListener == false) {
                    closeSplitBrokerSafely(sessionId, externalSplitBrokerRegistry, splitBrokerRef.get());
                }
            }
        }
    }

    record SplitBrokerSetup(DynamicSplitSourceRef splitSourceRef, @Nullable Releasable firstPageReservation) {}

    /** Test-only convenience overload with affinity disabled. */
    static SplitBrokerSetup setupSplitBroker(
        String sessionId,
        String coordinatorNodeId,
        ExchangeSinkExec dataNodePlan,
        ExternalDistributionPlan distributionPlan,
        int coalesceFloor,
        int batchSize,
        BooleanSupplier isCancelled,
        @Nullable OperatorFactoryRegistry operatorFactoryRegistry,
        ExternalSplitBrokerRegistry registry,
        AtomicReference<ExternalSplitBroker> splitBrokerRef
    ) {
        return setupSplitBroker(
            sessionId,
            coordinatorNodeId,
            dataNodePlan,
            distributionPlan,
            coalesceFloor,
            batchSize,
            isCancelled,
            operatorFactoryRegistry,
            registry,
            splitBrokerRef,
            false,
            null
        );
    }

    static SplitBrokerSetup setupSplitBroker(
        String sessionId,
        String coordinatorNodeId,
        ExchangeSinkExec dataNodePlan,
        ExternalDistributionPlan distributionPlan,
        int coalesceFloor,
        int batchSize,
        BooleanSupplier isCancelled,
        @Nullable OperatorFactoryRegistry operatorFactoryRegistry,
        ExternalSplitBrokerRegistry registry,
        AtomicReference<ExternalSplitBroker> splitBrokerRef,
        boolean affinityEnabled
    ) {
        return setupSplitBroker(
            sessionId,
            coordinatorNodeId,
            dataNodePlan,
            distributionPlan,
            coalesceFloor,
            batchSize,
            isCancelled,
            operatorFactoryRegistry,
            registry,
            splitBrokerRef,
            affinityEnabled,
            null
        );
    }

    static SplitBrokerSetup setupSplitBroker(
        String sessionId,
        String coordinatorNodeId,
        ExchangeSinkExec dataNodePlan,
        ExternalDistributionPlan distributionPlan,
        int coalesceFloor,
        int batchSize,
        BooleanSupplier isCancelled,
        @Nullable OperatorFactoryRegistry operatorFactoryRegistry,
        ExternalSplitBrokerRegistry registry,
        AtomicReference<ExternalSplitBroker> splitBrokerRef,
        boolean affinityEnabled,
        @Nullable TopKBoundRelay topKBoundRelay
    ) {
        List<ListingSource> sources = extractListingSources(dataNodePlan);
        if (sources.size() != 1) {
            throw new IllegalStateException("expected single listing continuation for multi-node paged reducer, got " + sources.size());
        }
        ListingSource listingSource = sources.getFirst();
        if (FileSplitProvider.hasSpeculativeLookAhead(listingSource.continuation().resume().fanOut())) {
            throw new IllegalStateException("split broker cannot accept continuation with speculative look-ahead");
        }
        ListingContinuation continuation = listingSource.continuation();
        Releasable rawFirstPageReservation = continuation.planningReservation();
        Releasable firstPageReservation = rawFirstPageReservation == null ? null : Releasables.releaseOnce(rawFirstPageReservation);
        ListingContinuation queueContinuation = rawFirstPageReservation == null ? continuation : continuation.withoutPlanningReservation();
        List<ExternalSplit> initialSplits = new ArrayList<>();
        for (List<ExternalSplit> assigned : distributionPlan.nodeAssignments().values()) {
            initialSplits.addAll(assigned);
        }
        ExternalSliceQueue coordinatorQueue = null;
        Releasable dispatchedFirstPage = null;
        try {
            coordinatorQueue = new ExternalSliceQueue(List.of(), queueContinuation, coalesceFloor, coalesceFloor);
            coordinatorQueue.setCancelled(isCancelled);
            coordinatorQueue.enableStrictResidency();
            if (affinityEnabled) {
                coordinatorQueue.setAffinityNodeIds(new ArrayList<>(distributionPlan.nodeAssignments().keySet()));
            }
            if (operatorFactoryRegistry != null) {
                operatorFactoryRegistry.wirePagedRefill(listingSource.sourceType(), coordinatorQueue);
            }
            dispatchedFirstPage = coordinatorQueue.holdDispatchedPage(initialSplits, firstPageReservation);
            firstPageReservation = null;
            ExternalSplitBroker broker = new ExternalSplitBroker(
                coordinatorQueue,
                distributionPlan.nodeAssignments().size(),
                isCancelled,
                new ArrayList<>(distributionPlan.nodeAssignments().keySet()),
                affinityEnabled,
                topKBoundRelay
            );
            splitBrokerRef.set(broker);
            registry.register(sessionId, broker);
            coordinatorQueue.kickPrefetch();
        } catch (Throwable t) {
            try {
                if (coordinatorQueue != null && splitBrokerRef.get() == null) {
                    try {
                        coordinatorQueue.close();
                    } catch (Throwable closeErr) {
                        if (closeErr != t) {
                            t.addSuppressed(closeErr);
                        }
                    }
                }
            } finally {
                Releasables.closeWhileHandlingException(dispatchedFirstPage, firstPageReservation);
            }
            throw t;
        }
        return new SplitBrokerSetup(
            new DynamicSplitSourceRef(sessionId, coordinatorNodeId, batchSize, topKBoundRelay != null),
            dispatchedFirstPage
        );
    }

    static void cleanupExternalDistribution(
        String sessionId,
        Runnable removeExchangeSource,
        AtomicReference<Releasable> trackedCpu,
        ExternalSplitBrokerRegistry registry,
        @Nullable ExternalSplitBroker broker,
        @Nullable AtomicReference<Releasable> firstPageReservationRef
    ) {
        try {
            removeExchangeSource.run();
        } finally {
            try {
                Releasables.close(trackedCpu.get());
            } finally {
                try {
                    if (firstPageReservationRef != null) {
                        Releasables.closeExpectNoException(firstPageReservationRef.getAndSet(null));
                    }
                } finally {
                    closeSplitBrokerSafely(sessionId, registry, broker);
                }
            }
        }
    }

    static void closeSplitBrokerSafely(String sessionId, ExternalSplitBrokerRegistry registry, @Nullable ExternalSplitBroker broker) {
        try {
            if (broker != null) {
                registry.remove(sessionId, broker);
            }
        } finally {
            if (broker != null) {
                broker.close();
            }
        }
    }

    // For queries like: FROM logs* | LIMIT 0 (including cross-cluster LIMIT 0 queries)
    private static void updateShardCountForCoordinatorOnlyQuery(EsqlExecutionInfo execInfo) {
        if (execInfo.isCrossClusterSearch() || execInfo.includeExecutionMetadata() == ALWAYS) {
            for (String clusterAlias : execInfo.clusterAliases()) {
                execInfo.swapCluster(
                    clusterAlias,
                    // A subplan may already have searched this cluster's shards (e.g. an IN subquery whose empty result
                    // folded the main plan to a coordinator-only LocalRelation); only fill in zeros where nothing was
                    // recorded, so the subplan's accounting survives.
                    (k, v) -> v.getTotalShards() != null
                        ? v
                        : new EsqlExecutionInfo.Cluster.Builder(v).setTotalShards(0)
                            .setSuccessfulShards(0)
                            .setSkippedShards(0)
                            .setFailedShards(0)
                            .build()
                );
            }
        }
    }

    static void finalizeLocalClusterAfterDistributedPlan(
        EsqlExecutionInfo execInfo,
        boolean mainPlanSearchedLocal,
        boolean localClusterWasInterrupted
    ) {
        if (execInfo.clusterInfo.containsKey(LOCAL_CLUSTER) == false) {
            return;
        }
        execInfo.swapCluster(LOCAL_CLUSTER, (k, v) -> {
            var builder = new EsqlExecutionInfo.Cluster.Builder(v);
            if (mainPlanSearchedLocal || execInfo.clusterReportsSearchTook(k) == false) {
                builder.setTook(execInfo.queryProfile().total().timeSinceStarted());
            }
            if (execInfo.isMainPlan()) {
                // Later merge branches can add failures after an earlier leaf set SUCCESSFUL; promote to PARTIAL
                // and never demote PARTIAL. receivedResults is false: this is coordinator finalization, not a
                // data-node/remote compute report. Passing true would promote a planning-time SKIPPED (no local
                // indices to search) to PARTIAL.
                boolean failed = localClusterWasInterrupted
                    || (v.getFailedShards() != null && v.getFailedShards() > 0)
                    || v.getFailures().isEmpty() == false;
                applyClusterStatusAfterBranch(builder, v, failed, false);
            }
            return builder.build();
        });
    }

    // For queries like: FROM logs* | LIMIT 0 (including cross-cluster LIMIT 0 queries).
    // Merge leaves share one EsqlExecutionInfo; only the root (or a standalone plan) should stop query timers.
    static void updateExecutionInfoAfterCoordinatorOnlyQuery(EsqlExecutionInfo execInfo, boolean finalizeQuery) {
        if (finalizeQuery) {
            execInfo.markEndQuery();
        }
        if ((execInfo.isCrossClusterSearch() || execInfo.includeExecutionMetadata() == ALWAYS) && execInfo.isMainPlan()) {
            assert execInfo.queryProfile().planning().timeTook() != null
                : "Planning took time should be set on EsqlExecutionInfo but is null";
            for (String clusterAlias : execInfo.clusterAliases()) {
                execInfo.swapCluster(clusterAlias, (k, v) -> {
                    var builder = new EsqlExecutionInfo.Cluster.Builder(v);
                    if (execInfo.clusterReportsSearchTook(k) == false) {
                        if (finalizeQuery) {
                            builder.setTook(execInfo.overallTook());
                        } else if (v.getTook() == null) {
                            builder.setTook(execInfo.queryProfile().total().timeSinceStarted());
                        }
                    }
                    // Merge branches leave RUNNING clusters to the merge root, which settles them after every branch reported.
                    if (finalizeQuery && v.getStatus() == EsqlExecutionInfo.Cluster.Status.RUNNING) {
                        builder.setStatus(EsqlCCSUtils.completedStatus(v));
                    }
                    return builder.build();
                });
            }
        }
    }

    static void settleRunningClustersAfterMerge(EsqlExecutionInfo execInfo) {
        if ((execInfo.isCrossClusterSearch() || execInfo.includeExecutionMetadata() == ALWAYS) && execInfo.isMainPlan()) {
            for (String clusterAlias : execInfo.clusterAliases()) {
                execInfo.swapCluster(clusterAlias, (k, v) -> {
                    if (v.getStatus() != EsqlExecutionInfo.Cluster.Status.RUNNING) {
                        return v;
                    }
                    var builder = new EsqlExecutionInfo.Cluster.Builder(v).setStatus(EsqlCCSUtils.completedStatus(v));
                    if (v.getTook() == null) {
                        builder.setTook(execInfo.queryProfile().total().timeSinceStarted());
                    }
                    return builder.build();
                });
            }
        }
    }

    private static int zeroIfNull(Integer value) {
        return value == null ? 0 : value;
    }

    /**
     * Updates cluster status after one merge branch reports or fails. Merge branches share one {@link EsqlExecutionInfo}.
     * <p>
     * A later failing branch can promote {@code SUCCESSFUL} to {@code PARTIAL}. A later report (a successful response, or a failure that
     * produced results) promotes runtime {@code SKIPPED} to {@code PARTIAL} — the earlier skip still prevents the cluster from being fully
     * {@code SUCCESSFUL}. {@code PARTIAL} and {@code FAILED} are never demoted.
     * <p>
     * {@code receivedResults} is true when this branch produced a {@link ComputeResponse} or fetched pages. Coordinator finalization must
     * pass {@code false} so a planning-time {@code SKIPPED} is not promoted. A first-branch failure with no results and no prior shard
     * counts stays {@code SKIPPED}.
     * <p>
     * Promotions are not gated on {@code allow_partial_results}. A later failure reaches this method only after the caller already chose
     * to continue — via {@code skip_unavailable}/{@link EsqlExecutionInfo#shouldSkipOnFailure} or {@code allow_partial_results}. Those
     * gates are independent: CCS with {@code skip_unavailable=true} still records {@code PARTIAL} when {@code allow_partial_results} is
     * false.
     */
    public static void applyClusterStatusAfterBranch(
        EsqlExecutionInfo.Cluster.Builder builder,
        EsqlExecutionInfo.Cluster existing,
        boolean failed,
        boolean receivedResults
    ) {
        switch (existing.getStatus()) {
            case RUNNING -> {
                if (failed == false) {
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL);
                } else if (receivedResults || hasAccumulatedResults(existing)) {
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.PARTIAL);
                } else {
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.SKIPPED);
                }
            }
            case SUCCESSFUL -> {
                if (failed) {
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.PARTIAL);
                }
            }
            case SKIPPED -> {
                // Runtime SKIPPED is not terminal for shared execInfo: a later branch can still dispatch (planning-time
                // initialClusterStatuses stays RUNNING). Promote so successful shard counts are not reported under SKIPPED.
                // Planning-time SKIPPED already has a failure recorded; that must not count as a later report.
                // Another empty skip stays SKIPPED.
                if (failed == false || receivedResults || hasAccumulatedShards(existing)) {
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.PARTIAL);
                }
            }
            case PARTIAL, FAILED -> {
                // already terminal or partial; later branches must not demote
            }
        }
    }

    /**
     * Records a skippable remote-cluster failure for one merge branch. Status is chosen from the cluster already stored in
     * {@code executionInfo} plus whether this branch produced results, so a later empty failure cannot overwrite an earlier successful
     * branch with {@code SKIPPED}.
     */
    static void markClusterAfterRuntimeBranchFailure(
        EsqlExecutionInfo executionInfo,
        String clusterAlias,
        boolean receivedResults,
        Exception e
    ) {
        markClusterAfterRuntimeBranchFailure(executionInfo, clusterAlias, receivedResults, List.of(new ShardSearchFailure(e)));
    }

    public static void markClusterAfterRuntimeBranchFailure(
        EsqlExecutionInfo executionInfo,
        String clusterAlias,
        boolean receivedResults,
        List<ShardSearchFailure> failures
    ) {
        executionInfo.swapCluster(clusterAlias, (k, v) -> {
            var builder = new EsqlExecutionInfo.Cluster.Builder(v).setTook(executionInfo.queryProfile().total().timeSinceStarted())
                .setTotalShards(zeroIfNull(v.getTotalShards()))
                .setSuccessfulShards(zeroIfNull(v.getSuccessfulShards()))
                .setSkippedShards(zeroIfNull(v.getSkippedShards()))
                .setFailedShards(zeroIfNull(v.getFailedShards()))
                .addFailures(failures);
            applyClusterStatusAfterBranch(builder, v, true, receivedResults || executionInfo.clusterReturnedEvents(clusterAlias));
            return builder.build();
        });
    }

    private static boolean hasAccumulatedResults(EsqlExecutionInfo.Cluster existing) {
        return hasAccumulatedShards(existing) || existing.getFailures().isEmpty() == false;
    }

    private static boolean hasAccumulatedShards(EsqlExecutionInfo.Cluster existing) {
        return zeroIfNull(existing.getTotalShards()) > 0
            || zeroIfNull(existing.getSuccessfulShards()) > 0
            || zeroIfNull(existing.getSkippedShards()) > 0
            || zeroIfNull(existing.getFailedShards()) > 0;
    }

    /**
     * Runs {@link #failIfAllShardsFailed} unless this query already streamed rows to the client. Streaming roots never fill
     * {@code collectedPages}; an empty list would otherwise look like "no results" and fail a query that already published rows.
     * A query that fails here reports {@code completionInfo} as the work it did, see {@link EsqlExecutionInfo#addFailedWork}.
     */
    static void failIfAllShardsFailedUnlessStreamed(
        EsqlExecutionInfo execInfo,
        List<Page> collectedPages,
        @Nullable PageStreamPublisher streamPublisher,
        DriverCompletionInfo completionInfo
    ) {
        if (streamPublisher == null || streamPublisher.rowsPublished() == 0) {
            try {
                failIfAllShardsFailed(execInfo, collectedPages);
            } catch (Exception e) {
                execInfo.addFailedWork(completionInfo);
                throw e;
            }
        }
    }

    /**
     * If all of target shards excluding the skipped shards failed from the local or remote clusters, then we should fail the entire query
     * regardless of the partial_results configuration or skip_unavailable setting. This behavior doesn't fully align with the search API,
     * which doesn't consider the failures from the remote clusters when skip_unavailable is true.
     */
    static void failIfAllShardsFailed(EsqlExecutionInfo execInfo, List<Page> finalResults) {
        // do not fail if any final result has results
        for (Page p : finalResults) {
            if (p.getPositionCount() > 0) {
                return;
            }
        }
        int totalFailedShards = 0;
        for (EsqlExecutionInfo.Cluster cluster : execInfo.clusterInfo.values()) {
            final Integer successfulShards = cluster.getSuccessfulShards();
            if (successfulShards != null && successfulShards > 0) {
                return;
            }
            if (cluster.getFailedShards() != null) {
                totalFailedShards += cluster.getFailedShards();
            }
        }
        if (totalFailedShards == 0) {
            return;
        }
        final var failureCollector = new FailureCollector();
        for (EsqlExecutionInfo.Cluster cluster : execInfo.clusterInfo.values()) {
            var failedShards = cluster.getFailedShards();
            if (failedShards != null && failedShards > 0) {
                assert cluster.getFailures().isEmpty() == false : "expected failures for cluster [" + cluster.getClusterAlias() + "]";
                for (ShardSearchFailure failure : cluster.getFailures()) {
                    if (failure.getCause() instanceof Exception e) {
                        failureCollector.unwrapAndCollect(e);
                    } else {
                        assert false : "unexpected failure: " + new AssertionError(failure.getCause());
                        failureCollector.unwrapAndCollect(failure);
                    }
                }
            }
        }
        ExceptionsHelper.reThrowIfNotNull(failureCollector.getFailure());
    }

    void runCompute(
        CancellableTask task,
        ComputeContext context,
        PhysicalPlan plan,
        PlannerSettings plannerSettings,
        LocalPhysicalOptimization localPhysicalOptimization,
        PlanTimeProfile planTimeProfile,
        ActionListener<DriverCompletionInfo> listener
    ) {
        runCompute(task, context, plan, plannerSettings, localPhysicalOptimization, List.of(), planTimeProfile, null, listener);
    }

    void runCompute(
        CancellableTask task,
        ComputeContext context,
        PhysicalPlan plan,
        PlannerSettings plannerSettings,
        LocalPhysicalOptimization localPhysicalOptimization,
        List<ExternalSplit> coordinatorExternalSplits,
        PlanTimeProfile planTimeProfile,
        @Nullable QueryScheduler.QueryPart admittedPart,
        ActionListener<DriverCompletionInfo> listener
    ) {
        if (task instanceof EsqlQueryTask asyncTask && asyncTask.executionInfo() != null) {
            asyncTask.executionInfo().markComputeStarted();
        }
        QueryWarnings singleValueQueryWarnings = QueryWarnings.EMIT;
        Set<String> unmappedFieldNames = PlannerUtils.unmappedFieldNames(plan);
        boolean flattenedKeys = context.configuration().flattenedKeys();
        var shardContexts = context.searchContexts()
            .map(csc -> csc.shardContext(singleValueQueryWarnings, unmappedFieldNames, flattenedKeys));
        LongSupplier directoryBytesRead = directoryBytesReadSupplier(searchService.getIndicesService());
        // Snapshot per-thread Lucene directory bytes counter so we can attribute planner-time I/O
        // (query rewriting, weight construction, SearchStats lookups, sort builders, etc.) that
        // happens on this SEARCH thread before drivers are dispatched to the ESQL_WORKER pool.
        long bytesBefore = directoryBytesRead.getAsLong();
        EsPhysicalOperationProviders physicalOperationProviders = new EsPhysicalOperationProviders(
            context.foldCtx(),
            context.configuration(),
            shardContexts,
            searchService.getIndicesService().getAnalysis(),
            plannerSettings,
            directoryBytesRead,
            singleValueQueryWarnings
        );
        // the time its sources do not attribute to a shard goes to the shards of the compute, or to its load
        boolean readsExternal = hasExternalSource(plan);
        TaskLoadAttribution.Target computeLoad = context.description().equals(DATA_DESCRIPTION)
            ? shardsLoad(shardContexts)
            : context.load();
        if (computeLoad == null && context.description().equals(DATA_DESCRIPTION)) {
            // empty-shard DATA is the external path, which supplies a no-shard target
            computeLoad = context.load();
            // Stats pushdown can replace ExternalSourceExec with LocalSourceExec, so do not key
            // this on plan shape. Both the external data-node handler (for DATA) and
            // coordinator-local external scans (for "single") pass DatasetLoad.
            assert computeLoad instanceof DatasetLoad : "empty-shard DATA compute without a dataset load";
        }
        assert context.description().equals(REDUCE_DESCRIPTION) == false || computeLoad != null : "node reduce without a load target";
        QueryLoad queryLoad = context.queryLoad();
        // Coordinator "single" external computes charge drivers and parallel workers to CoordinatorLoad
        // (so totals still reach QueryLoad/Driver.searchLoad without attributing reduce work to datasets),
        // and route producer/I/O per dataset through ExternalComputeContext.
        ComputeLoadTargets loadTargets = computeLoadTargets(
            context.description(),
            context.queryId(),
            computeLoad,
            queryLoad,
            DatasetLoad::new,
            context.remoteSplitSource()
        );
        // a compute that charges no load, such as the coordinator's final or index-free compute,
        // takes none of the query's waiting either
        QueryLoad waitingLoad = loadTargets.waitingLoad();
        Executor parallelWorkers = searchService.queryScheduler().executor(context.queryId(), computeExecutor, List.of(), waitingLoad);
        // the compute allocates through the query's breaker until it completes
        QueryScheduler.QueryPart computePart = admittedPart != null
            ? admittedPart
            : searchService.queryScheduler().part(context.queryId(), task.getId());
        // The compute's lease on its spill scope, once it has one, for the failure below to release.
        Releasable openedLease = null;

        try {
            BigArrays queryBigArrays = computePart.bigArrays(bigArrays);
            BlockFactory queryBlockFactory = blockFactory.newQueryFactory(computePart.breaker(), queryBigArrays);
            // The compute's own scope, over the query's factory, so that what it allocates is charged to the query like the
            // rest of the compute; null unless spilling is on. The test pragmas replace the setting's budget and the
            // own-state minimum. What ends the compute releases the lease, next to the part: the completion of the drivers,
            // or the failure below when none ran. The listener is not wrapped to do that: wrapped, it is no
            // ComputeCompletionListener any more, and a compute that fails would not report what its drivers did.
            final QueryScope.Lease computeLease = spillScopes.open(
                context.queryId(),
                queryBlockFactory,
                computePart,
                context.configuration().pragmas()
            );
            openedLease = computeLease;
            final QueryScope queryScope = computeLease == null ? null : computeLease.scope();
            var workerThreadPool = transportService.getThreadPool();
            int esqlWorkerPoolSize = workerThreadPool.info(EsqlPlugin.computePool()).getMax();

            // The planner's client sends the requests a query makes on its own behalf: the coordinator-local EQL source's
            // EqlSearchAction and INTO's bulk writes. They run as children of the compute task, so cancelling the ES|QL
            // query cancels the delegated EQL search instead of orphaning it (and hanging the driver that waits on it).
            var taskClient = new ParentTaskAssigningClient(client, task.taskInfo(transportService.getLocalNode().getId(), false).taskId());
            ProjectMetadata projectMetadata = projectResolver.getProjectMetadata(clusterService.state());
            // the cap reads the CPU from the status of the drivers, which a pragma must not be able to postpone
            final Configuration driversConfiguration = cpuCapNanos(context, readsExternal) > 0
                ? context.configuration().withStatusIntervalAtMostDefault()
                : context.configuration();
            LocalExecutionPlanner planner = new LocalExecutionPlanner(
                context.sessionId(),
                context.clusterAlias(),
                task,
                queryBigArrays,
                queryBlockFactory,
                queryScope,
                clusterService.getSettings(),
                driversConfiguration,
                context.exchangeSourceSupplier(),
                context.exchangeSinkSupplier(),
                enrichLookupService,
                lookupFromIndexService,
                inferenceService,
                userAgentParserRegistry,
                ipLocationService,
                projectResolver,
                projectMetadata,
                physicalOperationProviders,
                operatorFactoryRegistry,
                context.fetchOperators(),
                // the workers of parallel operators are tasks of the query, with no shard of their own
                loadTargets.parallelWorkerTarget() == null
                    ? parallelWorkers
                    : TaskLoadAttribution.charging(parallelWorkers, loadTargets.parallelWorkerTarget()),
                esqlWorkerPoolSize,
                grokMatcherWatchdog.get(),
                clusterService.state().getMinTransportVersion(),
                taskClient,
                // DF producer/I/O reach QueryLoad only through these targets; passing raw computeLoad
                // would charge the shard/no-shard inner target and omit the time from the query report.
                loadTargets.externalCompute(),
                escfBulkService,
                () -> ShardBatchIndexer.isBatchIndexingSupported(batchIndexingEnabled, clusterService),
                context.executionInfo()
            );

            LOGGER.debug("Received physical plan for {}:\n{}", context.description(), plan);
            PhysicalPlan localPlan;
            final String logicalPlanString;
            final String logicalPlanJson;
            final boolean approximationApplied;
            if (localPhysicalOptimization == LocalPhysicalOptimization.ENABLED) {
                // Planning sees the fields the plan reads as each shard resolves them
                SearchStats localStats = SearchContextStats.fromShards(shardContexts.iterable());
                if (readsExternal) {
                    localPlan = PlannerUtils.localPlan(
                        plannerSettings,
                        context.flags(),
                        context.configuration(),
                        context.foldCtx(),
                        plan,
                        localStats,
                        formatReaderRegistry,
                        coordinatorExternalSplits,
                        planTimeProfile,
                        context.remoteSplitSource() != null
                    );
                    logicalPlanString = null;
                    logicalPlanJson = null;
                    approximationApplied = false;
                } else {
                    var localPlanResult = PlannerUtils.localPlanWithLogical(
                        plannerSettings,
                        context.flags(),
                        context.configuration(),
                        context.foldCtx(),
                        plan,
                        localStats,
                        planTimeProfile
                    );
                    localPlan = localPlanResult.physicalPlan();
                    logicalPlanString = localPlanResult.logicalPlanString();
                    logicalPlanJson = localPlanResult.logicalPlanJson();
                    approximationApplied = localPlanResult.approximationApplied();
                }
            } else {
                localPlan = plan;
                logicalPlanString = null;
                logicalPlanJson = null;
                approximationApplied = false;
            }
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Local plan for {}:\n{}", context.description(), localPlan);
            }
            // The plan the drivers below are built from, so their plan_node_ids all resolve to nodes in it.
            PlanJsonLog.debug(PlanJsonLog.Stage.COMPUTE_PLAN, context.description(), localPlan);

            // For EXPLAIN mode, replace data sources with empty sources to make execution cheap.
            // The original localPlan is immutable and preserved for profiling.
            PhysicalPlan planToExecute = localPlan;
            if (context.configuration().explainOnly()) {
                planToExecute = ExplainPlanTransformer.replaceDataSourcesWithEmpty(localPlan);
                if (LOGGER.isDebugEnabled()) {
                    LOGGER.debug("EXPLAIN mode: transformed plan for {}:\n{}", context.description(), planToExecute);
                }
            }

            // the planner will also set the driver parallelism in LocalExecutionPlanner.LocalExecutionPlan (used down below)
            // it's doing this in the planning of EsQueryExec (the source of the data)
            // see also EsPhysicalOperationProviders.sourcePhysicalOperation
            var localExecutionPlan = planner.plan(
                context.description(),
                context.foldCtx(),
                plannerSettings,
                planToExecute,
                shardContexts,
                context.singleNodeOptimizations(),
                context.sortBound()
            );
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Local execution plan for {}:\n{}", context.description(), localExecutionPlan.describe());
            }
            PlanJsonLog.debug(PlanJsonLog.Stage.DRIVERS, context.description(), localExecutionPlan::toPrettyJsonString);
            String driverSessionId = new TaskId(clusterService.localNode().getId(), task.getId()).toString();
            var drivers = localExecutionPlan.createDrivers(driverSessionId);
            // Note that the drivers themselves do not hold a reference to the search contexts, but rather, these are held (and therefore
            // incremented) by the source operators, and the DocVectors. Since The contexts are pre-created with a count of 1, and then
            // incremented by the relevant source operators, after creating the *data* drivers (and therefore, the source operators), we can
            // safely decrement the reference count so only the source operators and doc vectors control when these will be released.
            // Note that only the data drivers will increment the reference count when created, hence the if below.
            if (context.description().equals(DATA_DESCRIPTION)) {
                shardContexts.iterable().forEach(RefCounted::decRef);
            }
            if (drivers.isEmpty()) {
                throw new IllegalStateException("no drivers created");
            }
            for (Driver driver : drivers) {
                // CoordinatorLoad is non-null on purpose so Driver.searchLoad() keeps counting driver time.
                driver.loadTarget(loadTargets.driverTarget());
            }
            LOGGER.debug("using {} drivers", drivers.size());
            // Bridge per-driver stop hooks to the async task's execution info. Source operators register
            // non-destructive hooks on their {@link DriverContext} (today: {@code AsyncExternalSourceOperator}
            // closes its buffer's input side, which lets the driver drain already-buffered pages while the
            // producer thread exits). {@code TransportEsqlAsyncStopAction} fires the resulting list when the
            // user requests STOP, so coordinator-only plans with no exchange-sink path back to the
            // coordinator still wind down cleanly. Distributed plans get their pipeline cut by the
            // exchange-close cascade — these hooks are idempotent overlays that never re-cut a driver.
            //
            // Only async ES|QL tasks carry an {@link EsqlExecutionInfo} we own here — sync tasks have no STOP
            // semantics, and data-node tasks are not {@link EsqlQueryTask} instances, so no hooks register
            // there and STOP on the coordinator never reaches across nodes through this path.
            //
            // {@code runCompute} fires multiple times per coordinator task (subplans, reductions, cluster
            // fan-outs). Without cleanup, {@code execInfo.stopHooks} would keep references to every
            // already-completed phase's drivers for the whole task lifetime. We register per-phase hooks
            // here and remove them when {@code driverListener} fires (i.e. when this phase's drivers
            // have all completed), so the list stays scoped to live drivers only.
            final EsqlExecutionInfo hookExecInfo;
            final List<BooleanSupplier> registeredStopHooks;
            if (task instanceof EsqlQueryTask asyncTask && asyncTask.executionInfo() != null) {
                hookExecInfo = asyncTask.executionInfo();
                registeredStopHooks = new ArrayList<>(drivers.size());
                for (Driver d : drivers) {
                    registeredStopHooks.add(d::runStopHooks);
                }
                hookExecInfo.addStopHooks(registeredStopHooks);
            } else {
                hookExecInfo = null;
                registeredStopHooks = null;
            }
            long planningBytesRead = planningBytesRead(directoryBytesRead, bytesBefore);
            // Pass the ORIGINAL plan (immutable, not transformed) for profiling
            ActionListener<Void> driverListener = addCompletionInfo(
                listener,
                drivers,
                context,
                localPlan,
                logicalPlanString,
                logicalPlanJson,
                planTimeProfile,
                planningBytesRead,
                computePart,
                approximationApplied
            );
            QueryDriverExecutor driverExecutor = new QueryDriverExecutor(
                searchService.queryScheduler(),
                computeExecutor,
                context.queryId(),
                // only data drivers read the slices of the shards; the node reduce shares the search contexts
                context.description().equals(DATA_DESCRIPTION) ? searchedShards(context.searchContexts()) : List.of(),
                waitingLoad
            );
            // includes the task that prepared the compute, such as acquiring search contexts
            chargeRunningSoFar(queryLoad);
            final AtomicReference<ElasticsearchStatusException> capFailure = new AtomicReference<>();
            final QueryCpuCap.Watcher capWatcher = cpuCapWatcher(context, drivers, readsExternal, capFailure);
            if (capWatcher != null) {
                // Closed before the result is delivered, so that the drivers are not counted again once they are in the baseline of
                // the query. A cancel that the cap caused fails the compute with the cap, not with the cancel.
                final EsqlExecutionInfo capExecInfo = context.executionInfo();
                driverListener = ActionListener.runBefore(driverListener.delegateResponse((l, e) -> {
                    ElasticsearchStatusException exceeded = capFailure.get();
                    if (exceeded == null) {
                        l.onFailure(e);
                        return;
                    }
                    // The cancel the cap caused is expected; any other failure of the compute is kept as the cause of the cap
                    if (e != exceeded && ExceptionsHelper.unwrap(e, TaskCancelledException.class) == null) {
                        exceeded.addSuppressed(e);
                    }
                    // Recorded only now that the compute fails with it: the drivers can have finished before the cancel
                    if (capExecInfo != null) {
                        capExecInfo.recordCpuCapExceeded(exceeded);
                    }
                    l.onFailure(exceeded);
                }), capWatcher::close);
            }
            // The drivers of another node's query have no task to register with. Their stop hooks run when the source of the
            // exchange that they fill asks its sinks to stop their inputs, which is how an async STOP ends the writes of an INTO.
            // Registered last, so that nothing that fails between here and the drivers leaves them behind.
            final Releasable sinkStopHooks;
            if (task instanceof EsqlQueryTask == false) {
                List<BooleanSupplier> hooks = new ArrayList<>(drivers.size());
                for (Driver d : drivers) {
                    hooks.add(d::runStopHooks);
                }
                sinkStopHooks = exchangeService.addSinkStopHooks(DataNodeComputeHandler.exchangeIdOf(context.sessionId()), hooks);
            } else {
                sinkStopHooks = () -> {};
            }
            driverRunner.executeDrivers(task, drivers, driverExecutor, ActionListener.releaseAfter(driverListener, () -> {
                if (hookExecInfo != null) {
                    for (BooleanSupplier hook : registeredStopHooks) {
                        hookExecInfo.removeStopHook(hook);
                    }
                }
                sinkStopHooks.close();
                // the drivers first, then the scope they spilled to, then the part that counts the query's memory
                try (computePart; computeLease) {
                    Releasables.close(drivers);
                }
            }));
            if (capWatcher != null) {
                capWatcher.start(threadPool, driversConfiguration.pragmas().statusInterval());
            }
        } catch (Exception e) {
            // no driver ran, but preparing them took time and may have charged the query's breaker
            chargeRunningSoFar(context.queryLoad());
            long peakMemoryBytes = computePart.peakMemoryBytes();
            Releasables.close(openedLease);
            computePart.close();
            if (context.description().equals(DATA_DESCRIPTION)) {
                Releasables.close(context.searchContexts().iterable());
            }
            LOGGER.debug("Error in ComputeService.runCompute for : " + context.description());
            failWithUsage(listener, e, List.of(), 0L, context.queryLoad(), peakMemoryBytes, false);
        }
    }

    ActionListener<Void> addCompletionInfo(
        ActionListener<DriverCompletionInfo> listener,
        List<Driver> drivers,
        ComputeContext context,
        PhysicalPlan localPlan,
        String logicalPlanString,
        String logicalPlanJson,
        PlanTimeProfile planTimeProfile,
        long planningBytesRead,
        QueryScheduler.QueryPart computePart,
        boolean approximated
    ) {
        /*
         * We *really* don't want to close over the localPlan because it can
         * be quite large, and it isn't tracked.
         */
        boolean profile = context.configuration().profile();
        boolean needPlanString = LOGGER.isDebugEnabled() || profile;
        String planString = needPlanString ? localPlan.toString(Node.NodeStringFormat.LIMITED, NodeStringMapper.IDENTITY) : null;
        // JSON only when a consumer will read it. EXPLAIN turns profile on, so it takes this path too.
        String planJson = profile ? PlanJsonLog.toJsonOrNull(localPlan) : null;
        ActionListener<Void> onDriversSucceeded = listener.map(ignored -> {
            if (LOGGER.isDebugEnabled() || context.configuration().profile()) {
                DriverCompletionInfo driverCompletionInfo = DriverCompletionInfo.includingProfiles(
                    drivers,
                    context.description(),
                    clusterService.getClusterName().value(),
                    transportService.getLocalNode().getName(),
                    planString,
                    logicalPlanString,
                    planTimeProfile,
                    planningBytesRead,
                    context.queryLoad(),
                    computePart.peakMemoryBytes(),
                    approximated,
                    planJson,
                    logicalPlanJson
                );
                LOGGER.debug("finished {}", driverCompletionInfo);
                if (context.configuration().profile()) {
                    /*
                     * planString *might* be null if we *just* set DEBUG to *after*
                     * we built the listener but before we got here. That's something
                     * we can live with.
                     */
                    return driverCompletionInfo;
                }
            }

            return DriverCompletionInfo.excludingProfiles(
                drivers,
                planningBytesRead,
                context.queryLoad(),
                computePart.peakMemoryBytes(),
                approximated
            );
        });
        return ActionListener.wrap(
            onDriversSucceeded::onResponse,
            e -> failWithUsage(listener, e, drivers, planningBytesRead, context.queryLoad(), computePart.peakMemoryBytes(), approximated)
        );
    }

    /**
     * Charges the task running on this thread to {@code load} up to now, if it runs for that load.
     */
    static void chargeRunningSoFar(QueryLoad load) {
        QueryLoad.Charging running = QueryLoad.Charging.running();
        if (running != null && running.load() == load) {
            TaskLoadAttribution.chargeSoFar(running, System.nanoTime());
        }
    }

    /**
     * Fails {@code listener}, telling it what the drivers did if it can be told: see {@link ComputeCompletionListener}.
     * Not covered: if the drivers all succeed but building the completion info throws, the failure reaches the listener
     * through {@link ActionListener#map} as a plain failure, and the usage is not reported.
     */
    static void failWithUsage(
        ActionListener<DriverCompletionInfo> listener,
        Exception e,
        List<Driver> drivers,
        long planningBytesRead,
        QueryLoad queryLoad,
        long peakMemoryBytes,
        boolean approximated
    ) {
        if (listener instanceof ComputeCompletionListener completionListener) {
            completionListener.onFailure(e, usageOfFailedDrivers(drivers, planningBytesRead, queryLoad, peakMemoryBytes, approximated));
        } else {
            listener.onFailure(e);
        }
    }

    /**
     * What the drivers did before the compute failed or was cancelled. Every driver has finished by now, a failed one
     * with the status of the operators it closed, so the usage adds up the same way as for a successful compute, which
     * {@link DriverCompletionInfo#excludingProfiles} asserts. If reading it throws, the failure of the compute is what matters, so
     * the usage of all the drivers is reported as nothing.
     */
    private static DriverCompletionInfo usageOfFailedDrivers(
        List<Driver> drivers,
        long planningBytesRead,
        QueryLoad queryLoad,
        long peakMemoryBytes,
        boolean approximated
    ) {
        try {
            return DriverCompletionInfo.excludingProfiles(drivers, planningBytesRead, queryLoad, peakMemoryBytes, approximated);
        } catch (Exception e) {
            LOGGER.debug("failed to read the usage of the drivers of a failed compute", e);
            return DriverCompletionInfo.EMPTY;
        }
    }

    /**
     * Supplier for per-thread store directory bytes used by Lucene operators and planner-time accounting.
     */
    static LongSupplier directoryBytesReadSupplier(IndicesService indicesService) {
        return indicesService.storeBytesReadSupplier();
    }

    /**
     * SEARCH-thread planner bytes read delta, matching the snapshot taken at the start of {@link #runCompute}.
     */
    static long planningBytesRead(LongSupplier directoryBytesRead, long bytesBefore) {
        return Math.max(0L, directoryBytesRead.getAsLong() - bytesBefore);
    }

    // public for testing
    public static ReductionPlan reductionPlan(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldCtx,
        ExchangeSinkExec originalPlan,
        boolean runNodeLevelReduction,
        boolean reduceNodeLateMaterialization,
        PlanTimeProfile planTimeProfile
    ) {
        long startTime = planTimeProfile == null ? 0 : System.nanoTime();
        PhysicalPlan source = new ExchangeSourceExec(originalPlan.source(), originalPlan.output(), originalPlan.isIntermediateAgg());
        ReductionPlan passThroughReduction = new ReductionPlan(originalPlan.replaceChild(source), originalPlan);
        if (reduceNodeLateMaterialization == false && runNodeLevelReduction == false) {
            return passThroughReduction;
        }

        Function<PhysicalPlan, ReductionPlan> placePlanBetweenExchanges = p -> new ReductionPlan(
            originalPlan.replaceChild(p.replaceChildren(List.of(source))),
            originalPlan
        );
        Function<SearchStats, LocalPhysicalOptimizerContext> contextFactory = stats -> new LocalPhysicalOptimizerContext(
            plannerSettings,
            flags,
            configuration,
            foldCtx,
            stats
        );

        // The default plan is just the exchange source piped directly into the exchange sink.
        ReductionPlan reductionPlan = switch (PlannerUtils.reductionPlan(originalPlan)) {
            case PlannerUtils.TopNReduction topN when reduceNodeLateMaterialization ->
                // In the case of TopN, the source output type is replaced since we're pulling the FieldExtractExec to the reduction node,
                // so essentially we are splitting the TopNExec into two parts, similar to other aggregations, but unlike other
                // aggregations, we also need the original plan, since we add the project in the reduction node.
                LateMaterializationPlanner.planReduceDriverTopN(contextFactory, originalPlan)
                    // Fallback to the behavior listed below, i.e., a regular top n reduction without loading new fields.
                    .orElseGet(() -> runNodeLevelReduction ? placePlanBetweenExchanges.apply(topN.plan()) : passThroughReduction);
            case PlannerUtils.TopNReduction topN when runNodeLevelReduction -> placePlanBetweenExchanges.apply(topN.plan());
            case PlannerUtils.TopNByReduction topNBy when reduceNodeLateMaterialization -> LateMaterializationPlanner
                .planReduceDriverTopNBy(contextFactory, originalPlan)
                .orElseGet(() -> runNodeLevelReduction ? placePlanBetweenExchanges.apply(topNBy.plan()) : passThroughReduction);
            case PlannerUtils.TopNByReduction topNBy when runNodeLevelReduction -> placePlanBetweenExchanges.apply(topNBy.plan());
            case PlannerUtils.LimitByReduction limitBy when reduceNodeLateMaterialization -> LateMaterializationPlanner
                .planReduceDriverLimitBy(contextFactory, originalPlan)
                .orElseGet(() -> runNodeLevelReduction ? placePlanBetweenExchanges.apply(limitBy.plan()) : passThroughReduction);
            case PlannerUtils.LimitByReduction limitBy when runNodeLevelReduction -> placePlanBetweenExchanges.apply(limitBy.plan());
            case PlannerUtils.LimitReduction limit when reduceNodeLateMaterialization -> LateMaterializationPlanner.planReduceDriverLimit(
                contextFactory,
                originalPlan
            ).orElseGet(() -> runNodeLevelReduction ? placePlanBetweenExchanges.apply(limit.plan()) : passThroughReduction);
            case PlannerUtils.LimitReduction limit when runNodeLevelReduction -> placePlanBetweenExchanges.apply(limit.plan());
            // Not a TopN/TopNBy/LimitBy/Limit - must be an agg
            case PlannerUtils.ReducedPlan rp when runNodeLevelReduction -> placePlanBetweenExchanges.apply(rp.plan());
            default -> passThroughReduction;
        };
        if (reductionPlan.isPassThrough() == false) {
            reductionPlan = reductionPlan.withLocalExchange();
        }
        if (planTimeProfile != null) {
            planTimeProfile.addReductionPlanNanos(System.nanoTime() - startTime);
        }

        // TODO: How we generate intermediate attributes prevents us from cleanly checking dependencies here. We should always be
        // able to perform this check.
        if (Assertions.ENABLED == false
            || (reductionPlan.dataNodePlan().child() instanceof FragmentExec fragment
                && skipConsistencyCheckAfterReductionPlanning(fragment.fragment()))) {
            return reductionPlan;
        }

        PhysicalVerifier.LOCAL_INSTANCE.verify(reductionPlan.nodeReducePlan(), originalPlan.output());
        ExchangeSourceExec reductionSource = (ExchangeSourceExec) reductionPlan.nodeReducePlan().collectLeaves().getFirst();
        // The data driver's output is sent to the reduction driver, so the outputs must match up.
        PhysicalVerifier.LOCAL_INSTANCE.verify(reductionPlan.dataNodePlan(), reductionSource.output());

        return reductionPlan;
    }

    private static boolean skipConsistencyCheckAfterReductionPlanning(LogicalPlan fragment) {
        // FragmentExec.output() doesn't take into account intermediate attributes of aggs, and time series aggs
        // have some peculiarities due to implicit dimensions. We should clean this up and add a proper check here.
        return fragment instanceof Aggregate
            // MetricsInfo/TsInfo do not serialize their output attributes (they are generated automatically and do not depend on the
            // input). After de-serializing the data node plan, the output attributes have different NameIds than the ExchangeSink of
            // the data node plan.
            || fragment instanceof MetricsInfo
            || fragment instanceof TsInfo;
    }

    String newChildSession(String session) {
        return session + "/" + childSessionIdGenerator.incrementAndGet();
    }

    /**
     * Opens the coordination part of the query that {@code coordinatorTask} coordinates, which keeps the query tracked on
     * this node. The query's planning and the computes of the coordinator share its memory. The caller closes it once
     * the query completes; it closes at the latest when the task is removed.
     */
    QueryScheduler.QueryPart coordinate(Task coordinatorTask) {
        return searchService.coordinate(coordinatorTask);
    }

    /**
     * A remote sink that charges the pages it receives to the query through {@code part}.
     */
    RemoteSink newRemoteSink(Task task, String exchangeId, Transport.Connection connection, QueryScheduler.QueryPart part) {
        BlockFactory queryFactory = blockFactory.newQueryFactory(part.breaker(), part.bigArrays(bigArrays));
        return exchangeService.newRemoteSink(task, exchangeId, transportService, connection, queryFactory);
    }

    /**
     * A part of query {@code queryId} for the pages the remote sinks of {@code owner} receive.
     */
    QueryScheduler.QueryPart remoteSinkPart(TaskId queryId, Task owner) {
        return searchService.queryScheduler().part(queryId, owner.getId());
    }

    /**
     * The id of the query a coordinator task runs.
     */
    TaskId queryId(Task coordinatorTask) {
        return new TaskId(transportService.getLocalNode().getId(), coordinatorTask.getId());
    }

    /**
     * The shards the drivers search, skipping contexts already closed.
     */
    static List<QueryScheduler.SearchedShard> searchedShards(IndexedByShardId<ComputeSearchContext> searchContexts) {
        List<QueryScheduler.SearchedShard> shards = new ArrayList<>();
        for (ComputeSearchContext context : searchContexts.iterable()) {
            IndexShard shard = context.indexShard();
            if (shard != null) {
                shards.add(new QueryScheduler.SearchedShard(shard, context.hasUnfinishedSlices()));
            }
        }
        return shards;
    }

    String profileDescription(String qualifier, String label) {
        return qualifier == null ? label : qualifier + "." + label;
    }

    /**
     * The fetch operators of a plan that {@link SubPlansExecutor} runs, like the root merge of a {@code FORK} that fetches
     * the rows of its branches. The fetch service that builds them belongs to this class.
     */
    FetchOperatorProvider fetchOperators(QueryFetchScope scope) {
        return fetchService.operatorProvider(scope);
    }

    /**
     * Frees the fetch contexts left once the computes of an execution ended, whether they succeeded or not. The fetch frees
     * them earlier, once it ends. A query that fails or is cancelled before its fetch starts frees them here.
     */
    private static <T> ActionListener<T> closingFetchContexts(ActionListener<T> listener, @Nullable FetchContextTracker fetchContexts) {
        return fetchContexts == null ? listener : ActionListener.runBefore(listener, fetchContexts::close);
    }

    Runnable cancelQueryOnFailure(CancellableTask task) {
        return new RunOnce(() -> {
            LOGGER.debug("cancelling ESQL task {} on failure", task);
            transportService.getTaskManager().cancelTaskAndDescendants(task, "cancelled on failure", false, ActionListener.noop());
        });
    }

    /**
     * Registers the group task of a compute whose exchange {@code childSessionId} was just opened over {@code connection}.
     *
     * @throws TaskCancelledException if the task cannot be registered because the query was cancelled. No compute request will then
     *                                claim the sink of that exchange, so the target is asked to remove it, rather than leave it to its
     *                                inactive-sink reaper.
     */
    CancellableTask createGroupTask(Task parentTask, Supplier<String> description, Transport.Connection connection, String childSessionId)
        throws TaskCancelledException {
        try {
            return createGroupTask(parentTask, description);
        } catch (TaskCancelledException e) {
            exchangeService.finishUnusedRemoteSink(transportService, connection, childSessionId);
            throw e;
        }
    }

    /**
     * Registers the group task of a compute before any of its exchanges is opened, so there is no sink to finish if it cannot be.
     *
     * @throws TaskCancelledException if the task cannot be registered because the query was cancelled
     */
    CancellableTask createGroupTask(Task parentTask, Supplier<String> description) throws TaskCancelledException {
        final TaskManager taskManager = transportService.getTaskManager();
        try (var ignored = transportService.getThreadPool().getThreadContext().newTraceContext()) {
            return (CancellableTask) taskManager.register(
                "transport",
                "esql_compute_group",
                new ComputeGroupTaskRequest(parentTask.taskInfo(transportService.getLocalNode().getId(), false).taskId(), description)
            );
        }
    }

    /** The cap on the CPU time of a query that reads an external source, in nanoseconds, or {@code -1} for none. */
    long maxQueryCpuNanos() {
        return maxQueryCpuNanos;
    }

    /** The CPU cap of the query that {@code context} computes for: the one of its execution info, else the node's. 0 when none applies. */
    private long cpuCapNanos(ComputeContext context, boolean hasExternalSource) {
        if (context.cpuCap() != null) {
            return context.cpuCap().nanos();
        }
        EsqlExecutionInfo executionInfo = context.executionInfo();
        boolean external = hasExternalSource || (executionInfo != null && executionInfo.externalSource());
        long cap = executionInfo != null ? executionInfo.cpuCapNanos() : maxQueryCpuNanos;
        return external ? Math.max(cap, 0L) : 0L;
    }

    /**
     * Watches the drivers of a compute for the cap on the CPU time of a query, or returns {@code null} if the compute is not
     * watched: no cap is set, or the compute does not read an external source. A compute on the coordinator reads the cap the query
     * started with, from its execution info, and counts what the query used outside these drivers (planning, split discovery and the
     * computes that have finished); a compute on a data node has no execution info, reads the cap from its own settings and counts
     * nothing outside its drivers, so it fires only when this node alone proves that the query exceeded the cap.
     * <p>
     * When the cap is exceeded the drivers are cancelled, the compute fails with the failure of the cap whatever the drivers
     * reported, and the query fails with it: the failure of a compute cancels the query.
     *
     * @param failure set to the failure of the cap when it is exceeded
     */
    private QueryCpuCap.Watcher cpuCapWatcher(
        ComputeContext context,
        List<Driver> drivers,
        boolean hasExternalSource,
        AtomicReference<ElasticsearchStatusException> failure
    ) {
        EsqlExecutionInfo executionInfo = context.executionInfo();
        long cap = cpuCapNanos(context, hasExternalSource);
        if (cap <= 0) {
            return null;
        }
        LongSupplier baseline = context.cpuCap() != null ? context.cpuCap().baselineNanos()
            : executionInfo != null ? executionInfo::cpuBaselineNanos
            : () -> 0L;
        return new QueryCpuCap.Watcher(cap, baseline, drivers, exceeded -> {
            failure.set(exceeded);
            LOGGER.debug("cancelling the drivers of [{}]: {}", context.description(), exceeded.getMessage());
            for (Driver driver : drivers) {
                driver.cancel(exceeded.getMessage());
            }
        });
    }

    public EsqlFlags createFlags() {
        return new EsqlFlags(clusterService.getClusterSettings());
    }

    private static class ComputeGroupTaskRequest extends AbstractTransportRequest {
        private final Supplier<String> parentDescription;

        ComputeGroupTaskRequest(TaskId parentTask, Supplier<String> description) {
            this.parentDescription = description;
            setParentTask(parentTask);
        }

        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            assert parentTaskId.isSet();
            return new CancellableTask(id, type, action, "", parentTaskId, headers);
        }

        @Override
        public String getDescription() {
            return "group [" + parentDescription.get() + "]";
        }
    }

    /**
     * A target charging the shards of a compute equally, or {@code null} when it reads none.
     */
    private static TaskLoadAttribution.Target shardsLoad(IndexedByShardId<? extends ShardContext> shardContexts) {
        List<ShardSearchStats> shards = new ArrayList<>();
        shardContexts.iterable().forEach(shard -> shards.add(shard.stats()));
        return ShardSearchStats.target(shards);
    }

    /**
     * The readers the query's snapshot holds on {@code clusterAlias}, or {@code null} if the query reads no snapshot.
     */
    @Nullable
    static SnapshotReaders snapshotReaders(@Nullable EsqlExecutionInfo execInfo, String clusterAlias) {
        QuerySnapshot snapshot = execInfo == null ? null : execInfo.querySnapshot();
        return snapshot == null ? null : snapshot.readers(clusterAlias);
    }

    private static Map<String, OriginalIndices> getIndices(PhysicalPlan plan, Function<EsRelation, Map<String, List<String>>> getter) {
        var holder = new Holder<Map<String, OriginalIndices>>();
        PlannerUtils.forEachRelation(plan, esRelation -> {
            holder.set(Maps.transformValues(getter.apply(esRelation), v -> {
                return new OriginalIndices(v.toArray(String[]::new), SearchRequest.DEFAULT_INDICES_OPTIONS);
            }));
        });
        return holder.getOrDefault(Map::of);
    }

}
