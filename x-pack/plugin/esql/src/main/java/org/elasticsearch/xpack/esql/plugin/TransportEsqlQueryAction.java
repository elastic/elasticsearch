/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.stats.CCSUsage;
import org.elasticsearch.action.admin.cluster.stats.CCSUsageTelemetry;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.logging.activity.ActivityLogWriterProvider;
import org.elasticsearch.common.logging.activity.QueryInterceptor;
import org.elasticsearch.common.logging.activity.QueryLogger;
import org.elasticsearch.common.logging.activity.QuerySinkRegistry;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.compute.operator.ComputeExecutor;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.ActionLoggingFieldsProvider;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.core.async.StoredAsyncTask;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlFailureBounds;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.EsqlQueryTask;
import org.elasticsearch.xpack.esql.action.EsqlResponseListener;
import org.elasticsearch.xpack.esql.action.QueryCost;
import org.elasticsearch.xpack.esql.action.QueryCpuCap;
import org.elasticsearch.xpack.esql.analysis.AnalyzerSettings;
import org.elasticsearch.xpack.esql.core.async.AsyncTaskManagementService;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.datasources.DatasetResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.FederationLicense;
import org.elasticsearch.xpack.esql.datasources.OperatorFactoryRegistry;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.enrich.AbstractLookupService;
import org.elasticsearch.xpack.esql.enrich.EnrichLookupService;
import org.elasticsearch.xpack.esql.enrich.EnrichPolicyResolver;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexService;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.querylog.EsqlCaptureContext;
import org.elasticsearch.xpack.esql.querylog.EsqlCaptureContextBuilder;
import org.elasticsearch.xpack.esql.querylog.EsqlLogProducer;
import org.elasticsearch.xpack.esql.session.EsqlSession.PlanRunner;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.view.ViewResolver;

import java.io.IOException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.core.ClientHelper.ASYNC_SEARCH_ORIGIN;

public class TransportEsqlQueryAction extends HandledTransportAction<EsqlQueryRequest, EsqlQueryResponse>
    implements
        AsyncTaskManagementService.AsyncOperation<EsqlQueryRequest, EsqlQueryResponse, EsqlQueryTask> {

    private static final Logger logger = LogManager.getLogger(TransportEsqlQueryAction.class);

    private final ThreadPool threadPool;
    private final PlanExecutor planExecutor;
    private final ComputeService computeService;
    private final ExchangeService exchangeService;
    private final ClusterService clusterService;
    private final Executor requestExecutor;
    private final EnrichPolicyResolver enrichPolicyResolver;
    private final ViewResolver viewResolver;
    private final DatasetResolver datasetResolver;
    private final EnrichLookupService enrichLookupService;
    private final LookupFromIndexService lookupFromIndexService;
    private final AsyncTaskManagementService<EsqlQueryRequest, EsqlQueryResponse, EsqlQueryTask> asyncTaskManagementService;
    private final RemoteClusterService remoteClusterService;
    private final UsageService usageService;
    private final TransportActionServices services;
    private final QueryInterceptor<EsqlCaptureContext> queryInterceptor;
    private final QueryMetricsListener metricsCollector;
    private final EsqlQueryTimeout queryTimeout;
    private volatile boolean defaultAllowPartialResults;
    private volatile int resultTruncationMaxSize;
    private volatile int resultTruncationDefaultSize;
    private volatile int timeseriesResultTruncationMaxSize;
    private volatile int timeseriesResultTruncationDefaultSize;

    @Inject
    @SuppressWarnings("this-escape")
    public TransportEsqlQueryAction(
        TransportService transportService,
        ActionFilters actionFilters,
        PlanExecutor planExecutor,
        SearchService searchService,
        ExchangeService exchangeService,
        ComputeExecutor computeExecutor,
        ClusterService clusterService,
        ViewResolver viewResolver,
        ProjectResolver projectResolver,
        ThreadPool threadPool,
        BigArrays bigArrays,
        BlockFactoryProvider blockFactoryProvider,
        Client client,
        NamedWriteableRegistry registry,
        IndexNameExpressionResolver indexNameExpressionResolver,
        UsageService usageService,
        UserAgentParserRegistry userAgentParserRegistry,
        IpLocationService ipLocationService,
        QuerySinkRegistry querySinkRegistry,
        ActionLoggingFieldsProvider fieldProvider,
        ActivityLogWriterProvider logWriterProvider,
        CrossProjectModeDecider crossProjectModeDecider,
        QueryMetricsListener metricsCollector,
        FederationLicense federationLicense,
        ExternalWorkerReadiness externalWorkerReadiness,
        EscfBulkService escfBulkService,
        SearchTransportService searchTransportService,
        ReplicaSelectionStats replicaSelectionStats
    ) {
        super(EsqlQueryAction.NAME, transportService, actionFilters, EsqlQueryRequest::new, threadPool.executor(ThreadPool.Names.SEARCH));
        this.threadPool = threadPool;
        this.queryTimeout = new EsqlQueryTimeout(clusterService, threadPool, taskManager);
        this.planExecutor = planExecutor;
        this.clusterService = clusterService;
        this.viewResolver = viewResolver;
        this.requestExecutor = threadPool.executor(ThreadPool.Names.SEARCH);
        this.datasetResolver = new DatasetResolver(
            client,
            requestExecutor,
            crossProjectModeDecider,
            Federation.isAvailable(clusterService.getSettings()),
            federationLicense
        );
        exchangeService.registerTransportHandler(transportService);
        this.exchangeService = exchangeService;
        this.enrichPolicyResolver = new EnrichPolicyResolver(
            clusterService,
            transportService,
            planExecutor.indexResolver(),
            projectResolver
        );
        AbstractLookupService.LookupShardContextFactory lookupLookupShardContextFactory = AbstractLookupService.LookupShardContextFactory
            .fromSearchService(searchService);
        PlannerSettings.Holder plannerSettings = new PlannerSettings.Holder(clusterService);
        this.enrichLookupService = new EnrichLookupService(
            clusterService,
            searchService.getIndicesService(),
            lookupLookupShardContextFactory,
            transportService,
            indexNameExpressionResolver,
            bigArrays,
            blockFactoryProvider.blockFactory(),
            projectResolver,
            plannerSettings
        );
        this.lookupFromIndexService = new LookupFromIndexService(
            clusterService,
            searchService.getIndicesService(),
            lookupLookupShardContextFactory,
            transportService,
            indexNameExpressionResolver,
            bigArrays,
            blockFactoryProvider.blockFactory(),
            projectResolver,
            plannerSettings,
            exchangeService
        );

        this.asyncTaskManagementService = new AsyncTaskManagementService<>(
            XPackPlugin.ASYNC_RESULTS_INDEX,
            client,
            ASYNC_SEARCH_ORIGIN,
            registry,
            taskManager,
            EsqlQueryAction.INSTANCE.name(),
            this,
            EsqlQueryTask.class,
            clusterService,
            threadPool,
            bigArrays
        );
        this.remoteClusterService = transportService.getRemoteClusterService();
        this.usageService = usageService;

        this.services = new TransportActionServices(
            client,
            transportService,
            searchService,
            exchangeService,
            clusterService,
            projectResolver,
            indexNameExpressionResolver,
            usageService,
            new InferenceService(client, clusterService),
            userAgentParserRegistry,
            ipLocationService,
            blockFactoryProvider,
            new PlannerSettings.Holder(clusterService),
            crossProjectModeDecider,
            new BatchIndexingEnabled(clusterService.getClusterSettings())
        );

        var dataSourceModule = planExecutor.dataSourceModule();
        // Two deliberately-distinct pools so the external parse pipeline can never starve its own consumer.
        // Arg 1 (registry.executor()) is the page-consumer / coordination role: the esql_worker compute pool that
        // also runs the drivers polling the source buffer, so the non-blocking producer-loop drain runs there.
        // Arg 2 (registry.fileReadExecutor()) is the read/parse role: the dedicated esql_external_io pool that runs
        // the blocking opens, the segmentator, and the one-shot parser workers. Collapsing both onto one pool
        // deadlocks multi-file text reads — a full I/O pool of blocked parsers with no free thread to run the drain
        // that must consume them (see AsyncExternalSourceOperatorFactory + StreamingParallelParsingCoordinator).
        OperatorFactoryRegistry operatorFactoryRegistry = dataSourceModule.createOperatorFactoryRegistry(
            computeExecutor,
            externalBlobStoreExecutor()
        );
        this.computeService = new ComputeService(
            services,
            enrichLookupService,
            lookupFromIndexService,
            threadPool,
            computeExecutor,
            bigArrays,
            blockFactoryProvider.blockFactory(),
            operatorFactoryRegistry,
            dataSourceModule.formatReaderRegistry(),
            client,
            externalWorkerReadiness,
            escfBulkService,
            searchTransportService,
            replicaSelectionStats
        );

        var queryLogger = new QueryLogger<>(
            clusterService.getClusterSettings(),
            new EsqlLogProducer(),
            logWriterProvider,
            fieldProvider,
            indexNameExpressionResolver.getSystemNamePredicate()
        );
        this.queryInterceptor = querySinkRegistry.createInterceptor(queryLogger);

        defaultAllowPartialResults = EsqlPlugin.QUERY_ALLOW_PARTIAL_RESULTS.get(clusterService.getSettings());
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(EsqlPlugin.QUERY_ALLOW_PARTIAL_RESULTS, v -> defaultAllowPartialResults = v);
        resultTruncationMaxSize = AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE.get(clusterService.getSettings());
        resultTruncationDefaultSize = AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE.get(clusterService.getSettings());
        timeseriesResultTruncationMaxSize = AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE.get(clusterService.getSettings());
        timeseriesResultTruncationDefaultSize = AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE.get(
            clusterService.getSettings()
        );
        clusterService.getClusterSettings().addSettingsUpdateConsumer(AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE, v -> {
            resultTruncationMaxSize = v;
        });
        clusterService.getClusterSettings().addSettingsUpdateConsumer(AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE, v -> {
            resultTruncationDefaultSize = v;
        });
        clusterService.getClusterSettings().addSettingsUpdateConsumer(AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE, v -> {
            timeseriesResultTruncationMaxSize = v;
        });
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE, v -> {
                timeseriesResultTruncationDefaultSize = v;
            });
        this.metricsCollector = metricsCollector;
    }

    /**
     * Executor for external blob-store access: connector handshakes, registry wiring, source resolution (glob
     * expansion, footer reads, schema reconciliation performed by
     * {@link org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver}), and the blocking data reads and
     * streaming parse pipeline routed through {@link OperatorFactoryRegistry#fileReadExecutor}.
     * <p>
     * Backed by {@link EsqlPlugin#externalBlobStorePool()} — the dedicated {@code esql_external_io} scaling pool,
     * sized {@code 0..}{@link ExternalSourceSettings#blobStoreConcurrency(org.elasticsearch.common.settings.Settings)}
     * (the heap- and CPU-scaled concurrency knob). It is deliberately separate from the {@code esql_worker} compute pool
     * ({@link EsqlPlugin#computePool()}): the blocking parse pipeline (segmentator + parser tasks) must not occupy the
     * same threads as the compute drivers that consume its output, or the parser starves its consumer and deadlocks
     * the query. Isolated from {@link ThreadPool.Names#SEARCH} to prevent heavy external queries (glob expansion over
     * thousands of files, S3 footer reads) from starving regular ES searches — the reported production regression. The
     * resolver's join pattern needs up to {@code MAX_PARALLEL_METADATA_READS + 1} running slots; on nodes where that
     * exceeds the pool size the {@link org.elasticsearch.xpack.esql.datasources.utils.BoundedParallelGather} runner
     * throttles submission rather than overflowing the queue, and on saturation across concurrent ES|QL queries it
     * fails fast per-slot rather than deadlocking. In-flight cloud API calls are additionally bounded by the per-scheme
     * permit semaphore in {@code StorageProviderRegistry} — permits govern concurrency fairness, the pool governs
     * thread isolation.
     * <p>
     * This method is the coordinator-side hook: overriding it lets tests or a future re-routing move external
     * blob-store access to a different pool without touching call sites.
     */
    protected Executor externalBlobStoreExecutor() {
        return threadPool.executor(EsqlPlugin.externalBlobStorePool());
    }

    /**
     * Maximum number of in-flight per-file metadata (footer) reads a single multi-file resolution may have
     * outstanding, passed to {@link org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver} as its fan-out
     * bound. Because footer reads are async (the {@code esql_worker} thread is released across the read), this caps
     * concurrent in-flight reads rather than pinning that many threads, so the bound may safely exceed the pool
     * size. It is the shared {@link ExternalSourceSettings#blobStoreConcurrency(org.elasticsearch.common.settings.Settings)}
     * value — the same heap- and CPU-scaled default the data-read path uses ({@code NodeScope};
     * {@code esql.external.max_concurrent_requests} wins when set, still memory-capped) — so discovery
     * throttles its footer fan-out with that formula instead of the raw {@code esql_worker.getMax()} pool size.
     */
    protected int externalSourceConcurrency() {
        return ExternalSourceSettings.blobStoreConcurrency(clusterService.getSettings());
    }

    @Override
    protected void doExecute(Task task, EsqlQueryRequest request, ActionListener<EsqlQueryResponse> listener) {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH);
        // The transport layer has already put the request on a search thread, so the timeout starts when the query does: the time the
        // request waited for that thread is not part of it.
        final EsqlQueryTimeout.Timeout timeout;
        try {
            timeout = queryTimeout.start((CancellableTask) task, request);
        } catch (IllegalArgumentException e) {
            listener.onFailure(e);
            return;
        }
        timeout.markStarted();
        listener = timeout.wrap(listener).delegateFailureAndWrap(ActionListener::respondAndRelease);
        // A request that was cancelled while it waited for this thread, by its timeout or otherwise, does not start.
        if (task instanceof CancellableTask cancellableTask && cancellableTask.isCancelled()) {
            listener.onFailure(
                new TaskCancelledException(Objects.requireNonNullElse(cancellableTask.getReasonCancelled(), "task cancelled"))
            );
            return;
        }
        if (requestIsAsync(request)) {
            assert task instanceof CancellableTask : "EsqlQueryRequest.createTask always returns CancellableTask";
            asyncTaskManagementService.asyncExecute(
                request,
                request.waitForCompletionTimeout(),
                request.keepAlive(),
                request.keepOnCompletion(),
                listener,
                (CancellableTask) task
            );
        } else {
            innerExecuteWithLogging(task, request, listener);
        }
    }

    @Override
    public void execute(EsqlQueryRequest request, EsqlQueryTask task, ActionListener<EsqlQueryResponse> listener) {
        // set EsqlExecutionInfo on async-search task so that it is accessible to GET _query/async while the query is still running
        task.setExecutionInfo(createEsqlExecutionInfo(request));
        task.rescheduleCancellationOnExpiry();
        // The task that received the request is done when this one returns its id, so this one has to carry on the timeout. It is not
        // moved with the keep_alive, which is how long the results are kept: the query has the time its request asked for, no more.
        Releasable timeoutCancellation = queryTimeout.continueFor(task, request);
        ActionListener<EsqlQueryResponse> timedListener = EsqlQueryTimeout.endingWith(task, timeoutCancellation, listener);
        ActionListener.run(timedListener, l -> innerExecuteWithLogging(task, request, l));
    }

    @Override
    public void onResponseAfterTimeout(EsqlQueryResponse response) {
        EsqlResponseListener.logPartialFailures("/_query/async", Map.of(), response.getExecutionInfo());
    }

    @Override
    public void onFailureAfterTimeout(Exception exception) {
        EsqlResponseListener.logOnFailure(exception);
    }

    private void innerExecuteWithLogging(Task task, EsqlQueryRequest request, ActionListener<EsqlQueryResponse> listener) {
        EsqlExecutionInfo executionInfo;
        try {
            // async-query uses EsqlQueryTask, so pull the EsqlExecutionInfo out of the task
            // sync query uses CancellableTask which does not have EsqlExecutionInfo, so create one
            executionInfo = getOrCreateExecutionInfo(task, request);
        } catch (VerificationException e) {
            // an invalid request fails in the query, and so is logged
            runWithLogging(task, request, null, listener, bounded -> { throw e; });
            return;
        }
        runWithLogging(task, request, executionInfo, listener, bounded -> innerExecute(task, request, executionInfo, bounded));
    }

    private void runWithLogging(
        Task task,
        EsqlQueryRequest request,
        @Nullable EsqlExecutionInfo executionInfo,
        ActionListener<EsqlQueryResponse> listener,
        CheckedConsumer<ActionListener<EsqlQueryResponse>, Exception> query
    ) {
        if (request.analyzeOnly()) {
            ActionListener.run(EsqlFailureBounds.wrap(listener, request.query()), query);
            return;
        }
        queryInterceptor.wrapAndRun(
            listener,
            new EsqlCaptureContextBuilder(task, request, executionInfo),
            (l) -> ActionListener.run(EsqlFailureBounds.wrap(l, request.query()), query)
        );
    }

    private void innerExecute(
        Task task,
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        ActionListener<EsqlQueryResponse> queryListener
    ) {
        // The coordination part lives until the query completes, so planning charges the query's breaker too.
        // Close it before the caller listener, so work that listener starts does not observe this part as still open.
        QueryScheduler.QueryPart coordination = computeService.coordinate(task);
        ActionListener<EsqlQueryResponse> listener = ActionListener.releaseBefore(coordination, queryListener);
        if (request.allowPartialResults() == null) {
            request.defaultAllowPartialResults(defaultAllowPartialResults);
        }
        TransportVersion localMinimumVersion = clusterService.state().getMinTransportVersion();
        EsqlFlags flags = computeService.createFlags();
        // The whole query is held to the cap it started with
        executionInfo.cpuCapNanos(computeService.maxQueryCpuNanos());
        String sessionId = getOrCreateSessionID(task);
        // The metrics of the query are reported once, with the first outcome that is decided for it.
        AtomicBoolean metricsCollected = new AtomicBoolean();
        // the completion info of the final compute, once it completed
        AtomicReference<DriverCompletionInfo> finalWork = new AtomicReference<>();
        PlanRunner planRunner = (role, plan, configuration, foldCtx, planTimeProfile, maxResultSize, resultListener) -> computeService
            .execute(
                sessionId,
                (CancellableTask) task,
                flags,
                plan,
                configuration,
                foldCtx,
                executionInfo,
                planTimeProfile,
                maxResultSize,
                resultListener
            );
        planExecutor.esql(
            request,
            sessionId,
            localMinimumVersion,
            new AnalyzerSettings(
                resultTruncationMaxSize,
                resultTruncationDefaultSize,
                timeseriesResultTruncationMaxSize,
                timeseriesResultTruncationDefaultSize
            ),
            enrichPolicyResolver,
            viewResolver,
            datasetResolver,
            executionInfo,
            remoteClusterService,
            planRunner,
            services,
            externalBlobStoreExecutor(),
            externalSourceConcurrency(),
            (CancellableTask) task,
            coordination.breaker(),
            ActionListener.wrap(completed -> {
                Versioned<Result> result = withPeakMemory(completed, coordination);
                finalWork.set(result.inner().completionInfo());
                try {
                    failIfCancelled(task, result.inner());
                } catch (TaskCancelledException cancelled) {
                    // The compute completed, and the query turns into a failure: its work is not lost with the result.
                    // A query cancelled by its timeout is a timeout, not a cancellation.
                    Exception failure = EsqlQueryTimeout.translate(task, cancelled);
                    if (request.analyzeOnly() == false) {
                        collectMetricsOnce(
                            metricsCollected,
                            executionInfo,
                            result.inner().completionInfo(),
                            PlanExecutor.outcomeOf(failure)
                        );
                    }
                    executionInfo.addFailedWork(result.inner().completionInfo());
                    throw failure;
                }
                if (request.analyzeOnly() == false) {
                    recordCCSTelemetry(task, executionInfo, request, null);
                    planExecutor.metrics().recordTook(executionInfo.overallTook().millis());
                    collectMetricsOnce(
                        metricsCollected,
                        executionInfo,
                        result.inner().completionInfo(),
                        QueryMetricsListener.Outcome.SUCCESS
                    );
                }
                var response = toResponse(task, request, request.profile(), result);
                assert response.isAsync() == request.async() : "The response must be async if the request was async";

                if (response.isAsync()) {
                    if (response.asyncExecutionId().isPresent()) {
                        String asyncExecutionId = response.asyncExecutionId().get();
                        threadPool.getThreadContext().addResponseHeader(AsyncExecutionId.ASYNC_EXECUTION_ID_HEADER, asyncExecutionId);
                    }
                    boolean isRunning = response.isRunning();
                    threadPool.getThreadContext()
                        .addResponseHeader(AsyncExecutionId.ASYNC_EXECUTION_IS_RUNNING_HEADER, isRunning ? "?1" : "?0");
                }

                listener.onResponse(response);
            }, failure -> {
                // A query that was cut by the cap on its CPU time is reported with the failure that names the cap
                Exception ex = QueryCpuCap.resolve(EsqlQueryTimeout.translate(task, failure), executionInfo);
                if (request.analyzeOnly() == false) {
                    recordCCSTelemetry(task, executionInfo, request, ex);
                    DriverCompletionInfo workDone = workDoneBeforeFailure(executionInfo, finalWork.get(), coordination);
                    collectMetricsOnce(metricsCollected, executionInfo, workDone, PlanExecutor.outcomeOf(ex));
                    // the peak of the coordinator, which the failed work of the computes does not cover
                    executionInfo.addFailedWork(DriverCompletionInfo.EMPTY.withPeakMemory(workDone.peakMemoryBytes()));
                }
                listener.onFailure(ex);
            })
        );

    }

    /**
     * Reports the metrics of a query, once: the first outcome decided for a query is the one reported, so a query that was cancelled
     * after it completed, or that failed while its response was built, is not reported twice.
     */
    void collectMetricsOnce(
        AtomicBoolean collected,
        EsqlExecutionInfo executionInfo,
        DriverCompletionInfo completionInfo,
        QueryMetricsListener.Outcome outcome
    ) {
        if (collected.compareAndSet(false, true)) {
            collectMetrics(executionInfo, completionInfo, outcome);
        }
    }

    /**
     * Reports the metrics of a query that read an external source, whatever its outcome. The gate is that an external relation was
     * resolved in the analyzed plan (the same fact PlanExecutor uses for the by_outcome metrics), not the scan counters: a query
     * that scans nothing (LIMIT 0, every split pruned) still spent coordinator CPU on planning and split discovery, and must be
     * metered. A query that failed or was cancelled is metered as well, with what it did before it ended: its planning and split
     * discovery, and what its drivers reported. That can be less than what was done, for example when a data node died.
     */
    void collectMetrics(@Nullable EsqlExecutionInfo executionInfo, DriverCompletionInfo ci, QueryMetricsListener.Outcome outcome) {
        if (executionInfo == null || executionInfo.externalSource() == false) {
            return;
        }
        var qp = executionInfo.queryProfile();
        // Read once and shared by the APM/phone-home and billing paths so the two cannot report different CPU values.
        // QueryCost is also what the response profile shows as the cost, so that the two cannot differ.
        QueryCost cost = QueryCost.of(qp, ci);
        long executionCpu = cost.executionCpuNanos();
        long readCpu = cost.readCpuNanos();
        long planningCpu = cost.planningCpuNanos();
        long splitDiscoveryCpu = cost.splitDiscoveryCpuNanos();
        // APM and phone-home CPU recording — independent of the billing listener so that a failure
        // here never silently suppresses the billing call below. The CPU of the queries that did not succeed is recorded apart from
        // the one of those that succeeded, which is what is billed, so that the latter keeps matching the billing signal.
        try {
            planExecutor.dataSourceModule()
                .externalSourceMetrics()
                .recordQueryCpu(externalSourceOutcome(outcome), executionCpu, readCpu, planningCpu, splitDiscoveryCpu);
        } catch (Exception ex) {
            logger.warn("failed to record query CPU metrics", ex);
        }
        // Billing listener — kept in its own try so a CPU-recording failure above never silently skips this call.
        if (metricsCollector.equals(QueryMetricsListener.NOOP) == false) {
            try {
                Map<String, Long> metrics = new HashMap<>();
                metrics.put(QueryMetricsListener.PLANNING_NANOS, planningNanos(qp));
                metrics.put(QueryMetricsListener.PLANNING_CPU_NANOS, planningCpu);
                metrics.put(QueryMetricsListener.CPU_NANOS, executionCpu);
                metrics.put(QueryMetricsListener.DRIVER_NANOS, ci.driverNanos());
                metrics.put(QueryMetricsListener.READ_NANOS, ci.readNanos());
                metrics.put(QueryMetricsListener.READ_CPU_NANOS, readCpu);
                metrics.put(QueryMetricsListener.SPLIT_DISCOVERY_NANOS, qp.splitDiscoveryNanos());
                metrics.put(QueryMetricsListener.SPLIT_DISCOVERY_CPU_NANOS, splitDiscoveryCpu);
                metrics.put(QueryMetricsListener.BYTES_READ, ci.bytesRead());
                if (outcome == QueryMetricsListener.Outcome.CANCELLED && executionInfo.cpuCapFailure() != null) {
                    // The reason a query that is cancelled is not billed, for the collectors that tell it apart
                    metrics.put(QueryMetricsListener.QUOTA_TERMINATED, 1L);
                }
                metricsCollector.onQueryCompleted(outcome, Map.copyOf(metrics));
            } catch (Exception ex) {
                logger.warn("failed to collect query metrics", ex);
            }
        }
    }

    private static String externalSourceOutcome(QueryMetricsListener.Outcome outcome) {
        return switch (outcome) {
            case SUCCESS -> ExternalSourceMetrics.OUTCOME_SUCCESS;
            case FAILED -> ExternalSourceMetrics.OUTCOME_FAILURE;
            case CANCELLED -> ExternalSourceMetrics.OUTCOME_CANCELLED;
            // The external-source metrics have a closed set of outcomes, which the usage counters are keyed by, so a timeout is not one
            // of them: it is counted as it was before it was told apart from a cancellation.
            case TIMED_OUT -> ExternalSourceMetrics.OUTCOME_CANCELLED;
        };
    }

    /**
     * Wall time of planning. A query that failed while it was planned never stopped the planning span, so it is measured up to now.
     */
    static long planningNanos(EsqlQueryProfile queryProfile) {
        var planning = queryProfile.planning();
        return planning.timeSpan() != null ? planning.timeSpan().durationInNanos() : planning.timeSinceStarted().nanos();
    }

    void recordCCSTelemetry(Task task, EsqlExecutionInfo executionInfo, EsqlQueryRequest request, @Nullable Exception exception) {
        if (executionInfo.isCrossClusterSearch() == false
            && executionInfo.includeExecutionMetadata() != EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS) {
            return;
        }

        CCSUsage.Builder usageBuilder = new CCSUsage.Builder();
        usageBuilder.setClientFromTask(task);
        if (exception != null) {
            if (exception instanceof VerificationException ve) {
                CCSUsageTelemetry.Result failureType = classifyVerificationException(ve);
                if (failureType != CCSUsageTelemetry.Result.UNKNOWN) {
                    usageBuilder.setFailure(failureType);
                } else {
                    usageBuilder.setFailure(exception);
                }
            } else {
                usageBuilder.setFailure(exception);
            }
        }
        var took = executionInfo.overallTook();
        if (took != null) {
            usageBuilder.took(took.getMillis());
        }
        if (request.async()) {
            usageBuilder.setFeature(CCSUsageTelemetry.ASYNC_FEATURE);
        }

        AtomicInteger remotesCount = new AtomicInteger();
        executionInfo.getClusters().forEach((clusterAlias, cluster) -> {
            if (cluster.getStatus() == EsqlExecutionInfo.Cluster.Status.SKIPPED) {
                usageBuilder.skippedRemote(clusterAlias);
            } else {
                usageBuilder.perClusterUsage(clusterAlias, cluster.getTook());
            }
            if (clusterAlias.equals(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) == false) {
                remotesCount.getAndIncrement();
            }
        });
        if (remotesCount.get() == 0) {
            return;
        }
        usageBuilder.setRemotesCount(remotesCount.get());
        usageService.getEsqlUsageHolder().updateUsage(usageBuilder.build());
    }

    private CCSUsageTelemetry.Result classifyVerificationException(VerificationException exception) {
        if (exception.getDetailedMessage().contains("Unknown index")) {
            return CCSUsageTelemetry.Result.NOT_FOUND;
        }
        return CCSUsageTelemetry.Result.UNKNOWN;
    }

    private EsqlExecutionInfo getOrCreateExecutionInfo(Task task, EsqlQueryRequest request) {
        if (task instanceof EsqlQueryTask esqlQueryTask && esqlQueryTask.executionInfo() != null) {
            return esqlQueryTask.executionInfo();
        } else {
            return createEsqlExecutionInfo(request);
        }
    }

    EsqlExecutionInfo createEsqlExecutionInfo(EsqlQueryRequest request) {
        if (request.includeCCSMetadata() != null && request.includeExecutionMetadata() != null) {
            throw new VerificationException(
                "Both [include_execution_metadata] and [include_ccs_metadata] query parameters are set. Use only one"
            );
        }

        EsqlExecutionInfo.IncludeExecutionMetadata includeExecutionMetadata;
        if (Boolean.TRUE.equals(request.includeExecutionMetadata())) {
            includeExecutionMetadata = EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS;
        } else if (Boolean.TRUE.equals(request.includeCCSMetadata())) {
            includeExecutionMetadata = EsqlExecutionInfo.IncludeExecutionMetadata.CCS_ONLY;
        } else {
            includeExecutionMetadata = EsqlExecutionInfo.IncludeExecutionMetadata.NEVER;
        }
        Boolean allowPartialResults = request.allowPartialResults() != null ? request.allowPartialResults() : defaultAllowPartialResults;
        return new EsqlExecutionInfo(
            clusterAlias -> remoteClusterService.shouldSkipOnFailure(clusterAlias, allowPartialResults),
            includeExecutionMetadata
        );
    }

    /**
     * What is known to have been done by a query that failed. If its final compute completed and the failure came after it, such
     * as a cancellation or a failure while the response was built, that is everything the query did: its completion info includes
     * the intermediate computes. Otherwise it is what the computes that failed and the sub-plans that completed before them did, see
     * {@link EsqlExecutionInfo#addFailedWork}. Its peak memory covers the planning, also when no compute ran.
     */
    static DriverCompletionInfo workDoneBeforeFailure(
        EsqlExecutionInfo executionInfo,
        @Nullable DriverCompletionInfo finalWork,
        QueryScheduler.QueryPart coordination
    ) {
        DriverCompletionInfo work = finalWork != null ? finalWork : executionInfo.failedWork();
        return work.withPeakMemory(coordination.peakMemoryBytes());
    }

    /**
     * Adds the peak memory of the query on its coordinator, which covers the planning, to {@code result}.
     */
    static Versioned<Result> withPeakMemory(Versioned<Result> result, QueryScheduler.QueryPart coordination) {
        return new Versioned<>(result.inner().withPeakMemory(coordination.peakMemoryBytes()), result.minimumVersion());
    }

    /** Releases the pages here because the caller's {@link ActionListener#wrap} swallows the throw before any release path sees it. */
    static void failIfCancelled(Task task, Result result) {
        if (task instanceof CancellableTask cancellableTask && cancellableTask.isCancelled()) {
            Releasables.closeExpectNoException(result.pages());
            throw new TaskCancelledException(cancellableTask.getReasonCancelled());
        }
    }

    private EsqlQueryResponse toResponse(Task task, EsqlQueryRequest request, boolean profileEnabled, Versioned<Result> versionedResult) {
        var result = versionedResult.inner();
        // A lenient external read (e.g. a external_max_record_size truncation under a non-strict error_mode) returns fewer
        // records than the source held. Surface that as is_partial on the response — the structured counterpart of
        // the client Warning header — here at the single Result->response chokepoint, so every execution path
        // (coordinator-only, distributed, subplan/fork) is covered uniformly. External-only queries carry no
        // LOCAL_CLUSTER entry, hence the direct markPartial() rather than the per-cluster status path.
        if (result.completionInfo().partial()) {
            assert result.executionInfo() != null : "a partial completion must carry an executionInfo to surface is_partial";
            if (result.executionInfo() != null) {
                result.executionInfo().markPartial();
            }
        }
        /*
         * Shift all of ESQL's carefully maintained Warnings onto the spooky ThreadLocal
         * for render.
         */
        for (String warning : result.completionInfo().warnings()) {
            HeaderWarning.addWarning(warning);
        }
        List<ColumnInfoImpl> columns = result.schema().stream().map(c -> {
            List<String> originalTypes;
            if (c instanceof UnsupportedAttribute ua) {
                // Sort the original types so they are easier to test against and prettier.
                originalTypes = new ArrayList<>(ua.originalTypes());
                Collections.sort(originalTypes);
            } else {
                originalTypes = null;
            }
            return new ColumnInfoImpl(c.name(), c.dataType(), originalTypes, result.attributeMetadata(c.id()));
        }).toList();
        EsqlQueryResponse.Profile profile = profileEnabled
            ? new EsqlQueryResponse.Profile(
                result.completionInfo().driverProfiles(),
                result.completionInfo().planProfiles(),
                versionedResult.minimumVersion()
            )
            : null;
        if (task instanceof EsqlQueryTask asyncTask && request.keepOnCompletion()) {
            String asyncExecutionId = asyncTask.getExecutionId().getEncoded();
            return new EsqlQueryResponse(
                columns,
                result.pages(),
                result.completionInfo().documentsFound(),
                result.completionInfo().valuesLoaded(),
                result.completionInfo().rowsEmitted(),
                result.completionInfo().bytesRead(),
                result.completionInfo().readNanos(),
                result.completionInfo().readCpuNanos(),
                result.completionInfo().cpuNanos(),
                result.completionInfo().driverNanos(),
                result.completionInfo().searchLoad(),
                result.completionInfo().peakMemoryBytes(),
                profile,
                request.columnar(),
                asyncExecutionId,
                false,
                request.async(),
                QuerySettings.TIME_ZONE.get(result.configuration().resolvedSettings()),
                task.getStartTime(),
                ((EsqlQueryTask) task).getExpirationTimeMillis(),
                result.executionInfo(),
                result.approximationApplied()
            );
        }
        return new EsqlQueryResponse(
            columns,
            result.pages(),
            result.completionInfo().documentsFound(),
            result.completionInfo().valuesLoaded(),
            result.completionInfo().rowsEmitted(),
            result.completionInfo().bytesRead(),
            result.completionInfo().readNanos(),
            result.completionInfo().readCpuNanos(),
            result.completionInfo().cpuNanos(),
            result.completionInfo().driverNanos(),
            result.completionInfo().searchLoad(),
            result.completionInfo().peakMemoryBytes(),
            profile,
            request.columnar(),
            null,
            false,
            request.async(),
            QuerySettings.TIME_ZONE.get(result.configuration().resolvedSettings()),
            task.getStartTime(),
            task instanceof StoredAsyncTask<?> sat
                ? sat.getExpirationTimeMillis()
                : threadPool.absoluteTimeInMillis() + EsqlQueryRequest.DEFAULT_KEEP_ALIVE.millis(),
            result.executionInfo(),
            result.approximationApplied()
        );
    }

    /**
     * Returns the session ID from the task if it is an {@link EsqlQueryTask}, otherwise generates a new one.
     */
    static String getOrCreateSessionID(Task task) {
        return task instanceof EsqlQueryTask eqt ? eqt.sessionId() : newSessionID();
    }

    /**
     * Returns the ID for this compute session. The ID is unique within the cluster, and is used
     * to identify the compute-session across nodes. The ID is a cryptographically secure random
     * value so that exchange sinks cannot be accessed by guessing a session key.
     */
    static String newSessionID() {
        return UUIDs.randomBase64UUID();
    }

    /** The timeout of queries, which the streaming query shares so that both read the same settings. */
    EsqlQueryTimeout queryTimeout() {
        return queryTimeout;
    }

    public ExchangeService exchangeService() {
        return exchangeService;
    }

    public EnrichLookupService enrichLookupService() {
        return enrichLookupService;
    }

    @Override
    public EsqlQueryTask createTask(
        EsqlQueryRequest request,
        long id,
        String type,
        String action,
        TaskId parentTaskId,
        Map<String, String> headers,
        Map<String, String> originHeaders,
        AsyncExecutionId asyncExecutionId,
        TimeValue keepAlive
    ) {
        return new EsqlQueryTask(
            newSessionID(),
            id,
            type,
            action,
            request.queryDescription(), // Pass the query description as the task description
            parentTaskId,
            headers,
            originHeaders,
            asyncExecutionId,
            keepAlive
        ) {
            @Override
            public Status getStatus() {
                return new EsqlQueryStatus(asyncExecutionId, getKeepAlive());
            }

            @Override
            protected Scheduler.ScheduledCancellable scheduleCancellationOnExpiry(long expirationTimeMillis) {
                final long delay = Math.max(expirationTimeMillis - threadPool.absoluteTimeInMillis(), 0);
                final CancellableTask task = this;
                return threadPool.schedule(new AbstractRunnable() {
                    @Override
                    public void onFailure(Exception e) {
                        logger.warn("failed to cancel async-query on expiry", e);
                    }

                    @Override
                    protected void doRun() {
                        taskManager.cancelTaskAndDescendants(task, "keep_alive expired", false, ActionListener.noop());
                    }
                }, TimeValue.timeValueMillis(delay), threadPool.generic());
            }
        };
    }

    @Override
    public EsqlQueryResponse initialResponse(EsqlQueryTask task) {
        var asyncExecutionId = task.getExecutionId().getEncoded();
        threadPool.getThreadContext().addResponseHeader(AsyncExecutionId.ASYNC_EXECUTION_ID_HEADER, asyncExecutionId);
        threadPool.getThreadContext().addResponseHeader(AsyncExecutionId.ASYNC_EXECUTION_IS_RUNNING_HEADER, "?1");
        return new EsqlQueryResponse(
            List.of(),
            List.of(),
            0,
            0,
            null,
            false,
            asyncExecutionId,
            true, // is_running
            true, // isAsync
            ZoneOffset.UTC,
            task.getStartTime(),
            task.getExpirationTimeMillis(),
            task.executionInfo()
        );
    }

    @Override
    public EsqlQueryResponse readResponse(StreamInput inputStream) throws IOException {
        throw new AssertionError("should not reach here");
    }

    private static boolean requestIsAsync(EsqlQueryRequest request) {
        return request.async();
    }

    public LookupFromIndexService getLookupFromIndexService() {
        return lookupFromIndexService;
    }

    public ComputeService computeService() {
        return computeService;
    }

    public TransportActionServices services() {
        return services;
    }

    public EnrichPolicyResolver enrichPolicyResolver() {
        return enrichPolicyResolver;
    }

    public DatasetResolver datasetResolver() {
        return datasetResolver;
    }

    public QueryInterceptor<EsqlCaptureContext> activityInterceptor() {
        return queryInterceptor;
    }
}
