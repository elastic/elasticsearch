/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFailure;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.logging.activity.QueryInterceptor;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.elasticsearch.xpack.esql.action.QueryCost;
import org.elasticsearch.xpack.esql.action.QueryCpuCap;
import org.elasticsearch.xpack.esql.action.StreamHeader;
import org.elasticsearch.xpack.esql.analysis.AnalyzerSettings;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DatasetResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.enrich.EnrichPolicyResolver;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.StreamingOutputExec;
import org.elasticsearch.xpack.esql.querylog.EsqlCaptureContext;
import org.elasticsearch.xpack.esql.querylog.EsqlStreamCaptureContextBuilder;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.EsqlSession.PlanRunner;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.view.ViewResolver;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.plugin.TransportEsqlQueryAction.getOrCreateSessionID;

/**
 * Transport action for streaming ES|QL execution on {@code POST /_query/stream}.
 * Mirrors {@link TransportEsqlQueryAction} but delivers the schema and pages out-of-band
 * (via {@link EsqlStreamQueryRequest#streamSubscriber()}) before compute finishes, so the
 * transport task stays registered until the stream ends, which is after the consumer gets the footer, cancels or fails the stream,
 * or after the query fails. This keeps {@link org.elasticsearch.rest.action.RestCancellableNodeClient} working correctly: the task
 * remains in its close set until the stream ends, so a client disconnect issues a cancellation
 * and {@code ((CancellableTask) task)::isCancelled} flips as expected.
 */
public class TransportEsqlStreamQueryAction extends TransportAction<EsqlStreamQueryRequest, ActionResponse.Empty> {

    private static final Logger logger = LogManager.getLogger(TransportEsqlStreamQueryAction.class);

    /**
     * ES|QL types for which a field_caps {@code include_empty_fields=false} omission is a faithful
     * "this column is all null" signal: the mapper writes Lucene structures under
     * {@link org.elasticsearch.index.mapper.MappedFieldType#name()} whenever a value is present,
     * and the block loader reads them via doc values.
     *
     * <p>Deliberately excludes {@code AGGREGATE_METRIC_DOUBLE}, which reports
     * {@code isAggregatable() == true} unconditionally while writing its doc values under
     * {@code <name>.min}/{@code .max}/..., and has no {@code fieldHasValue} override —
     * so field_caps reports it empty even when fully populated.
     * Adding a type here without confirming both properties is a data-loss bug.
     */
    private static final Set<DataType> FIELD_CAPS_EMPTINESS_IS_TRUSTWORTHY = Set.of(
        DataType.KEYWORD,
        DataType.BOOLEAN,
        DataType.LONG,
        DataType.INTEGER,
        DataType.SHORT,
        DataType.BYTE,
        DataType.UNSIGNED_LONG,
        DataType.DOUBLE,
        DataType.FLOAT,
        DataType.HALF_FLOAT,
        DataType.SCALED_FLOAT,
        DataType.DATETIME,
        DataType.DATE_NANOS,
        DataType.IP,
        DataType.VERSION,
        DataType.GEO_POINT,
        DataType.CARTESIAN_POINT,
        DataType.GEO_SHAPE,
        DataType.CARTESIAN_SHAPE
    );

    private final ThreadPool threadPool;
    private final PlanExecutor planExecutor;
    private final ComputeService computeService;
    private final EnrichPolicyResolver enrichPolicyResolver;
    private final ViewResolver viewResolver;
    private final DatasetResolver datasetResolver;
    private final RemoteClusterService remoteClusterService;
    private final TransportActionServices services;
    private final ClusterService clusterService;
    private final Executor requestExecutor;
    private final Client client;
    private final QueryInterceptor<EsqlCaptureContext> queryInterceptor;
    private final TransportEsqlQueryAction transportEsqlQueryAction;
    private volatile boolean defaultAllowPartialResults;
    private volatile int resultTruncationMaxSize;
    private volatile int resultTruncationDefaultSize;
    private volatile int timeseriesResultTruncationMaxSize;
    private volatile int timeseriesResultTruncationDefaultSize;

    // TODO: Depend on ComputeService/TransportActionServices/EnrichPolicyResolver/DatasetResolver
    // directly instead of on TransportEsqlQueryAction. Blocked on those four being constructed
    // inside TransportEsqlQueryAction's constructor rather than registered as injectable components.
    @Inject
    @SuppressWarnings("this-escape")
    public TransportEsqlStreamQueryAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ThreadPool threadPool,
        PlanExecutor planExecutor,
        TransportEsqlQueryAction transportEsqlQueryAction,
        ClusterService clusterService,
        ViewResolver viewResolver,
        Client client
    ) {
        super(EsqlStreamQueryAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.threadPool = threadPool;
        this.planExecutor = planExecutor;
        this.services = transportEsqlQueryAction.services();
        this.computeService = transportEsqlQueryAction.computeService();
        this.enrichPolicyResolver = transportEsqlQueryAction.enrichPolicyResolver();
        this.datasetResolver = transportEsqlQueryAction.datasetResolver();
        this.queryInterceptor = transportEsqlQueryAction.activityInterceptor();
        this.transportEsqlQueryAction = transportEsqlQueryAction;
        this.clusterService = clusterService;
        this.viewResolver = viewResolver;
        this.requestExecutor = threadPool.executor(ThreadPool.Names.SEARCH);
        this.remoteClusterService = transportService.getRemoteClusterService();
        this.client = client;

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
    }

    @Override
    protected void doExecute(Task task, EsqlStreamQueryRequest request, ActionListener<ActionResponse.Empty> listener) {
        // The security headers of the user who starts the query. They are stored with the stream, so that a later request for the
        // stream can be checked against its creator. They are taken at the start of the action, as an async query takes them when
        // its task is created, so that what is stored does not depend on which thread starts the stream later.
        Map<String, String> originHeaders = ClientHelper.getPersistableSafeSecurityHeaders(
            threadPool.getThreadContext(),
            clusterService.state()
        );
        // The task keeps them too, for the delete or cancel of a stream: it will check its caller against them while nothing is stored yet.
        streamTask(task).setOriginHeaders(originHeaders);
        ActionListener<ActionResponse.Empty> failingStream = listener.delegateResponse(
            (l, e) -> request.streamSubscriber().failBeforeStart(null, e, l)
        );
        requestExecutor.execute(ActionRunnable.wrap(failingStream, l -> prepareAndExecuteWithLogging(task, request, originHeaders, l)));
    }

    private void prepareAndExecuteWithLogging(
        Task task,
        EsqlStreamQueryRequest request,
        Map<String, String> originHeaders,
        ActionListener<ActionResponse.Empty> listener
    ) {
        if (request.allowPartialResults() == null) {
            request.defaultAllowPartialResults(defaultAllowPartialResults);
        }
        EsqlExecutionInfo executionInfo = transportEsqlQueryAction.createEsqlExecutionInfo(request);
        PageStreamPublisher publisher = new PageStreamPublisher();
        AtomicReference<Result> resultRef = new AtomicReference<>();
        queryInterceptor.wrapAndRun(
            listener,
            new EsqlStreamCaptureContextBuilder(task, request, executionInfo, publisher, resultRef::get),
            l -> innerExecute(task, request, originHeaders, executionInfo, publisher, resultRef, l)
        );
    }

    private void innerExecute(
        Task task,
        EsqlStreamQueryRequest request,
        Map<String, String> originHeaders,
        EsqlExecutionInfo executionInfo,
        PageStreamPublisher publisher,
        AtomicReference<Result> resultRef,
        ActionListener<ActionResponse.Empty> streamListener
    ) {
        // The coordination part lives until the query completes, so planning charges the query's breaker too.
        // Close it before the caller listener, so work that listener starts does not observe this part as still open.
        QueryScheduler.QueryPart coordination = computeService.coordinate(task);
        ActionListener<ActionResponse.Empty> listener = ActionListener.releaseBefore(coordination, streamListener);
        EsqlFlags flags = computeService.createFlags();
        String sessionId = getOrCreateSessionID(task);
        AtomicBoolean streamStarted = new AtomicBoolean(false);
        AtomicBoolean outputRunSeen = new AtomicBoolean(false);
        // Set just before this action hands the publisher its end (the footer or a failure), so the close listener below can
        // tell a response that ended early (a limit, or a client that went away) from one that simply finished.
        AtomicBoolean computeDone = new AtomicBoolean(false);
        publisher.addCloseListener(ActionListener.running(() -> {
            if (computeDone.get() == false) {
                // The response was released while the query was still producing rows, for example because it ended at max_rows
                // or max_bytes. The connection is still open, so nothing else would stop the query.
                taskManager.cancelTaskAndDescendants(
                    (CancellableTask) task,
                    "the streaming response ended before the query finished",
                    false,
                    ActionListener.noop()
                );
            }
        }));
        AtomicReference<Map<NameId, Map<String, Object>>> columnMetadataRef = new AtomicReference<>();
        DriverCompletionInfo.AtomicAccumulator completedWork = new DriverCompletionInfo.AtomicAccumulator();
        BooleanSupplier isPartialSoFar = partialSoFar(executionInfo, completedWork);
        // The stream is started from one of two places, depending on whether the query runs a plan that produces rows. What
        // does not depend on the place is bound here, once, so that neither place can leave out the owner of the stream.
        StreamStarter streamStarter = (columns, nullColumns, zoneId) -> startStream(
            request,
            publisher,
            streamStarted,
            columns,
            nullColumns,
            zoneId,
            streamTask(task).streamId(),
            isPartialSoFar,
            completedWork::warnings,
            originHeaders,
            streamTask(task)::onWriterCreated
        );
        // The metrics of the query are reported once, with the first outcome that is decided for it.
        AtomicBoolean metricsCollected = new AtomicBoolean();
        // the completion info of the final compute, once it completed
        AtomicReference<DriverCompletionInfo> finalWork = new AtomicReference<>();

        PlanRunner planRunner = new PlanRunner() {
            @Override
            public void columnMetadata(Map<NameId, Map<String, Object>> columnMetadata) {
                columnMetadataRef.set(columnMetadata);
            }

            @Override
            public void run(
                Role role,
                PhysicalPlan plan,
                Configuration configuration,
                FoldContext foldCtx,
                PlanTimeProfile planTimeProfile,
                ByteSizeValue maxResultSize,
                ActionListener<Result> resultListener
            ) {
                if (QuerySettings.UNMAPPED_FIELDS.get(configuration.resolvedSettings()).loadsAllUnmappedFields()) {
                    throw new IllegalArgumentException("[unmapped_fields=LOAD_ALL] cannot be used with [POST /_query/stream]");
                }
                if (role == PlanRunner.Role.INTERMEDIATE) {
                    computeService.execute(
                        sessionId,
                        (CancellableTask) task,
                        flags,
                        plan,
                        configuration,
                        foldCtx,
                        executionInfo,
                        planTimeProfile,
                        maxResultSize,
                        resultListener.map(r -> {
                            completedWork.accumulate(r.completionInfo());
                            return r;
                        })
                    );
                    return;
                }

                if (outputRunSeen.compareAndSet(false, true) == false) {
                    throw new IllegalStateException("a streaming query may only run one OUTPUT plan; got a second one");
                }

                assert columnMetadataRef.get() != null : "columnMetadata() must be called before run() for the OUTPUT plan";
                List<ColumnInfoImpl> columns = buildColumns(plan.output(), columnMetadataRef.get());

                Consumer<boolean[]> startCompute = nullColumns -> {
                    try {
                        StreamingOutputExec streamingPlan = new StreamingOutputExec(plan, publisher);
                        Exception startFailure = streamStarter.start(
                            columns,
                            nullColumns,
                            QuerySettings.TIME_ZONE.get(configuration.resolvedSettings())
                        );
                        if (startFailure != null) {
                            resultListener.onFailure(startFailure);
                            return;
                        }
                        computeService.execute(
                            sessionId,
                            (CancellableTask) task,
                            flags,
                            streamingPlan,
                            configuration,
                            foldCtx,
                            executionInfo,
                            planTimeProfile,
                            maxResultSize,
                            resultListener
                        );
                    } catch (Exception e) {
                        resultListener.onFailure(e);
                    }
                };

                if (request.dropNullColumns()) {
                    boolean[] noColumnsDropped = new boolean[columns.size()];
                    AttributeMap<Attribute> aliasSources = collectAliasSources(plan);
                    String[] fieldNames = resolveIndexFieldNames(plan.output(), aliasSources, collectIndexFieldIds(plan));
                    Set<String> indexNames = collectIndexNames(plan);
                    Set<String> indexFieldNames = new HashSet<>();
                    for (String name : fieldNames) {
                        if (name != null) {
                            indexFieldNames.add(name);
                        }
                    }
                    if (indexFieldNames.isEmpty() || indexNames.isEmpty()) {
                        startCompute.accept(noColumnsDropped);
                    } else {
                        client.execute(
                            TransportFieldCapabilitiesAction.TYPE,
                            probeRequest(indexNames, indexFieldNames, false, true),
                            ActionListener.wrap(response -> {
                                boolean[] nullColumns = computeNullColumns(response, fieldNames);
                                // A flattened key is not reported by field caps, and its field can look empty too, so the names
                                // flagged as empty that are under another field are checked against the mapping of each index:
                                // an index that maps the name itself does not read it as a key
                                Set<String> lookupFields = flattenedKeyLookupFields(nullColumns, fieldNames);
                                if (lookupFields.isEmpty()) {
                                    startCompute.accept(nullColumns);
                                } else {
                                    client.execute(
                                        TransportFieldCapabilitiesAction.TYPE,
                                        probeRequest(indexNames, lookupFields, true, false),
                                        ActionListener.wrap(
                                            mapping -> startCompute.accept(keepFlattenedKeys(mapping, nullColumns, fieldNames)),
                                            ex -> {
                                                logger.warn(
                                                    "drop_null_columns: failed to look up flattened fields; keys will be shown",
                                                    ex
                                                );
                                                startCompute.accept(keepNamesUnderOtherFields(nullColumns, fieldNames));
                                            }
                                        )
                                    );
                                }
                            }, ex -> {
                                logger.warn("drop_null_columns: failed to check for empty fields; all columns will be shown", ex);
                                startCompute.accept(noColumnsDropped);
                            })
                        );
                    }
                } else {
                    startCompute.accept(null);
                }
            }
        };

        // The whole query is held to the cap it started with
        executionInfo.cpuCapNanos(computeService.maxQueryCpuNanos());
        planExecutor.esql(
            request,
            sessionId,
            clusterService.state().getMinTransportVersion(),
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
                Versioned<Result> versionedResult = TransportEsqlQueryAction.withPeakMemory(completed, coordination);
                Result result = versionedResult.inner();
                finalWork.set(result.completionInfo());
                try {
                    TransportEsqlQueryAction.failIfCancelled(task, result);
                } catch (TaskCancelledException cancelled) {
                    // The compute completed, and the query turns into a failure: its work is not lost with the result.
                    transportEsqlQueryAction.collectMetricsOnce(
                        metricsCollected,
                        executionInfo,
                        result.completionInfo(),
                        QueryMetricsListener.Outcome.CANCELLED
                    );
                    executionInfo.addFailedWork(result.completionInfo());
                    throw cancelled;
                }
                transportEsqlQueryAction.recordCCSTelemetry(task, executionInfo, request, null);
                markPartialFromCompletionInfo(result);
                resultRef.set(result);
                if (streamStarted.get() == false) {
                    assert outputRunSeen.get() == false : "an OUTPUT plan ran but the stream was never started";
                    List<ColumnInfoImpl> columns = buildColumns(result.schema(), result.attributeMetadata());
                    Exception startFailure = streamStarter.start(
                        columns,
                        request.dropNullColumns() ? new boolean[columns.size()] : null,
                        QuerySettings.TIME_ZONE.get(result.configuration().resolvedSettings())
                    );
                    if (startFailure != null) {
                        // The compute completed and nobody reads the result: its work is still reported.
                        transportEsqlQueryAction.collectMetricsOnce(
                            metricsCollected,
                            executionInfo,
                            result.completionInfo(),
                            PlanExecutor.outcomeOf(startFailure)
                        );
                        listener.onFailure(startFailure);
                        return;
                    }
                    publisher.registerProducer().finish();
                }
                assert streamStarted.get() : "the footer must not be delivered before the stream is started";
                long tookMillis = tookMillis(executionInfo);
                List<String> warnings = footerWarnings(threadPool.getThreadContext(), result.completionInfo());
                ChunkedToXContent profile = request.profile()
                    ? EsqlQueryResponse.profileXContent(
                        new EsqlQueryResponse.Profile(
                            result.completionInfo().driverProfiles(),
                            result.completionInfo().planProfiles(),
                            versionedResult.minimumVersion()
                        ),
                        executionInfo,
                        QueryCost.ifExternalSource(executionInfo, result.completionInfo())
                    )
                    : null;
                computeDone.set(true);
                publisher.completeWithFooter(
                    new StreamFooter(
                        200,
                        tookMillis,
                        executionInfo.isPartial(),
                        warnings,
                        result.completionInfo(),
                        footerClusters(executionInfo),
                        null,
                        profile,
                        true,
                        0L
                    )
                );
                planExecutor.metrics().recordTook(tookMillis);
                transportEsqlQueryAction.collectMetricsOnce(
                    metricsCollected,
                    executionInfo,
                    result.completionInfo(),
                    QueryMetricsListener.Outcome.SUCCESS
                );
                publisher.addCloseListener(ActionListener.running(() -> {
                    Exception consumerFailure = publisher.failure();
                    if (consumerFailure != null) {
                        listener.onFailure(consumerFailure);
                    } else {
                        listener.onResponse(ActionResponse.Empty.INSTANCE);
                    }
                }));
                CancellableTask cancellableTask = (CancellableTask) task;
                cancellableTask.addListener(() -> publisher.failStream(new TaskCancelledException(cancellableTask.getReasonCancelled())));
            }, failure -> {
                computeDone.set(true);
                // A query that was cut by the cap on its CPU time is reported with the failure that names the cap
                Exception ex = QueryCpuCap.resolve(failure, executionInfo);
                transportEsqlQueryAction.recordCCSTelemetry(task, executionInfo, request, ex);
                DriverCompletionInfo workDone = TransportEsqlQueryAction.workDoneBeforeFailure(
                    executionInfo,
                    finalWork.get(),
                    coordination
                );
                transportEsqlQueryAction.collectMetricsOnce(metricsCollected, executionInfo, workDone, PlanExecutor.outcomeOf(ex));
                StreamFooter footer = failureFooter(
                    ex,
                    executionInfo,
                    completedWork.finish(),
                    workDone.peakMemoryBytes(),
                    threadPool.getThreadContext()
                );
                executionInfo.addFailedWork(DriverCompletionInfo.EMPTY.withPeakMemory(footer.failedPeakMemoryBytes()));
                Exception actionFailure = withConsumerFailure(publisher, ex);
                if (streamStarted.get()) {
                    publisher.failStream(ex, footer);
                    listener.onFailure(actionFailure);
                } else {
                    request.streamSubscriber().failBeforeStart(footer, actionFailure, listener);
                }
            })
        );
    }

    private static Exception withConsumerFailure(PageStreamPublisher publisher, Exception computeFailure) {
        Exception consumerFailure = publisher.failure();
        if (consumerFailure == null || consumerFailure == computeFailure) {
            return computeFailure;
        }
        consumerFailure.addSuppressed(computeFailure);
        return consumerFailure;
    }

    /**
     * What is known to have been done by a query that failed. If its final compute completed and the failure came after it, for
     * example while the footer was written, that is everything the query did: its completion info includes the intermediate computes.
     * Otherwise it is what the computes that failed and the sub-plans that completed before them did, see
     * {@link EsqlExecutionInfo#addFailedWork}.
     */
    public static DriverCompletionInfo workDoneBeforeFailure(EsqlExecutionInfo executionInfo, @Nullable Result finalResult) {
        return finalResult != null ? finalResult.completionInfo() : executionInfo.failedWork();
    }

    static ToXContent footerClusters(EsqlExecutionInfo executionInfo) {
        if (executionInfo.hasMetadataToReport() == false) {
            return null;
        }
        return ChunkedToXContent.wrapAsToXContent(executionInfo);
    }

    /**
     * The task of this action, which {@link EsqlStreamQueryRequest#createTask} creates. It holds the id of the stream.
     */
    private static EsqlStreamQueryRequestTask streamTask(Task task) {
        if (task instanceof EsqlStreamQueryRequestTask streamTask) {
            return streamTask;
        }
        throw new IllegalStateException("the task of a stream query must be an [" + EsqlStreamQueryRequestTask.class.getSimpleName() + "]");
    }

    /** Starts the stream of a query, see {@link #startStream}. */
    @FunctionalInterface
    private interface StreamStarter {
        /**
         * @return the failure that kept the stream from starting, or {@code null}
         */
        Exception start(List<ColumnInfoImpl> columns, boolean[] nullColumns, ZoneId zoneId);
    }

    private static Exception startStream(
        EsqlStreamQueryRequest request,
        PageStreamPublisher publisher,
        AtomicBoolean streamStarted,
        List<ColumnInfoImpl> columns,
        boolean[] nullColumns,
        ZoneId zoneId,
        StreamId streamId,
        BooleanSupplier isPartial,
        Supplier<Set<String>> completedWarnings,
        Map<String, String> originHeaders,
        Consumer<SubscribableListener<Void>> onWriterCreated
    ) {
        request.streamSubscriber()
            .start(
                new StreamHeader(
                    columns,
                    nullColumns,
                    zoneId,
                    streamId,
                    null,
                    isPartial,
                    completedWarnings,
                    originHeaders,
                    onWriterCreated
                ),
                publisher
            );
        Exception startFailure = publisher.failure();
        if (startFailure != null) {
            return startFailure;
        }
        streamStarted.set(true);
        return null;
    }

    static List<ColumnInfoImpl> buildColumns(List<Attribute> output, Map<NameId, Map<String, Object>> columnMetadata) {
        return output.stream().map(c -> {
            List<String> originalTypes = null;
            if (c instanceof UnsupportedAttribute ua) {
                originalTypes = new ArrayList<>(ua.originalTypes());
                Collections.sort(originalTypes);
            }
            return new ColumnInfoImpl(c.name(), c.dataType(), originalTypes, columnMetadata.get(c.id()));
        }).toList();
    }

    static AttributeMap<Attribute> collectAliasSources(PhysicalPlan plan) {
        AttributeMap.Builder<Attribute> builder = AttributeMap.builder();
        plan.forEachExpressionDown(Alias.class, alias -> {
            if (alias.child() instanceof Attribute attr) {
                builder.put(alias.toAttribute(), attr);
            }
        });
        plan.forEachDown(FragmentExec.class, frag -> frag.fragment().forEachExpressionDown(Alias.class, alias -> {
            if (alias.child() instanceof Attribute attr) {
                builder.put(alias.toAttribute(), attr);
            }
        }));
        return builder.build();
    }

    /**
     * The index field behind each output column, or {@code null} for a column that must not be dropped.
     *
     * <p>A column is a candidate only if it is a field of an index relation whose indices the probe asks, see
     * {@code indexFieldIds}. Other sources also produce {@link FieldAttribute}s, such as {@code EQL} and
     * {@code NESTED_EXPAND}, but field caps of the probed indices says nothing about them (the probe hides nested fields), so
     * reading their absence as "empty" would drop columns that have values.
     *
     * @param indexFieldIds the ids of the fields of the index relations in the plan, see {@link #collectIndexFieldIds}
     */
    static String[] resolveIndexFieldNames(List<Attribute> output, AttributeMap<Attribute> aliasSources, Set<NameId> indexFieldIds) {
        String[] fieldNames = new String[output.size()];
        for (int i = 0; i < output.size(); i++) {
            Attribute terminal = resolveAliasChain(output.get(i), aliasSources);
            if (terminal instanceof FieldAttribute fa
                && (terminal instanceof UnsupportedAttribute) == false
                && indexFieldIds.contains(fa.id())
                // field_caps only sees mappings, so it cannot vouch that a field loaded from _source is empty
                // A key of a flattened field is resolved as a keyword and passes here; computeNullColumns vets it through its root
                && fa.isPotentiallyUnmapped() == false
                && fa.field().isAggregatable()
                && FIELD_CAPS_EMPTINESS_IS_TRUSTWORTHY.contains(fa.dataType())) {
                fieldNames[i] = fa.fieldName().string();
            }
        }
        return fieldNames;
    }

    /**
     * Follows {@code aliasSources} from {@code attribute} to the attribute it is a copy of. Unlike
     * {@link AttributeMap#resolve}, a chain that loops back on itself is not an error: it returns {@code null}, so the column is
     * kept instead of the query failing.
     */
    private static Attribute resolveAliasChain(Attribute attribute, AttributeMap<Attribute> aliasSources) {
        Set<NameId> visited = new HashSet<>();
        Attribute current = attribute;
        while (true) {
            Attribute next = aliasSources.get(current);
            if (next == null || next.id().equals(current.id())) {
                return current;
            }
            if (visited.add(current.id()) == false) {
                return null;
            }
            current = next;
        }
    }

    /** The ids of the fields of the index relations in {@code plan}, the only columns that the probe can vouch for. */
    static Set<NameId> collectIndexFieldIds(PhysicalPlan plan) {
        Set<NameId> ids = new HashSet<>();
        plan.forEachDown(FragmentExec.class, frag -> frag.fragment().forEachDown(EsRelation.class, rel -> {
            for (Attribute attribute : rel.output()) {
                ids.add(attribute.id());
            }
        }));
        return ids;
    }

    static Set<String> collectIndexNames(PhysicalPlan plan) {
        Set<String> names = new HashSet<>();
        plan.forEachDown(
            FragmentExec.class,
            frag -> frag.fragment().forEachDown(EsRelation.class, rel -> names.addAll(rel.concreteQualifiedIndices()))
        );
        return names;
    }

    /**
     * A field caps request for the {@code drop_null_columns} probes.
     *
     * @param includeEmptyFields {@code false} for the emptiness probe, which reports only fields that have values;
     *                           {@code true} to read the mapping of fields whether or not they have values
     * @param mergeResults       {@code false} to get the fields of each index separately, to tell which index maps what
     */
    private static FieldCapabilitiesRequest probeRequest(
        Set<String> indices,
        Set<String> fields,
        boolean includeEmptyFields,
        boolean mergeResults
    ) {
        FieldCapabilitiesRequest fieldCapsRequest = new FieldCapabilitiesRequest();
        fieldCapsRequest.setMergeResults(mergeResults);
        fieldCapsRequest.indices(indices.toArray(String[]::new));
        fieldCapsRequest.fields(fields.toArray(String[]::new));
        fieldCapsRequest.includeEmptyFields(includeEmptyFields);
        fieldCapsRequest.indicesOptions(IndexResolver.DEFAULT_OPTIONS);
        fieldCapsRequest.returnLocalAll(false);
        fieldCapsRequest.filters("-nested");
        return fieldCapsRequest;
    }

    /**
     * Maps the {@code drop_null_columns} emptiness-probe response onto one "this column is empty
     * index-wide" flag per output column.
     *
     * <p>The probe runs with {@code includeEmptyFields(false)}, so a field is reported only if it has
     * values in at least one index that answered. A field_caps response is therefore only authoritative
     * about emptiness when every targeted index answered. The coordinator invokes {@code onFailure}
     * only when <em>every</em> index fails; a partial failure — and an all-index timeout, which yields
     * no fields at all — arrives here instead as a successful response carrying a non-empty
     * {@link FieldCapabilitiesResponse#getFailures()}. That is why this check cannot live in the
     * listener's failure handler. Reading a field's absence from an incomplete map as "empty" would
     * drop columns that are populated in exactly the index we could not reach, so an incomplete probe
     * drops nothing, matching the total-failure fallback.
     *
     * <p>Field caps does not report the keys of a {@code flattened} field, and can omit the field itself even when its
     * keys have values. So a flagged name that is under another field may be such a key; {@link #keepFlattenedKeys}
     * vets those names against the mapping of each index.
     *
     * @param response   the emptiness-probe {@link FieldCapabilitiesResponse}
     * @param fieldNames one entry per output column: the underlying index field name, or {@code null}
     *                   for columns not backed by an index field, which are never dropped
     * @return one flag per output column, parallel to {@code fieldNames}; {@code true} means the column
     *         may be trimmed. Never {@code null}.
     */
    static boolean[] computeNullColumns(FieldCapabilitiesResponse response, String[] fieldNames) {
        boolean[] nullColumns = new boolean[fieldNames.length];
        List<FieldCapabilitiesFailure> failures = response.getFailures();
        if (failures.isEmpty() == false) {
            logger.warn(
                "drop_null_columns: empty-field check did not reach [{}] index(es), first failed {}; all columns will be shown",
                response.getFailedIndicesCount(),
                Arrays.toString(failures.get(0).getIndices()),
                failures.get(0).getException()
            );
            return nullColumns;
        }
        Set<String> nonEmptyFields = response.get().keySet();
        for (int i = 0; i < fieldNames.length; i++) {
            if (fieldNames[i] != null && nonEmptyFields.contains(fieldNames[i]) == false) {
                nullColumns[i] = true;
            }
        }
        return nullColumns;
    }

    /**
     * The fields {@link #keepFlattenedKeys} needs the mapping of, for the columns flagged as empty that may be a key of a
     * flattened field: every path above each such name, and the name itself, to tell the indices that map it from those
     * that may read it as a key.
     *
     * @return the flagged names that are under another field and the paths above them; empty if there is no such name
     */
    static Set<String> flattenedKeyLookupFields(boolean[] nullColumns, String[] fieldNames) {
        Set<String> lookupFields = new HashSet<>();
        for (int i = 0; i < fieldNames.length; i++) {
            if (nullColumns[i] && fieldNames[i] != null) {
                List<String> parents = parentPaths(fieldNames[i]);
                if (parents.isEmpty() == false) {
                    lookupFields.addAll(parents);
                    lookupFields.add(fieldNames[i]);
                }
            }
        }
        return lookupFields;
    }

    /**
     * Keeps the columns flagged as empty that may be keys of a {@code flattened} field.
     *
     * <p>The emptiness probe can omit a {@code flattened} field that has values: with {@code index: false} on an index
     * created without root doc values, the values are stored only in {@code <field>._keyed}, and values over
     * {@code ignore_above} only in {@code <field>._keyed._ignored}. Field caps never reports the keys either. So a
     * flagged name under a field that an index maps as {@code flattened} may be a key with values, and is kept.
     *
     * <p>An index reads a name as a key only if it does not map the name itself, as an explicit mapping wins over the key.
     * So the name is kept only if some index maps a flattened parent and not the name. Indices that share a mapping share one
     * map, so each distinct mapping is checked once, not each index.
     *
     * <p>An incomplete {@code mapping} can not rule a flattened parent out, so it falls back to
     * {@link #keepNamesUnderOtherFields}.
     *
     * @param mapping     the unmerged response to a request for {@link #flattenedKeyLookupFields}, with empty fields included
     * @param nullColumns the flags from {@link #computeNullColumns}
     * @param fieldNames  one entry per output column, parallel to {@code nullColumns}
     * @return a copy of {@code nullColumns} without the columns that may be flattened keys
     */
    static boolean[] keepFlattenedKeys(FieldCapabilitiesResponse mapping, boolean[] nullColumns, String[] fieldNames) {
        List<FieldCapabilitiesFailure> failures = mapping.getFailures();
        if (failures.isEmpty() == false) {
            logger.warn(
                "drop_null_columns: flattened-field check did not reach [{}] index(es), first failed {}; keys will be shown",
                mapping.getFailedIndicesCount(),
                Arrays.toString(failures.get(0).getIndices()),
                failures.get(0).getException()
            );
            return keepNamesUnderOtherFields(nullColumns, fieldNames);
        }
        // Indices with the same mapping share one map, so each distinct mapping is checked once
        Map<Map<String, IndexFieldCapabilities>, Set<String>> flattenedByMapping = new IdentityHashMap<>();
        for (FieldCapabilitiesIndexResponse index : mapping.getIndexResponses()) {
            flattenedByMapping.computeIfAbsent(index.get(), TransportEsqlStreamQueryAction::flattenedNames);
        }
        // A mapping with no flattened field holds no keys
        flattenedByMapping.values().removeIf(Set::isEmpty);
        boolean[] trimmable = nullColumns.clone();
        if (flattenedByMapping.isEmpty()) {
            return trimmable;
        }
        for (int i = 0; i < fieldNames.length; i++) {
            if (trimmable[i] && mayBeKeyInSomeMapping(flattenedByMapping, fieldNames[i], parentPaths(fieldNames[i]))) {
                trimmable[i] = false;
            }
        }
        return trimmable;
    }

    /** The names that a mapping maps as {@code flattened}. */
    private static Set<String> flattenedNames(Map<String, IndexFieldCapabilities> fields) {
        Set<String> names = new HashSet<>();
        for (Map.Entry<String, IndexFieldCapabilities> field : fields.entrySet()) {
            if (FlattenedFieldMapper.CONTENT_TYPE.equals(field.getValue().type())) {
                names.add(field.getKey());
            }
        }
        return names;
    }

    /**
     * The fallback when the flattened-field mapping is unknown for some index: a flagged name under another field
     * may be a key there, so it is kept; a name with no parent can not be a key, and stays flagged.
     *
     * @return a copy of {@code nullColumns} without the columns whose names are under another field
     */
    static boolean[] keepNamesUnderOtherFields(boolean[] nullColumns, String[] fieldNames) {
        boolean[] trimmable = nullColumns.clone();
        for (int i = 0; i < fieldNames.length; i++) {
            if (trimmable[i] && parentPaths(fieldNames[i]).isEmpty() == false) {
                trimmable[i] = false;
            }
        }
        return trimmable;
    }

    /**
     * Whether a mapping maps a path in {@code parents} as {@code flattened} and does not map {@code name} itself.
     *
     * @param flattenedByMapping each distinct mapping, with the names it maps as {@code flattened}
     */
    private static boolean mayBeKeyInSomeMapping(
        Map<Map<String, IndexFieldCapabilities>, Set<String>> flattenedByMapping,
        String name,
        List<String> parents
    ) {
        for (Map.Entry<Map<String, IndexFieldCapabilities>, Set<String>> mapping : flattenedByMapping.entrySet()) {
            if (mapping.getKey().containsKey(name)) {
                continue;
            }
            for (String parent : parents) {
                if (mapping.getValue().contains(parent)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Every path above {@code name}, the shortest first: {@code a.b.c} is under {@code a} and {@code a.b}. */
    static List<String> parentPaths(String name) {
        List<String> parents = new ArrayList<>();
        for (int dot = name.indexOf('.'); dot > 0; dot = name.indexOf('.', dot + 1)) {
            parents.add(name.substring(0, dot));
        }
        return parents;
    }

    static void markPartialFromCompletionInfo(Result result) {
        if (result.completionInfo().partial()) {
            assert result.executionInfo() != null : "a partial completion must carry an executionInfo to surface is_partial";
            if (result.executionInfo() != null) {
                result.executionInfo().markPartial();
            }
        }
    }

    public static List<String> footerWarnings(ThreadContext threadContext, DriverCompletionInfo completionInfo) {
        return footerWarnings(threadContext, completionInfo.warnings());
    }

    /** The driver warnings followed by the warning headers in the thread context, without duplicates. */
    public static List<String> footerWarnings(ThreadContext threadContext, Collection<String> driverWarnings) {
        LinkedHashSet<String> warnings = new LinkedHashSet<>(driverWarnings);
        for (String header : threadContext.getResponseHeaders().getOrDefault("Warning", List.of())) {
            warnings.add(HeaderWarning.decodeAndUnescape(HeaderWarning.extractWarningValueFromWarningHeader(header, false)));
        }
        return List.copyOf(warnings);
    }

    static long tookMillis(EsqlExecutionInfo executionInfo) {
        return executionInfo.tookOrElapsed().millis();
    }

    /**
     * A live view of whether the query is partial so far: the execution info's flag, or work already completed by an earlier
     * phase. This is the same condition {@link #failureFooter} reports, so a response that ends at a limit agrees with one that fails.
     * The warnings that explain it travel alongside, as {@link DriverCompletionInfo.AtomicAccumulator#warnings()}.
     */
    static BooleanSupplier partialSoFar(EsqlExecutionInfo executionInfo, DriverCompletionInfo.AtomicAccumulator completedWork) {
        return () -> executionInfo.isPartial() || completedWork.partial();
    }

    /**
     * The footer of a failed query. It reports no stats, but the peak memory, the highest of {@code peakMemoryBytes} and the peak of
     * {@code completedWork}, since it tells how close the query came to the memory limits.
     */
    static StreamFooter failureFooter(
        Exception ex,
        EsqlExecutionInfo executionInfo,
        DriverCompletionInfo completedWork,
        long peakMemoryBytes,
        ThreadContext threadContext
    ) {
        return new StreamFooter(
            ExceptionsHelper.status(ex).getStatus(),
            tookMillis(executionInfo),
            executionInfo.isPartial() || completedWork.partial(),
            footerWarnings(threadContext, completedWork),
            null,
            null,
            ex,
            null,
            false,
            Math.max(peakMemoryBytes, completedWork.peakMemoryBytes())
        );
    }

    protected Executor externalBlobStoreExecutor() {
        return threadPool.executor(EsqlPlugin.externalBlobStorePool());
    }

    protected int externalSourceConcurrency() {
        return ExternalSourceSettings.blobStoreConcurrency(clusterService.getSettings());
    }
}
