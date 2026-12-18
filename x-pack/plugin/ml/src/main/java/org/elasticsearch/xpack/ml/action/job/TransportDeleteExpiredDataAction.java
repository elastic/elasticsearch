/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.action.job;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.reindex.AbstractBulkByPaginatedSearchRequest;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.common.notifications.AbstractAuditor;
import org.elasticsearch.xpack.core.ml.action.DeleteExpiredDataAction;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.job.persistence.JobConfigProvider;
import org.elasticsearch.xpack.ml.job.persistence.JobResultsProvider;
import org.elasticsearch.xpack.ml.job.persistence.SearchAfterJobsIterator;
import org.elasticsearch.xpack.ml.job.retention.EmptyStateIndexRemover;
import org.elasticsearch.xpack.ml.job.retention.ExpiredAnnotationsRemover;
import org.elasticsearch.xpack.ml.job.retention.ExpiredForecastsRemover;
import org.elasticsearch.xpack.ml.job.retention.ExpiredModelSizeStatsRemover;
import org.elasticsearch.xpack.ml.job.retention.ExpiredModelSnapshotsRemover;
import org.elasticsearch.xpack.ml.job.retention.ExpiredResultsRemover;
import org.elasticsearch.xpack.ml.job.retention.MlDataRemover;
import org.elasticsearch.xpack.ml.job.retention.TimeBudgetedDataRemover;
import org.elasticsearch.xpack.ml.job.retention.UnusedStateRemover;
import org.elasticsearch.xpack.ml.job.retention.UnusedStatsRemover;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;
import org.elasticsearch.xpack.ml.utils.VolatileCursorIterator;
import org.elasticsearch.xpack.ml.utils.persistence.WrappedBatchedJobsIterator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

public class TransportDeleteExpiredDataAction extends HandledTransportAction<
    DeleteExpiredDataAction.Request,
    DeleteExpiredDataAction.Response> {

    private static final Logger logger = LogManager.getLogger(TransportDeleteExpiredDataAction.class);

    /**
     * The model size stats remover runs first, because it needs the buckets before results retention removes them. Its first
     * runs can have a large backlog, so it can use only this fraction of the maintenance time. The other removers run after it.
     * The budget is checked between jobs, so one long delete is not interrupted.
     */
    private static final int MODEL_SIZE_STATS_BUDGET_DIVISOR = 4;

    private final ThreadPool threadPool;
    private final Executor executor;
    private final OriginSettingClient client;
    private final ClusterService clusterService;
    private final Clock clock;
    private final JobConfigProvider jobConfigProvider;
    private final JobResultsProvider jobResultsProvider;
    private final AnomalyDetectionAuditor auditor;

    @Inject
    public TransportDeleteExpiredDataAction(
        ThreadPool threadPool,
        TransportService transportService,
        ActionFilters actionFilters,
        Client client,
        ClusterService clusterService,
        JobConfigProvider jobConfigProvider,
        JobResultsProvider jobResultsProvider,
        AnomalyDetectionAuditor auditor
    ) {
        this(
            threadPool,
            threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME),
            transportService,
            actionFilters,
            client,
            clusterService,
            jobConfigProvider,
            jobResultsProvider,
            auditor,
            Clock.systemUTC()
        );
    }

    TransportDeleteExpiredDataAction(
        ThreadPool threadPool,
        Executor executor,
        TransportService transportService,
        ActionFilters actionFilters,
        Client client,
        ClusterService clusterService,
        JobConfigProvider jobConfigProvider,
        JobResultsProvider jobResultsProvider,
        AnomalyDetectionAuditor auditor,
        Clock clock
    ) {
        super(DeleteExpiredDataAction.NAME, transportService, actionFilters, DeleteExpiredDataAction.Request::new, executor);
        this.threadPool = threadPool;
        this.executor = executor;
        this.client = new OriginSettingClient(client, ClientHelper.ML_ORIGIN);
        this.clusterService = clusterService;
        this.clock = clock;
        this.jobConfigProvider = jobConfigProvider;
        this.jobResultsProvider = jobResultsProvider;
        this.auditor = auditor;
    }

    @Override
    protected void doExecute(
        Task task,
        DeleteExpiredDataAction.Request request,
        ActionListener<DeleteExpiredDataAction.Response> listener
    ) {
        logger.info("Deleting expired data");
        Instant timeoutTime = Instant.now(clock)
            .plus(
                request.getTimeout() == null
                    ? Duration.ofMillis(MlDataRemover.DEFAULT_MAX_DURATION.getMillis())
                    : Duration.ofMillis(request.getTimeout().millis())
            );

        TaskId taskId = new TaskId(clusterService.localNode().getId(), task.getId());

        BooleanSupplier isTimedOutSupplier = () -> Instant.now(clock).isAfter(timeoutTime);
        Duration modelSizeStatsBudget = Duration.between(Instant.now(clock), timeoutTime).dividedBy(MODEL_SIZE_STATS_BUDGET_DIVISOR);

        if (Strings.isNullOrEmpty(request.getJobId()) || Strings.isAllOrWildcard(request.getJobId())) {
            List<MlDataRemover> dataRemovers = createDataRemovers(client, taskId, auditor, modelSizeStatsBudget);
            threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)
                .execute(ActionRunnable.wrap(listener, l -> deleteExpiredData(request, dataRemovers, l, isTimedOutSupplier)));
        } else {
            jobConfigProvider.expandJobs(
                request.getJobId(),
                false,
                true,
                null,
                listener.delegateFailureAndWrap(
                    (delegate, jobBuilders) -> threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)
                        .execute(ActionRunnable.wrap(delegate, l -> {
                            List<Job> jobs = jobBuilders.stream().map(Job.Builder::build).collect(Collectors.toList());
                            String[] jobIds = jobs.stream().map(Job::getId).toArray(String[]::new);
                            request.setExpandedJobIds(jobIds);
                            List<MlDataRemover> dataRemovers = createDataRemovers(jobs, taskId, auditor, modelSizeStatsBudget);
                            deleteExpiredData(request, dataRemovers, l, isTimedOutSupplier);
                        }))
                )
            );
        }
    }

    private void deleteExpiredData(
        DeleteExpiredDataAction.Request request,
        List<MlDataRemover> dataRemovers,
        ActionListener<DeleteExpiredDataAction.Response> listener,
        BooleanSupplier isTimedOutSupplier
    ) {
        Iterator<MlDataRemover> dataRemoversIterator = new VolatileCursorIterator<>(dataRemovers);
        // If there is no throttle provided, default to none
        float requestsPerSec = request.getRequestsPerSecond() == null ? Float.POSITIVE_INFINITY : request.getRequestsPerSecond();
        int numberOfDatanodes = Math.max(clusterService.state().getNodes().getDataNodes().size(), 1);
        if (requestsPerSec == -1.0f) {
            // With DEFAULT_PAGINATED_SEARCH_BATCH_SIZE = 1000 and a single data node this implies we spread deletion of
            // 1 million documents over 5000 seconds ~= 83 minutes.
            // If we have > 5 data nodes, we don't set our throttling.
            requestsPerSec = numberOfDatanodes < 5
                ? (float) (AbstractBulkByPaginatedSearchRequest.DEFAULT_PAGINATED_SEARCH_BATCH_SIZE / 5) * numberOfDatanodes
                : Float.POSITIVE_INFINITY;
        }
        deleteExpiredData(request, dataRemoversIterator, requestsPerSec, listener, isTimedOutSupplier, true);
    }

    void deleteExpiredData(
        DeleteExpiredDataAction.Request request,
        Iterator<MlDataRemover> mlDataRemoversIterator,
        float requestsPerSecond,
        ActionListener<DeleteExpiredDataAction.Response> listener,
        BooleanSupplier isTimedOutSupplier,
        boolean haveAllPreviousDeletionsCompleted
    ) {
        if (haveAllPreviousDeletionsCompleted && mlDataRemoversIterator.hasNext()) {
            MlDataRemover remover = mlDataRemoversIterator.next();
            ActionListener<Boolean> nextListener = listener.delegateFailureAndWrap(
                (delegate, booleanResponse) -> deleteExpiredData(
                    request,
                    mlDataRemoversIterator,
                    requestsPerSecond,
                    delegate,
                    isTimedOutSupplier,
                    booleanResponse
                )
            );
            // Removing expired ML data and artifacts requires multiple operations.
            // These are queued up and executed sequentially in the action listener,
            // the chained calls must all run the ML utility thread pool NOT the thread
            // the previous action returned in which in the case of a transport_client_boss
            // thread is a disaster.
            remover.remove(requestsPerSecond, new ThreadedActionListener<>(executor, nextListener), isTimedOutSupplier);
        } else {
            if (haveAllPreviousDeletionsCompleted) {
                logger.info("Completed deletion of expired ML data");
            } else {
                if (isTimedOutSupplier.getAsBoolean()) {
                    TimeValue timeoutPeriod = request.getTimeout() == null ? MlDataRemover.DEFAULT_MAX_DURATION : request.getTimeout();
                    String msg = "Deleting expired ML data was cancelled after the timeout period of ["
                        + timeoutPeriod
                        + "] was exceeded. The setting [xpack.ml.nightly_maintenance_requests_per_second] "
                        + "controls the deletion rate, consider increasing the value to assist in pruning old data";
                    logger.warn(msg);

                    if (Strings.isNullOrEmpty(request.getJobId())
                        || Strings.isAllOrWildcard(request.getJobId())
                        || request.getExpandedJobIds() == null) {
                        auditor.warning(AbstractAuditor.All_RESOURCES_ID, msg);
                    } else {
                        for (String jobId : request.getExpandedJobIds()) {
                            auditor.warning(jobId, msg);
                        }
                    }
                } else {
                    logger.info("Halted deletion of expired ML data until next invocation");
                }
            }
            listener.onResponse(new DeleteExpiredDataAction.Response(haveAllPreviousDeletionsCompleted));
        }
    }

    private List<MlDataRemover> createDataRemovers(
        OriginSettingClient originClient,
        TaskId parentTaskId,
        AnomalyDetectionAuditor anomalyDetectionAuditor,
        Duration modelSizeStatsBudget
    ) {

        return Arrays.asList(
            // Find the model stabilization window before results retention can remove any of its buckets.
            new TimeBudgetedDataRemover(
                new ExpiredModelSizeStatsRemover(
                    originClient,
                    new WrappedBatchedJobsIterator(new SearchAfterJobsIterator(originClient)),
                    parentTaskId,
                    threadPool
                ),
                clock,
                modelSizeStatsBudget
            ),
            new ExpiredResultsRemover(
                originClient,
                new WrappedBatchedJobsIterator(new SearchAfterJobsIterator(originClient)),
                parentTaskId,
                anomalyDetectionAuditor,
                threadPool
            ),
            new ExpiredForecastsRemover(originClient, threadPool, parentTaskId),
            new ExpiredModelSnapshotsRemover(
                originClient,
                new WrappedBatchedJobsIterator(new SearchAfterJobsIterator(originClient)),
                parentTaskId,
                threadPool,
                jobResultsProvider,
                anomalyDetectionAuditor
            ),
            new UnusedStateRemover(originClient, parentTaskId),
            new EmptyStateIndexRemover(originClient, parentTaskId),
            new UnusedStatsRemover(originClient, clusterService, parentTaskId),
            new ExpiredAnnotationsRemover(
                originClient,
                new WrappedBatchedJobsIterator(new SearchAfterJobsIterator(originClient)),
                parentTaskId,
                anomalyDetectionAuditor,
                threadPool
            )
        );
    }

    private List<MlDataRemover> createDataRemovers(
        List<Job> jobs,
        TaskId parentTaskId,
        AnomalyDetectionAuditor anomalyDetectionAuditor,
        Duration modelSizeStatsBudget
    ) {
        return Arrays.asList(
            new TimeBudgetedDataRemover(
                new ExpiredModelSizeStatsRemover(client, new VolatileCursorIterator<>(jobs), parentTaskId, threadPool),
                clock,
                modelSizeStatsBudget
            ),
            new ExpiredResultsRemover(client, new VolatileCursorIterator<>(jobs), parentTaskId, anomalyDetectionAuditor, threadPool),
            new ExpiredForecastsRemover(client, threadPool, parentTaskId),
            new ExpiredModelSnapshotsRemover(
                client,
                new VolatileCursorIterator<>(jobs),
                parentTaskId,
                threadPool,
                jobResultsProvider,
                anomalyDetectionAuditor
            ),
            new UnusedStateRemover(client, parentTaskId),
            new EmptyStateIndexRemover(client, parentTaskId),
            new UnusedStatsRemover(client, clusterService, parentTaskId),
            new ExpiredAnnotationsRemover(client, new VolatileCursorIterator<>(jobs), parentTaskId, anomalyDetectionAuditor, threadPool)
        );
    }

}
