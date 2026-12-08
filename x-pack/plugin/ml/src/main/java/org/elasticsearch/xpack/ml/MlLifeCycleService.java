/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.LifecycleListener;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingInfo;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingState;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignmentMetadata;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.ml.datafeed.DatafeedRunner;
import org.elasticsearch.xpack.ml.dataframe.DataFrameAnalyticsManager;
import org.elasticsearch.xpack.ml.job.process.autodetect.AutodetectProcessManager;
import org.elasticsearch.xpack.ml.process.MlController;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.elasticsearch.core.Strings.format;

public class MlLifeCycleService {

    /**
     * Maximum time we'll wait for the next job or snapshot upgrade to leave a node that is shutting
     * down. A node with many jobs can take longer than this in total, as long as jobs keep leaving.
     * The timeout avoids the need for user intervention if the graceful shutdown gets stuck.
     */
    public static final Duration MAX_GRACEFUL_SHUTDOWN_TIME = Duration.of(10, ChronoUnit.MINUTES);

    /**
     * A vacated job stops counting toward {@link MachineLearning#MAX_VACATING_JOBS} after this time,
     * even if it has not opened on another node yet.
     */
    static final Duration VACATE_IN_FLIGHT_TIMEOUT = Duration.of(2, ChronoUnit.MINUTES);

    static final TimeValue VACATE_RECHECK_INTERVAL = TimeValue.timeValueSeconds(30);

    private static final Logger logger = LogManager.getLogger(MlLifeCycleService.class);

    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final DatafeedRunner datafeedRunner;
    private final MlController mlController;
    private final AutodetectProcessManager autodetectProcessManager;
    private final DataFrameAnalyticsManager analyticsManager;
    private final MlMemoryTracker memoryTracker;
    private final Map<String, ShutdownProgress> shutdownProgress = new ConcurrentHashMap<>();
    // Jobs this node vacated and the time it vacated them. Guarded by this.
    private final Map<String, Instant> vacatingJobs = new HashMap<>();
    private Scheduler.ScheduledCancellable pendingRecheck; // guarded by this
    private volatile int maxVacatingJobs;

    MlLifeCycleService(
        ClusterService clusterService,
        ThreadPool threadPool,
        DatafeedRunner datafeedRunner,
        MlController mlController,
        AutodetectProcessManager autodetectProcessManager,
        DataFrameAnalyticsManager analyticsManager,
        MlMemoryTracker memoryTracker
    ) {
        this.clusterService = Objects.requireNonNull(clusterService);
        this.threadPool = Objects.requireNonNull(threadPool);
        this.datafeedRunner = Objects.requireNonNull(datafeedRunner);
        this.mlController = Objects.requireNonNull(mlController);
        this.autodetectProcessManager = Objects.requireNonNull(autodetectProcessManager);
        this.analyticsManager = Objects.requireNonNull(analyticsManager);
        this.memoryTracker = Objects.requireNonNull(memoryTracker);
        this.maxVacatingJobs = MachineLearning.MAX_VACATING_JOBS.get(clusterService.getSettings());
        clusterService.getClusterSettings().addSettingsUpdateConsumer(MachineLearning.MAX_VACATING_JOBS, value -> maxVacatingJobs = value);
        clusterService.addLifecycleListener(new LifecycleListener() {
            @Override
            public void beforeStop() {
                stop();
            }
        });
    }

    public synchronized void stop() {
        try {
            // This prevents data frame analytics from being marked as failed due to exceptions occurring while the node is shutting down.
            analyticsManager.markNodeAsShuttingDown();
            // This prevents datafeeds from sending data to autodetect processes WITHOUT stopping the datafeeds, so they get reassigned.
            // We have to do this first, otherwise the datafeeds could fail if they send data to a dead autodetect process.
            datafeedRunner.prepareForImmediateShutdown();
            // This kills autodetect processes WITHOUT closing the jobs, so they get reassigned.
            autodetectProcessManager.killAllProcessesOnThisNode();
            mlController.stop();
        } catch (IOException e) {
            // We're stopping anyway, so don't let this complicate the shutdown sequence
        }
        memoryTracker.stop();
    }

    /**
     * Is it safe to shut down a particular node without any ML rework being required?
     * @param nodeId ID of the node being shut down.
     * @return Has all active ML work vacated the specified node?
     */
    public boolean isNodeSafeToShutdown(String nodeId) {
        return isNodeSafeToShutdown(nodeId, clusterService.state(), getLastProgressTime(nodeId), Clock.systemUTC());
    }

    static boolean isNodeSafeToShutdown(String nodeId, ClusterState state, Instant lastProgressTime, Clock clock) {

        // If no task has left the node for too long then any remaining tasks will just be cut off when the node dies
        if (lastProgressTime != null && lastProgressTime.isBefore(clock.instant().minus(MAX_GRACEFUL_SHUTDOWN_TIME))) {
            return true;
        }

        logger.debug(() -> format("Checking shutdown safety for node id [%s]", nodeId));

        boolean nodeHasRunningDeployments = nodeHasRunningDeployments(nodeId, state);

        logger.debug(() -> format("Node id [%s] has running deployments: %s", nodeId, nodeHasRunningDeployments));

        return numberOfTasksToRelocate(nodeId, state) == 0 && nodeHasRunningDeployments == false;
    }

    private static int numberOfTasksToRelocate(String nodeId, ClusterState state) {
        PersistentTasksCustomMetadata tasks = state.metadata().getProject().custom(PersistentTasksCustomMetadata.TYPE);
        // Ignore failed jobs - the persistent task still exists to remember the failure (because no
        // persistent task means closed), but these don't need to be relocated to another node.
        return MlTasks.nonFailedJobTasksOnNode(tasks, nodeId).size() + MlTasks.nonFailedSnapshotUpgradeTasksOnNode(tasks, nodeId).size();
    }

    private static boolean nodeHasRunningDeployments(String nodeId, ClusterState state) {
        TrainedModelAssignmentMetadata metadata = TrainedModelAssignmentMetadata.fromState(state);

        return metadata.allAssignments().values().stream().anyMatch(assignment -> {
            if (assignment.isRoutedToNode(nodeId)) {
                RoutingInfo routingInfo = assignment.getNodeRoutingTable().get(nodeId);
                logger.debug(
                    () -> format(
                        "Assignment deployment id [%s] is routed to shutting down nodeId %s state: %s",
                        assignment.getDeploymentId(),
                        nodeId,
                        routingInfo.getState()
                    )
                );

                // A routing could exist in the stopped state if the deployment has successfully drained any remaining requests
                // If a route is starting, started, or stopping then the node is not ready to shut down yet
                return routingInfo.getState().isNoneOf(RoutingState.STOPPED, RoutingState.FAILED);
            }

            return false;
        });
    }

    /**
     * Called when nodes have been marked for shutdown.
     * This method will only react if the local node is in the collection provided.
     * (The assumption is that this method will be called on every node, so each node will get to react.)
     * If the local node is marked for shutdown then ML jobs running on it will be told to gracefully
     * persist state and then unassigned so that they relocate to a different node.
     * @param shutdownNodeIds IDs of all nodes being shut down.
     */
    public void signalGracefulShutdown(Collection<String> shutdownNodeIds) {
        signalGracefulShutdown(clusterService.state(), shutdownNodeIds, Clock.systemUTC());
    }

    void signalGracefulShutdown(ClusterState state, Collection<String> shutdownNodeIds, Clock clock) {
        String localNodeId = state.nodes().getLocalNodeId();
        updateShutdownProgress(state, shutdownNodeIds, localNodeId, clock);
        if (shutdownNodeIds.contains(localNodeId)) {
            vacate(state, clock);
        } else {
            stopVacating();
        }
    }

    private synchronized void vacate(ClusterState state, Clock clock) {
        String reason = "previously assigned node [" + state.nodes().getLocalNode().getName() + "] is shutting down";
        int limit = maxVacatingJobs;
        if (limit == 0) {
            datafeedRunner.vacateAllDatafeedsOnThisNode(reason);
            autodetectProcessManager.vacateOpenJobsOnThisNode();
            return;
        }
        Instant now = clock.instant();
        PersistentTasksCustomMetadata tasks = state.metadata().getProject().custom(PersistentTasksCustomMetadata.TYPE);
        String localNodeId = state.nodes().getLocalNodeId();
        vacatingJobs.entrySet().removeIf(entry -> isStillVacating(entry.getKey(), entry.getValue(), tasks, localNodeId, now) == false);
        int slots = limit - vacatingJobs.size();
        if (slots > 0) {
            // The datafeed must stop before its job's process closes, so it does not send data to a closed process.
            List<String> vacated = autodetectProcessManager.vacateOpenJobsOnThisNode(
                slots,
                jobId -> datafeedRunner.vacateDatafeedOfJob(jobId, reason)
            );
            vacated.forEach(jobId -> vacatingJobs.put(jobId, now));
        }
        if (autodetectProcessManager.numberOfJobsNotYetVacating() == 0) {
            datafeedRunner.vacateAllDatafeedsOnThisNode(reason);
        } else if (pendingRecheck == null) {
            // Slots also free up by timeout, which no cluster state change announces.
            pendingRecheck = threadPool.schedule(
                this::recheck,
                VACATE_RECHECK_INTERVAL,
                threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)
            );
        }
    }

    private void recheck() {
        synchronized (this) {
            pendingRecheck = null;
        }
        signalGracefulShutdown(Set.copyOf(shutdownProgress.keySet()));
    }

    private synchronized void stopVacating() {
        vacatingJobs.clear();
        if (pendingRecheck != null) {
            pendingRecheck.cancel();
            pendingRecheck = null;
        }
    }

    /**
     * A vacated job is still vacating until it opens on another node, fails or closes, or until {@link #VACATE_IN_FLIGHT_TIMEOUT}.
     */
    private static boolean isStillVacating(
        String jobId,
        Instant vacatedAt,
        PersistentTasksCustomMetadata tasks,
        String localNodeId,
        Instant now
    ) {
        PersistentTasksCustomMetadata.PersistentTask<?> task = MlTasks.getJobTask(jobId, tasks);
        if (task == null || MlTasks.AWAITING_UPGRADE.equals(task.getAssignment())) {
            return false;
        }
        JobState jobState = MlTasks.getJobStateModifiedForReassignments(task);
        if (jobState == JobState.FAILED || jobState == JobState.CLOSING || jobState == JobState.CLOSED) {
            return false;
        }
        String executorNode = task.getExecutorNode();
        if (executorNode != null && executorNode.equals(localNodeId) == false && jobState != JobState.OPENING) {
            return false;
        }
        if (vacatedAt.plus(VACATE_IN_FLIGHT_TIMEOUT).isAfter(now) == false) {
            logger.info(
                "[{}] job has not opened on another node [{}] after it was vacated, so it no longer counts toward [{}]",
                jobId,
                VACATE_IN_FLIGHT_TIMEOUT,
                MachineLearning.MAX_VACATING_JOBS.getKey()
            );
            return false;
        }
        return true;
    }

    Instant getShutdownStartTime(String nodeId) {
        ShutdownProgress progress = shutdownProgress.get(nodeId);
        return progress == null ? null : progress.startTime();
    }

    Instant getLastProgressTime(String nodeId) {
        ShutdownProgress progress = shutdownProgress.get(nodeId);
        return progress == null ? null : progress.lastProgressTime();
    }

    private void updateShutdownProgress(ClusterState state, Collection<String> shutdownNodeIds, String localNodeId, Clock clock) {
        Instant now = Instant.now(clock);
        for (String shutdownNodeId : shutdownNodeIds) {
            int remaining = numberOfTasksToRelocate(shutdownNodeId, state);
            shutdownProgress.compute(shutdownNodeId, (key, previous) -> {
                if (previous == null) {
                    if (key.equals(localNodeId)) {
                        logger.info("Starting node shutdown sequence for ML");
                    }
                    return new ShutdownProgress(now, now, remaining);
                }
                if (remaining < previous.remainingTasks()) {
                    return new ShutdownProgress(previous.startTime(), now, remaining);
                }
                return previous;
            });
        }
        shutdownProgress.keySet().retainAll(shutdownNodeIds);
    }

    private record ShutdownProgress(Instant startTime, Instant lastProgressTime, int remainingTasks) {}
}
