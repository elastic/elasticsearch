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
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.LifecycleListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.shutdown.PluginShutdownService;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.elasticsearch.core.Strings.format;

public class MlLifeCycleService {

    /**
     * Maximum time we'll wait for the next job or snapshot upgrade to leave any node that is shutting
     * down. A drain can take longer than this in total, as long as jobs keep leaving the shutting down nodes.
     * The timeout avoids the need for user intervention if the graceful shutdown gets stuck.
     */
    public static final Duration MAX_GRACEFUL_SHUTDOWN_TIME = Duration.of(10, ChronoUnit.MINUTES);

    /**
     * Last resort for a stuck task: a job that has waited this long to open stops counting toward
     * the {@link MachineLearning#USE_AUTO_VACATING_JOBS_LIMIT} limit. Must be clearly shorter than {@link #MAX_GRACEFUL_SHUTDOWN_TIME},
     * so that stuck jobs free their slots and the drain continues before the nodes are reported safe to shut down.
     */
    static final Duration VACATE_IN_FLIGHT_TIMEOUT = Duration.of(5, ChronoUnit.MINUTES);

    static final TimeValue VACATE_RECHECK_INTERVAL = TimeValue.timeValueSeconds(30);

    private static final Logger logger = LogManager.getLogger(MlLifeCycleService.class);

    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final DatafeedRunner datafeedRunner;
    private final MlController mlController;
    private final AutodetectProcessManager autodetectProcessManager;
    private final DataFrameAnalyticsManager analyticsManager;
    private final MlMemoryTracker memoryTracker;
    private final Map<String, Instant> shutdownStartTimes = new ConcurrentHashMap<>();
    private volatile DrainProgress drainProgress;
    // Jobs this node vacated that are still assigned to it. Guarded by this.
    private final Set<String> vacatedHere = new HashSet<>();
    // When this node first saw each job that counts toward the limit. Guarded by this.
    private final Map<String, Instant> inFlightSince = new HashMap<>();
    private final Set<String> inFlightTimedOut = new HashSet<>(); // guarded by this
    private Scheduler.ScheduledCancellable pendingRecheck; // guarded by this
    private volatile boolean useAutoVacatingJobsLimit;
    private volatile int concurrentJobAllocations;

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
        this.useAutoVacatingJobsLimit = MachineLearning.USE_AUTO_VACATING_JOBS_LIMIT.get(clusterService.getSettings());
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(MachineLearning.USE_AUTO_VACATING_JOBS_LIMIT, value -> useAutoVacatingJobsLimit = value);
        this.concurrentJobAllocations = MachineLearning.CONCURRENT_JOB_ALLOCATIONS.get(clusterService.getSettings());
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(MachineLearning.CONCURRENT_JOB_ALLOCATIONS, value -> concurrentJobAllocations = value);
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
            vacate(state, shutdownNodeIds, clock);
        } else {
            stopVacating();
        }
    }

    private synchronized void vacate(ClusterState state, Collection<String> shutdownNodeIds, Clock clock) {
        String reason = "previously assigned node [" + state.nodes().getLocalNode().getName() + "] is shutting down";
        // The master assigns waiting jobs in no fixed order, so jobs beyond what one assignment pass can open may wait for
        // most of the drain.
        int limit = receivingCapacity(state, shutdownNodeIds);
        // With no ML node to receive them, vacated jobs cannot open until a node joins. Batching would then hand over
        // one job per in-flight timeout and keep the node draining for hours.
        if (useAutoVacatingJobsLimit == false || limit == 0) {
            datafeedRunner.vacateAllDatafeedsOnThisNode(reason);
            autodetectProcessManager.vacateOpenJobsOnThisNode();
            return;
        }
        Instant now = clock.instant();
        String localNodeId = state.nodes().getLocalNodeId();
        PersistentTasksCustomMetadata tasks = state.metadata().getProject().custom(PersistentTasksCustomMetadata.TYPE);
        int share = vacateShare(limit - countJobsInFlight(tasks, shutdownNodeIds, localNodeId, now), state, shutdownNodeIds);
        if (share > 0) {
            // The datafeed must stop before its job's process closes, so it does not send data to a closed process.
            List<String> vacated = autodetectProcessManager.vacateOpenJobsOnThisNode(
                share,
                jobId -> datafeedRunner.vacateDatafeedOfJob(jobId, reason)
            );
            vacatedHere.addAll(vacated);
            vacated.forEach(jobId -> inFlightSince.putIfAbsent(jobId, now));
        }
        if (autodetectProcessManager.numberOfJobsNotYetVacating() == 0) {
            datafeedRunner.vacateAllDatafeedsOnThisNode(reason);
        } else if (pendingRecheck == null) {
            // In-flight jobs also stop counting by timeout, which no cluster state change announces.
            pendingRecheck = threadPool.schedule(
                this::recheck,
                VACATE_RECHECK_INTERVAL,
                threadPool.executor(MachineLearning.UTILITY_THREAD_POOL_NAME)
            );
        }
    }

    /**
     * Counts jobs that are relocating anywhere in the cluster, plus jobs this node vacated that are still closing here.
     * Jobs that other shutting down nodes are still closing are not in the cluster state, which makes the limit soft.
     */
    private int countJobsInFlight(
        PersistentTasksCustomMetadata tasks,
        Collection<String> shutdownNodeIds,
        String localNodeId,
        Instant now
    ) {
        vacatedHere.removeIf(jobId -> isClosingOnNode(MlTasks.getJobTask(jobId, tasks), localNodeId) == false);
        Set<String> inFlight = new HashSet<>(vacatedHere);
        for (PersistentTasksCustomMetadata.PersistentTask<?> task : MlTasks.openJobTasks(tasks)) {
            if (isRelocating(task, shutdownNodeIds)) {
                inFlight.add(((OpenJobAction.JobParams) task.getParams()).getJobId());
            }
        }
        inFlightSince.keySet().retainAll(inFlight);
        inFlightTimedOut.retainAll(inFlight);
        int count = 0;
        for (String jobId : inFlight) {
            Instant since = inFlightSince.computeIfAbsent(jobId, key -> now);
            if (since.plus(VACATE_IN_FLIGHT_TIMEOUT).isAfter(now)) {
                count++;
            } else if (inFlightTimedOut.add(jobId)) {
                logger.warn(
                    "[{}] job has not opened on a new node after [{}], so it no longer counts toward the limit of [{}]",
                    jobId,
                    VACATE_IN_FLIGHT_TIMEOUT,
                    MachineLearning.USE_AUTO_VACATING_JOBS_LIMIT.getKey()
                );
            }
        }
        return count;
    }

    /**
     * The number of jobs that ML nodes not shutting down can open at the same time: 0 if there are no such nodes,
     * otherwise at least 1.
     */
    private int receivingCapacity(ClusterState state, Collection<String> shutdownNodeIds) {
        long receivingNodes = state.nodes()
            .stream()
            .filter(node -> MachineLearning.isMlNode(node) && shutdownNodeIds.contains(node.getId()) == false)
            .count();
        if (receivingNodes == 0) {
            return 0;
        }
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, receivingNodes * concurrentJobAllocations));
    }

    /**
     * Splits the free slots between the shutting down nodes that still have jobs, so that nodes looking at the same
     * cluster state vacate disjoint shares. Lower ranks take the remainder.
     */
    private static int vacateShare(int freeSlots, ClusterState state, Collection<String> shutdownNodeIds) {
        if (freeSlots <= 0) {
            return 0;
        }
        PersistentTasksCustomMetadata tasks = state.metadata().getProject().custom(PersistentTasksCustomMetadata.TYPE);
        NodesShutdownMetadata shutdowns = state.metadata().nodeShutdowns();
        // Nodes marked first rank first. A node marked later must not take the slot of a job that an earlier node is
        // still closing, because that job is not visible in the cluster state yet.
        Comparator<String> markedFirst = Comparator.comparingLong(nodeId -> {
            SingleNodeShutdownMetadata shutdown = shutdowns.get(nodeId);
            return shutdown == null ? Long.MAX_VALUE : shutdown.getStartedAtMillis();
        });
        List<String> nodesWithJobs = shutdownNodeIds.stream()
            .filter(nodeId -> MlTasks.nonFailedJobTasksOnNode(tasks, nodeId).isEmpty() == false)
            .sorted(markedFirst.thenComparing(Comparator.naturalOrder()))
            .toList();
        int rank = nodesWithJobs.indexOf(state.nodes().getLocalNodeId());
        if (rank < 0) {
            return 0;
        }
        int nodes = nodesWithJobs.size();
        return freeSlots / nodes + (rank < freeSlots % nodes ? 1 : 0);
    }

    /**
     * A job is relocating when it was open before and now waits for, or is opening on, a node that is not shutting down.
     */
    private static boolean isRelocating(PersistentTasksCustomMetadata.PersistentTask<?> task, Collection<String> shutdownNodeIds) {
        if (task.getState() == null || MlTasks.AWAITING_UPGRADE.equals(task.getAssignment())) {
            return false;
        }
        String executorNode = task.getExecutorNode();
        return (executorNode == null || shutdownNodeIds.contains(executorNode) == false)
            && MlTasks.getJobStateModifiedForReassignments(task) == JobState.OPENING;
    }

    private static boolean isClosingOnNode(@Nullable PersistentTasksCustomMetadata.PersistentTask<?> task, String nodeId) {
        if (task == null || nodeId.equals(task.getExecutorNode()) == false) {
            return false;
        }
        JobState jobState = MlTasks.getJobStateModifiedForReassignments(task);
        return jobState != JobState.FAILED && jobState != JobState.CLOSING && jobState != JobState.CLOSED;
    }

    private void recheck() {
        synchronized (this) {
            pendingRecheck = null;
        }
        // Read the markers from the same state, so a recheck cannot restart a drain whose marker was removed.
        ClusterState state = clusterService.state();
        signalGracefulShutdown(state, PluginShutdownService.shutdownNodes(state), Clock.systemUTC());
    }

    private synchronized void stopVacating() {
        vacatedHere.clear();
        inFlightSince.clear();
        inFlightTimedOut.clear();
        if (pendingRecheck != null) {
            pendingRecheck.cancel();
            pendingRecheck = null;
        }
    }

    Instant getShutdownStartTime(String nodeId) {
        return shutdownStartTimes.get(nodeId);
    }

    /**
     * The later of when the node started to shut down and when a task last left any shutting down node.
     * Nodes share the limit on vacating jobs, so a node can wait for its turn while the others make progress.
     */
    Instant getLastProgressTime(String nodeId) {
        Instant startTime = shutdownStartTimes.get(nodeId);
        DrainProgress progress = drainProgress;
        if (startTime == null || progress == null || progress.lastProgressTime().isBefore(startTime)) {
            return startTime;
        }
        return progress.lastProgressTime();
    }

    private synchronized void updateShutdownProgress(
        ClusterState state,
        Collection<String> shutdownNodeIds,
        String localNodeId,
        Clock clock
    ) {
        Instant now = Instant.now(clock);
        int remaining = 0;
        for (String shutdownNodeId : shutdownNodeIds) {
            remaining += numberOfTasksToRelocate(shutdownNodeId, state);
            shutdownStartTimes.computeIfAbsent(shutdownNodeId, key -> {
                if (key.equals(localNodeId)) {
                    logger.info("Starting node shutdown sequence for ML");
                }
                return now;
            });
        }
        shutdownStartTimes.keySet().retainAll(shutdownNodeIds);
        DrainProgress previous = drainProgress;
        if (previous == null || remaining < previous.remainingTasks()) {
            drainProgress = new DrainProgress(now, remaining);
        } else if (remaining > previous.remainingTasks()) {
            drainProgress = new DrainProgress(previous.lastProgressTime(), remaining);
        }
    }

    private record DrainProgress(Instant lastProgressTime, int remainingTasks) {}
}
