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
import java.util.function.Predicate;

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
    /**
     * How long a shutting down node can keep the same number of jobs before it stops sharing the free slots. This is longer
     * than {@link #VACATE_IN_FLIGHT_TIMEOUT}, so that slots released by that timeout are still shared between all nodes, and
     * shorter than {@link #MAX_GRACEFUL_SHUTDOWN_TIME}, so that a node waiting behind a stuck node gets a share before the
     * shutdown times out.
     */
    static final Duration VACATE_NODE_STALE_TIMEOUT = VACATE_IN_FLIGHT_TIMEOUT.multipliedBy(3).dividedBy(2);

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
    // Both fields are guarded by this. Calls into the process manager and the datafeed runner happen under this lock, so
    // those components must never call back into this service.
    private final VacateTracker vacateTracker = new VacateTracker();
    private Scheduler.ScheduledCancellable pendingRecheck;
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
        // Without batching the cutoff counts from when the node was marked, as it did before the limit existed.
        Instant timeoutStart = useAutoVacatingJobsLimit ? getLastProgressTime(nodeId) : shutdownStartTimes.get(nodeId);
        return isNodeSafeToShutdown(nodeId, clusterService.state(), timeoutStart, Clock.systemUTC());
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
        applyState(state, shutdownNodeIds, clock);
    }

    private synchronized void applyState(ClusterState state, Collection<String> shutdownNodeIds, Clock clock) {
        // The recheck runs on another thread and can hold a state that is older than one already applied.
        if (vacateTracker.isOlderThanApplied(state)) {
            return;
        }
        String localNodeId = state.nodes().getLocalNodeId();
        updateShutdownProgress(state, shutdownNodeIds, localNodeId, clock);
        if (shutdownNodeIds.contains(localNodeId)) {
            vacate(state, shutdownNodeIds, clock);
        } else {
            stopVacating();
        }
    }

    private void vacate(ClusterState state, Collection<String> shutdownNodeIds, Clock clock) {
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
        int share = vacateShare(limit - countJobsInFlight(tasks, shutdownNodeIds, localNodeId, now), limit, state, shutdownNodeIds, now);
        // A datafeed that was still starting when its job was vacated is not known to the runner yet, and the callback below
        // runs only once per job. Without this repeat it stays started here after its job opens on another node.
        datafeedRunner.vacateDatafeedsOfJobs(vacateTracker.vacatedJobIds(), reason);
        if (share > 0) {
            // The datafeed must stop before its job's process closes, so it does not send data to a closed process.
            List<String> vacated = autodetectProcessManager.vacateOpenJobsOnThisNode(
                share,
                jobId -> datafeedRunner.vacateDatafeedOfJob(jobId, reason)
            );
            vacateTracker.markVacated(vacated, now);
        }
        if (pendingRecheck == null && autodetectProcessManager.numberOfJobsNotYetVacating() > 0) {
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
        vacateTracker.dropJobsNoLongerOnNode(jobId -> isStillVacatingOnNode(MlTasks.getJobTask(jobId, tasks), localNodeId));
        Set<String> relocating = new HashSet<>();
        for (PersistentTasksCustomMetadata.PersistentTask<?> task : MlTasks.openJobTasks(tasks)) {
            if (isRelocating(task, shutdownNodeIds)) {
                relocating.add(((OpenJobAction.JobParams) task.getParams()).getJobId());
            }
        }
        return vacateTracker.countInFlight(relocating, now);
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
     * cluster state vacate disjoint shares. Lower ranks take the remainder. A node whose job count has not changed for
     * {@link #VACATE_NODE_STALE_TIMEOUT} does not take part, so that a node stuck on jobs it already vacates cannot hold
     * the slots of the nodes behind it until the shutdown times out. The local node always takes part. The result is also
     * capped so that this node alone does not have more than its part of {@code limit} jobs closing.
     */
    private int vacateShare(int freeSlots, int limit, ClusterState state, Collection<String> shutdownNodeIds, Instant now) {
        PersistentTasksCustomMetadata tasks = state.metadata().getProject().custom(PersistentTasksCustomMetadata.TYPE);
        String localNodeId = state.nodes().getLocalNodeId();
        Map<String, Integer> jobsByNode = new HashMap<>();
        for (String nodeId : shutdownNodeIds) {
            int jobs = MlTasks.nonFailedJobTasksOnNode(tasks, nodeId).size();
            if (jobs > 0) {
                jobsByNode.put(nodeId, jobs);
            }
        }
        Set<String> progressing = vacateTracker.nodesMakingProgress(jobsByNode, localNodeId, now);
        if (freeSlots <= 0) {
            return 0;
        }
        NodesShutdownMetadata shutdowns = state.metadata().nodeShutdowns();
        // Nodes marked first rank first. A node marked later must not take the slot of a job that an earlier node is
        // still closing, because that job is not visible in the cluster state yet.
        Comparator<String> markedFirst = Comparator.comparingLong(nodeId -> {
            SingleNodeShutdownMetadata shutdown = shutdowns.get(nodeId);
            return shutdown == null ? Long.MAX_VALUE : shutdown.getStartedAtMillis();
        });
        List<String> ranked = progressing.stream().sorted(markedFirst.thenComparing(Comparator.naturalOrder())).toList();
        int rank = ranked.indexOf(localNodeId);
        if (rank < 0) {
            return 0;
        }
        int nodes = ranked.size();
        int share = freeSlots / nodes + (rank < freeSlots % nodes ? 1 : 0);
        // A job this node vacated stays OPENED in the cluster state until its state is persisted, so other nodes cannot see it.
        // Capping each node's own in-flight jobs at its part of the limit keeps all nodes together at the limit.
        int perNodeLimit = Math.max(1, (limit + nodes - 1) / nodes);
        return Math.min(share, perNodeLimit - vacateTracker.countVacatedHere(now));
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

    /**
     * True for a job that is still assigned to the node and has not yet reached FAILED, CLOSING or CLOSED in the cluster state.
     */
    private static boolean isStillVacatingOnNode(@Nullable PersistentTasksCustomMetadata.PersistentTask<?> task, String nodeId) {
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
        // Read the markers from the same state. applyState skips it if a newer state was applied in the meantime.
        ClusterState state = clusterService.state();
        applyState(state, PluginShutdownService.shutdownNodes(state), Clock.systemUTC());
    }

    private synchronized void stopVacating() {
        vacateTracker.clear();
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

    /**
     * Jobs that count toward the limit on vacating jobs. Not thread safe: callers hold the lock of the service.
     */
    private static final class VacateTracker {
        private record InFlightJob(Instant since, boolean vacatedHere, boolean timedOut) {}

        private record NodeJobCount(int jobs, Instant since) {}

        private final Map<String, InFlightJob> jobs = new HashMap<>();
        private final Map<String, NodeJobCount> jobCountSince = new HashMap<>();
        private final Set<String> vacatedJobIds = new HashSet<>();
        private long lastAppliedVersion = -1;

        boolean isOlderThanApplied(ClusterState state) {
            if (state.version() < lastAppliedVersion) {
                return true;
            }
            lastAppliedVersion = state.version();
            return false;
        }

        void markVacated(Collection<String> jobIds, Instant now) {
            vacatedJobIds.addAll(jobIds);
            for (String jobId : jobIds) {
                InFlightJob existing = jobs.get(jobId);
                jobs.put(jobId, new InFlightJob(existing == null ? now : existing.since(), true, existing != null && existing.timedOut()));
            }
        }

        /**
         * Forgets that this node vacated jobs that are no longer assigned to it, or that already closed there.
         */
        void dropJobsNoLongerOnNode(Predicate<String> isStillOnNode) {
            jobs.replaceAll(
                (jobId, job) -> job.vacatedHere() && isStillOnNode.test(jobId) == false
                    ? new InFlightJob(job.since(), false, job.timedOut())
                    : job
            );
        }

        /**
         * Counts the jobs that this node vacated or that are relocating anywhere, except those that timed out.
         */
        int countInFlight(Set<String> relocating, Instant now) {
            jobs.entrySet().removeIf(entry -> entry.getValue().vacatedHere() == false && relocating.contains(entry.getKey()) == false);
            for (String jobId : relocating) {
                jobs.putIfAbsent(jobId, new InFlightJob(now, false, false));
            }
            int count = 0;
            for (Map.Entry<String, InFlightJob> entry : jobs.entrySet()) {
                InFlightJob job = entry.getValue();
                if (job.since().plus(VACATE_IN_FLIGHT_TIMEOUT).isAfter(now)) {
                    count++;
                } else if (job.timedOut() == false) {
                    entry.setValue(new InFlightJob(job.since(), job.vacatedHere(), true));
                    logger.info(
                        "[{}] job has not opened on a new node after [{}], so it no longer counts toward the limit of [{}]",
                        entry.getKey(),
                        VACATE_IN_FLIGHT_TIMEOUT,
                        MachineLearning.USE_AUTO_VACATING_JOBS_LIMIT.getKey()
                    );
                }
            }
            return count;
        }

        /**
         * Counts the jobs this node vacated that are still closing here, except those that timed out.
         */
        int countVacatedHere(Instant now) {
            return (int) jobs.values()
                .stream()
                .filter(job -> job.vacatedHere() && job.since().plus(VACATE_IN_FLIGHT_TIMEOUT).isAfter(now))
                .count();
        }

        /**
         * Returns the nodes with jobs whose job count changed within {@link #VACATE_NODE_STALE_TIMEOUT}, plus the local node.
         */
        Set<String> nodesMakingProgress(Map<String, Integer> jobsByNode, String localNodeId, Instant now) {
            jobCountSince.keySet().retainAll(jobsByNode.keySet());
            Set<String> progressing = new HashSet<>();
            for (Map.Entry<String, Integer> entry : jobsByNode.entrySet()) {
                NodeJobCount previous = jobCountSince.get(entry.getKey());
                NodeJobCount current = previous != null && previous.jobs() == entry.getValue()
                    ? previous
                    : new NodeJobCount(entry.getValue(), now);
                jobCountSince.put(entry.getKey(), current);
                if (entry.getKey().equals(localNodeId) || current.since().plus(VACATE_NODE_STALE_TIMEOUT).isAfter(now)) {
                    progressing.add(entry.getKey());
                }
            }
            return progressing;
        }

        /**
         * The jobs this node vacated since it started to shut down, including those that already left it.
         */
        Set<String> vacatedJobIds() {
            return Set.copyOf(vacatedJobIds);
        }

        void clear() {
            vacatedJobIds.clear();
            jobs.clear();
            jobCountSince.clear();
        }
    }

    private record DrainProgress(Instant lastProgressTime, int remainingTasks) {}
}
