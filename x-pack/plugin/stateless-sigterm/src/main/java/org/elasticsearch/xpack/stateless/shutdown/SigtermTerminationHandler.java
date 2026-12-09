/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.shutdown;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.recovery.RecoveryAction;
import org.elasticsearch.action.admin.indices.recovery.RecoveryRequest;
import org.elasticsearch.action.admin.indices.recovery.RecoveryResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.monitor.jvm.HotThreads;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.node.internal.TerminationHandler;
import org.elasticsearch.readiness.ReadinessRequest;
import org.elasticsearch.readiness.ReadinessService;
import org.elasticsearch.readiness.TransportReadinessAction;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportClient;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.shutdown.GetShutdownStatusAction;
import org.elasticsearch.xpack.shutdown.PutShutdownNodeAction;
import org.elasticsearch.xpack.shutdown.SingleNodeShutdownStatus;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.elasticsearch.action.support.master.MasterNodeRequest.INFINITE_MASTER_NODE_TIMEOUT;
import static org.elasticsearch.core.TimeValue.timeValueMillis;

/**
 * This class actually implements the logic that's invoked when Elasticsearch receives a sigterm - that is, issuing a Put Shutdown request
 * for this node and periodically checking the Get Shutdown Status API for this node until it's done.
 */
public class SigtermTerminationHandler implements TerminationHandler {
    private static final Logger logger = LogManager.getLogger(SigtermTerminationHandler.class);

    /// Timestamps that have not been observed yet.
    private static final long UNSET = -1L;

    private final Client client;
    private final ThreadPool threadPool;
    private final ClusterService clusterService;
    private final RemoteTransportClient remoteTransportClient;
    private final TimeValue pollInterval;
    private final TimeValue timeout;
    private final String nodeId;
    private final SigtermShutdownMetrics metrics;
    private final BiConsumer<Runnable, TimeValue> lingeringNodeWatchdog;
    private final TimeValue lingeringNodeWarnThreshold;

    /**
     * @param lingeringNodeWatchdog      runs the lingering node warning once, after the given delay. It must outlive {@code threadPool},
     *                                   because the node shuts down its thread pool before the process stops, and the shutdown may hang
     *                                   after that
     * @param lingeringNodeWarnThreshold how long this node may keep running after its shard migration completed before it logs a warning
     */
    public SigtermTerminationHandler(
        Client client,
        ThreadPool threadPool,
        ClusterService clusterService,
        RemoteTransportClient remoteTransportClient,
        TimeValue pollInterval,
        TimeValue timeout,
        String nodeId,
        SigtermShutdownMetrics metrics,
        BiConsumer<Runnable, TimeValue> lingeringNodeWatchdog,
        TimeValue lingeringNodeWarnThreshold
    ) {
        this.client = new OriginSettingClient(client, ClientHelper.STACK_ORIGIN);
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.remoteTransportClient = remoteTransportClient;
        this.pollInterval = pollInterval;
        this.timeout = timeout;
        this.nodeId = nodeId;
        this.metrics = metrics;
        this.lingeringNodeWatchdog = lingeringNodeWatchdog;
        this.lingeringNodeWarnThreshold = lingeringNodeWarnThreshold;
    }

    /**
     * Registers the shutdown of this node and waits for its overall status to become {@link SingleNodeShutdownMetadata.Status#COMPLETE},
     * within the configured timeout.
     *
     * @return {@link Outcome#READY} only if the last status polled was {@link SingleNodeShutdownMetadata.Status#COMPLETE}; a failure to
     *         register the shutdown or to poll its status, a missing shutdown record, or a timeout, yields {@link Outcome#NOT_READY}
     * @throws RuntimeException if interrupted while waiting, with the interrupt status of the thread restored
     */
    @Override
    public Outcome handleTermination() {
        logger.info("handling graceful shutdown request");
        final long started = threadPool.rawRelativeTimeInMillis();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<SingleNodeShutdownStatus> lastStatus = new AtomicReference<>();
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicLong migrationStartMillis = new AtomicLong(UNSET);
        AtomicLong migrationCompleteMillis = new AtomicLong(UNSET);

        client.execute(PutShutdownNodeAction.INSTANCE, shutdownRequest(), ActionListener.wrap(res -> {
            migrationStartMillis.set(threadPool.rawRelativeTimeInMillis());
            pollStatusAndLoop(0, latch, lastStatus, migrationCompleteMillis);
        }, ex -> {
            logger.warn("failed to register graceful shutdown request, stopping immediately", ex);
            failed.set(true);
            latch.countDown();
        }));

        try {
            final boolean latchReachedZero = latch.await(timeout.millis(), TimeUnit.MILLISECONDS);
            final boolean timedOut = latchReachedZero == false && timeout.millis() != 0;
            SingleNodeShutdownStatus status = lastStatus.get();
            if (timedOut && status != null && status.migrationStatus().getShardsRemaining() > 0) {
                logger.info("Timed out waiting for graceful shutdown, retrieving current recoveries status");
                logDetailedRecoveryStatusAndWait();
            }

            final long end = threadPool.rawRelativeTimeInMillis();
            final long shutdownDuration = end - started;
            final ShutdownStatus shutdownStatus = getShutdownStatus(failed.get(), status);
            logger.info(
                new ESLogMessage("shutdown completed after [{}] ms with status [{}]", shutdownDuration, status) //
                    .withFields(
                        Map.of(
                            "elasticsearch.shutdown.status",
                            shutdownStatus.name(),
                            "elasticsearch.shutdown.duration",
                            shutdownDuration,
                            "elasticsearch.shutdown.timed-out",
                            timedOut
                        )
                    )
            );
            metrics.recordShutdownTime(shutdownDuration, shutdownStatus, timedOut);
            if (migrationStartMillis.get() != UNSET) {
                final boolean migrationCompleted = migrationCompleteMillis.get() != UNSET;
                final long migrationEndMillis = migrationCompleted ? migrationCompleteMillis.get() : end;
                final long migrationDuration = migrationEndMillis - migrationStartMillis.get();
                logger.info(
                    new ESLogMessage("shutdown shard migration took [{}] ms, completed [{}]", migrationDuration, migrationCompleted) //
                        .withFields(
                            Map.of(
                                "elasticsearch.shutdown.migration.duration",
                                migrationDuration,
                                "elasticsearch.shutdown.migration.completed",
                                migrationCompleted
                            )
                        )
                );
                metrics.recordMigrationTime(migrationDuration, migrationCompleted);
            }
            return isReady(status) ? Outcome.READY : Outcome.NOT_READY;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(ex);
        }
    }

    @Override
    public void blockTermination() {
        // The kubernetes descheduler can shut down pods. For deployments having just a single
        // pod of a given type, the pod being shut down does not yet have a replacement ready.
        // To reduce the probability and duration of downtime, we hold off actually beginning shutdown
        // until a replacement pod with the same role is ready.

        DiscoveryNode localNode = clusterService.state().nodes().getLocalNode();
        if (localNode == null) {
            logger.info("No local node yet; continuing with shutdown");
            return;
        }

        if (ReadinessService.PORT.get(clusterService.getSettings()) == -1) {
            // If the readiness port is not configured, we take that as an indication that
            // readiness checking is not desired. Strictly speaking,
            // it's actually more appropriate to check a node's readiness if _its_ readiness service is configured;
            // but in real clusters, we'd expect readiness to be configured uniformly across the nodes anyway,
            // and this check is simpler, quicker, more deterministic, and more fault-tolerant
            // than somehow trying to detect whether the remote node has its readiness service configured.
            //
            // If we don't do this check at all, then clusters with readiness checking disabled
            // can hang at shutdown waiting for a readiness-enabled node that will never arrive.
            logger.info("Readiness port not configured; continuing with shutdown without blocking");
            return;
        }

        // Note that waiting for all the same roles as the current node would mean we could never remove roles.
        // Instead, these roles are expected to be disjoint; stateless nodes do not share them, so we find
        // the one relevant role of the current node.
        Set<DiscoveryNodeRole> relevantRoles = Set.of(
            DiscoveryNodeRole.INDEX_ROLE,
            DiscoveryNodeRole.SEARCH_ROLE,
            DiscoveryNodeRole.ML_ROLE
        );
        Set<DiscoveryNodeRole> currentRoles = localNode.getRoles();
        Set<DiscoveryNodeRole> foundRoles = localNode.getRoles().stream().filter(relevantRoles::contains).collect(Collectors.toSet());
        if (foundRoles.isEmpty()) {
            assert false : "Expected all stateless nodes to have exactly one role from " + relevantRoles;
            logger.warn(
                "Current node roles "
                    + currentRoles
                    + " do not contain any relevant roles in "
                    + relevantRoles
                    + " to block on. Continuing with shutdown."
            );
            return;
        } else if (foundRoles.size() > 1) {
            assert false : "Expected all stateless nodes to have exactly one role from " + relevantRoles;
            logger.warn(
                "Current node roles "
                    + currentRoles
                    + " contain more than one role from "
                    + relevantRoles
                    + " but expected these roles to be disjoint"
            );
            return;
        }
        DiscoveryNodeRole targetRole = foundRoles.iterator().next();
        if (targetRole == DiscoveryNodeRole.ML_ROLE) {
            logger.info("Node with role {} is allowed to scale to zero; proceeding with shutdown", targetRole);
            return;
        }
        logger.info("Blocking shutdown of node {} waiting for a node with role {}", localNode.getId(), targetRole);
        Predicate<DiscoveryNode> nodeFilter = node -> node.getId().equals(nodeId) == false && node.getRoles().contains(targetRole);

        // Seed the known node set from the current cluster state *before* registering the listener. The listener fires on the
        // cluster applier thread while this setup runs on the shutdown thread, so seeding it afterwards would let this (older)
        // snapshot clobber a fresher node set already published by the listener. That would make maybeSendReadyCheck wrongly
        // treat a just-added node as gone and silently drop its readiness check, hanging shutdown forever (see #148037).
        ReadyChecker readyChecker = new ReadyChecker(clusterService.state().nodes().stream());

        // Watch for new nodes to join
        ClusterStateListener nodesChangedListener = event -> {
            if (event.nodesChanged() == false) {
                return;
            }
            readyChecker.setCurrentNodes(event.state().nodes().stream());
            Set<DiscoveryNode> addedNodes = event.nodesDelta().addedNodes().stream().filter(nodeFilter).collect(Collectors.toSet());
            readyChecker.sendReadyChecks(addedNodes);
        };
        clusterService.addListener(nodesChangedListener);

        // Immediately check any nodes already in the cluster. Re-read the state so we don't miss a node that joined between the
        // snapshot above and registering the listener; pendingNodes dedups against anything the listener also picked up.
        Set<DiscoveryNode> nodes = clusterService.state().nodes().stream().filter(nodeFilter).collect(Collectors.toSet());
        readyChecker.sendReadyChecks(nodes);

        // Now block and wait for the first ready response
        try {
            logger.debug("Waiting for replacement node");
            readyChecker.readyLatch.await();
            logger.info("Replacement node is ready; proceeding with shutdown");
        } catch (InterruptedException e) {
            logger.warn("Interrupted while waiting for nodes to be ready, continuing with shutdown.");
            Thread.currentThread().interrupt();
            assert false : "Shutdown thread interrupted";
        }
        clusterService.removeListener(nodesChangedListener);
    }

    /**
     * Tracks the readiness checks currently in flight and indicates when at least one has succeeded.
     */
    private class ReadyChecker {
        /**
         * IDs of nodes for which there's already a request loop in progress.
         * (Nodes that successfully indicate readiness are not removed from here,
         * since there's never any point making another request to such a node; we're done!)
         */
        private final Set<String> pendingNodes = new HashSet<>();

        /**
         * The IDs of the nodes currently in the cluster, used to stop retries on nodes that have left.
         * Seeded from the current cluster state in the constructor (before the cluster state listener is
         * registered, and thus before any readiness check runs) so it is never observed unset, and updated
         * by the listener as nodes come and go. Volatile because the listener writes it from the cluster
         * applier thread while readiness checks read it from other threads.
         */
        private volatile Set<String> currentNodes;

        ReadyChecker(Stream<DiscoveryNode> initialNodes) {
            setCurrentNodes(initialNodes);
        }

        private void setCurrentNodes(Stream<DiscoveryNode> nodes) {
            this.currentNodes = nodes.map(DiscoveryNode::getId).collect(Collectors.toSet());
        }

        /**
         * Indicates when at least one suitable node is ready and termination can proceed
         */
        final CountDownLatch readyLatch = new CountDownLatch(1);

        /**
         * Ensures there are ready checks pending for all {@code suitableNodes}
         * that are in the cluster
         * without kicking off redundant checks for the same node.
         * <p>
         * {@code suitableNodes} may (redundantly) contain nodes we're already watching.
         *
         * @param suitableNodes nodes to which we want to ensure a readiness check is in progress.
         */
        void sendReadyChecks(Set<DiscoveryNode> suitableNodes) {
            // We want to retry this on a timescale of pollInterval, but also want to respond promptly
            // if the node becomes ready much sooner than that, so we do an initial exponential backoff
            // until we hit pollInterval.
            TimeValue initialRetryInterval = timeValueMillis(max(pollInterval.millis() / 32, 1));

            for (DiscoveryNode node : suitableNodes) {
                if (pendingNodes.add(node.getId())) {
                    maybeSendReadyCheck(node, initialRetryInterval);
                } else {
                    logger.debug("Node {} already has a pending readiness check", node.getId());
                }
            }
        }

        /**
         * Sends a {@link ReadinessRequest} to {@code node}, retrying with exponential backoff on error.
         * For nodes removed from the cluster, we quit the retry loop and remove the node from {@link #pendingNodes}
         * in case it re-joins in the future.
         */
        private void maybeSendReadyCheck(DiscoveryNode node, TimeValue retryInterval) {
            if (this.currentNodes.contains(node.getId()) == false) {
                logger.debug("Node {} no longer exists in the cluster", node.getId());
                // Remove the node from pendingNodes so that we start up a fresh request loop if it ever rejoins
                pendingNodes.remove(node.getId());
                return;
            }

            try (var ignored = threadPool.getThreadContext().newEmptySystemContext()) {
                logger.debug("Sending readiness check to node {}", node.getId());

                remoteTransportClient.sendRequest(
                    node,
                    TransportReadinessAction.TYPE.name(),
                    new ReadinessRequest(),
                    new TransportResponseHandler.Empty() {
                        @Override
                        public Executor executor() {
                            return TransportResponseHandler.TRANSPORT_WORKER;
                        }

                        @Override
                        public void handleResponse() {
                            logger.debug("Node " + node.getId() + " is ready, continuing with shutdown");
                            readyLatch.countDown();
                        }

                        @Override
                        public void handleException(TransportException exp) {
                            logger.warn("Readiness check request failed", exp);
                            if (readyLatch.getCount() > 0) {
                                logger.debug("Will retry in {}", retryInterval);
                                TimeValue nextRetryInterval = timeValueMillis(min(2 * retryInterval.millis(), pollInterval.millis()));
                                threadPool.schedule(
                                    () -> maybeSendReadyCheck(node, nextRetryInterval),
                                    retryInterval,
                                    threadPool.generic()
                                );
                            }
                        }
                    }
                );

                logger.debug("Sent readiness check for node {}", node.getId());
            }
        }

    }

    /**
     * Only the last status polled tells whether the node's shards are safe elsewhere. It is unset if the registration failed. Since
     * polling stops at {@link SingleNodeShutdownMetadata.Status#COMPLETE}, a failed poll, a missing record or a timeout leaves an
     * earlier, incomplete one.
     */
    private static boolean isReady(SingleNodeShutdownStatus lastStatus) {
        return lastStatus != null && lastStatus.overallStatus() == SingleNodeShutdownMetadata.Status.COMPLETE;
    }

    private static ShutdownStatus getShutdownStatus(boolean failed, SingleNodeShutdownStatus status) {
        if (failed) {
            return ShutdownStatus.FAILED;
        } else if (status != null) {
            return ShutdownStatus.fromMetadataStatus(status.overallStatus());
        } else {
            return ShutdownStatus.UNKNOWN;
        }
    }

    /// Shutdown outcome values used for metrics attributes and structured logs.
    enum ShutdownStatus {
        FAILED,
        NOT_STARTED,
        IN_PROGRESS,
        STALLED,
        COMPLETE,
        UNKNOWN;

        private static ShutdownStatus fromMetadataStatus(SingleNodeShutdownMetadata.Status status) {
            return switch (status) {
                case NOT_STARTED -> NOT_STARTED;
                case IN_PROGRESS -> IN_PROGRESS;
                case STALLED -> STALLED;
                case COMPLETE -> COMPLETE;
            };
        }
    }

    private void logDetailedRecoveryStatusAndWait() {
        CountDownLatch latch = new CountDownLatch(1);
        logDetailedRecoveryStatus(latch::countDown);
        try {
            latch.await(); // no need for a timeout, if this takes too long the node will shutdown anyways
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private void logDetailedRecoveryStatus(Releasable releasable) {
        var request = new RecoveryRequest();
        request.activeOnly(true);
        client.execute(RecoveryAction.INSTANCE, request, ActionListener.releaseAfter(new ActionListener<>() {
            @Override
            public void onResponse(RecoveryResponse recoveryResponse) {
                logger.warn("Ongoing recoveries: {}", recoveryResponse);
            }

            @Override
            public void onFailure(Exception ex) {
                logger.error("Failed to get recoveries status", ex);
            }
        }, releasable));
    }

    private PutShutdownNodeAction.Request shutdownRequest() {
        PutShutdownNodeAction.Request request = new PutShutdownNodeAction.Request(
            timeout,
            timeout,
            nodeId,
            SingleNodeShutdownMetadata.Type.SIGTERM,
            "node sigterm",
            null,
            null,
            timeout
        );
        assert request.validate() == null;
        return request;
    }

    /**
     * Once the shard migration is complete we would expect the node to shutdown soon. If it is still running after
     * {@link #lingeringNodeWarnThreshold}, something is holding it up and each such case needs investigating. The task is not
     * cancelled when the handler returns, since the hang may be in the rest of the shutdown, including after the node thread pool has
     * shut down. So it runs on {@link #lingeringNodeWatchdog} and not on the node thread pool. It cannot delay the process exit: the
     * watchdog thread is a daemon, and the warning only samples threads for a bounded time.
     */
    private void scheduleLingeringNodeWarning(AtomicReference<SingleNodeShutdownStatus> lastStatus) {
        lingeringNodeWatchdog.accept(() -> {
            logger.warn(
                new ESLogMessage(
                    "node [{}] is still running [{}] after its shard migration for shutdown completed, last polled shutdown status [{}]",
                    nodeId,
                    lingeringNodeWarnThreshold,
                    lastStatus.get()
                ).withFields(Map.of("elasticsearch.shutdown.lingering", true))
            );
            HotThreads.logLocalHotThreads(
                logger,
                Level.WARN,
                "hot threads of node still running after shutdown shard migration completed",
                ReferenceDocs.LOGGING
            );
        }, lingeringNodeWarnThreshold);
    }

    /**
     * Runs {@code command} once after {@code delay} on a new daemon {@link Timer} thread. The timer is not tied to the node lifecycle,
     * so it still runs after the node thread pool and the plugins have closed. A daemon thread does not block the process exit, and the
     * timer stops its thread once the command has run.
     */
    static void runOnOwnTimer(String threadName, Runnable command, TimeValue delay) {
        final var timer = new Timer(threadName, true);
        timer.schedule(new TimerTask() {
            @Override
            public void run() {
                try {
                    command.run();
                } finally {
                    timer.cancel();
                }
            }
        }, delay.millis());
    }

    private void pollStatusAndLoop(
        int poll,
        CountDownLatch latch,
        AtomicReference<SingleNodeShutdownStatus> lastStatus,
        AtomicLong migrationCompleteMillis
    ) {
        // This transport action does not use a timeout, so we use INFINITE_MASTER_NODE_TIMEOUT as a way to express "this will not time out"
        final var request = new GetShutdownStatusAction.Request(INFINITE_MASTER_NODE_TIMEOUT, nodeId);
        client.execute(GetShutdownStatusAction.INSTANCE, request, ActionListener.wrap(res -> {
            final var statuses = res.getShutdownStatuses();
            if (statuses.isEmpty()) {
                // The record this node registered is gone, e.g. deleted through the API. Without it nothing tells whether the node's
                // shards are safe elsewhere, so stop polling; the last status polled, if any, was not complete, which leaves the node
                // not ready.
                logger.warn("no shutdown record found for this node, ending shutdown status polling");
                latch.countDown();
                return;
            }
            assert statuses.size() == 1 : "got more than this node's shutdown status";
            SingleNodeShutdownStatus status = statuses.get(0);
            lastStatus.set(status);
            if (status.migrationStatus().getStatus() == SingleNodeShutdownMetadata.Status.COMPLETE) {
                if (migrationCompleteMillis.compareAndSet(UNSET, threadPool.rawRelativeTimeInMillis())) {
                    scheduleLingeringNodeWarning(lastStatus);
                }
            }
            if (status.overallStatus().equals(SingleNodeShutdownMetadata.Status.COMPLETE)) {
                logger.debug("node ready for shutdown with status [{}]: {}", status.overallStatus(), status);
                latch.countDown();
            } else {
                final var level = poll % 10 == 0 ? Level.INFO : Level.DEBUG;
                if (logger.isEnabled(level)) {
                    logger.log(
                        level,
                        new ESLogMessage("polled for shutdown status: {}", status).withFields(
                            Map.of("elasticsearch.shutdown.poll_count", poll)
                        )
                    );
                    if (poll > 0) {
                        HotThreads.logLocalHotThreads(
                            logger,
                            level,
                            "hot threads while waiting for shutdown [poll_count=" + poll + "]",
                            ReferenceDocs.LOGGING
                        );
                        logDetailedRecoveryStatus(() -> {});
                    }
                }
                threadPool.schedule(
                    () -> pollStatusAndLoop(poll + 1, latch, lastStatus, migrationCompleteMillis),
                    pollInterval,
                    threadPool.generic()
                );
            }
        }, ex -> {
            // if the node times out while waiting for a graceful shutdown, it's likely that the last GetShutdownStatusAction
            // invocation will fail with a NodeClosedException. Logging in this case is not necessary (we already timed out and started
            // the immediate shutdown process) and could lead to a spurious entry in our dashboards, so let's skip it.
            if (ex instanceof NodeClosedException == false) {
                logger.warn("failed to get shutdown status for this node while waiting for shutdown, stopping immediately", ex);
            }
            latch.countDown();
        }));
    }
}
