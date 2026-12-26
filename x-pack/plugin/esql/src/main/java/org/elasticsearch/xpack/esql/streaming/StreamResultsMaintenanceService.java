/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.CountDownActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;

/**
 * Runs an {@link ExpiredStreamReaper} periodically for each project, on the node that holds the primary of shard 0 of its stream index.
 * Shard 0 only picks the node, without coordination: a run covers every shard.
 * <p>
 * Modelled on {@code AsyncTaskMaintenanceService}, with its fields and methods in the same order and the additions at the end. The
 * differences:
 * <ul>
 *     <li>A project has a {@link Cleanup} instead of one delete by query. It is kept between runs, as it remembers the running streams
 *     whose node is gone.</li>
 *     <li>There is no {@code ProjectResolver}: the client of a cleanup is bound to its project.</li>
 *     <li>A run takes many requests and can outlive a stop. {@link #runInFlight} holds back the next one, and {@link #cleanupStopped} ends
 *     it early.</li>
 *     <li>Neither a cleanup that throws nor a scheduled run that could not be cancelled breaks the schedule.</li>
 * </ul>
 */
public class StreamResultsMaintenanceService extends AbstractLifecycleComponent implements ClusterStateListener {

    /** The time from the end of a run to the start of the next. An undocumented expert setting, mainly for tests. */
    public static final Setting<TimeValue> STREAM_RESULTS_CLEANUP_INTERVAL_SETTING = Setting.timeSetting(
        "esql.stream.results.cleanup_interval",
        TimeValue.timeValueHours(1),
        TimeValue.timeValueSeconds(1),
        Setting.Property.NodeScope
    );

    private static final Logger logger = LogManager.getLogger(StreamResultsMaintenanceService.class);

    private final ClusterService clusterService;
    private final String localNodeId;
    private final ThreadPool threadPool;
    private final Function<ProjectId, Cleanup> newCleanup;
    private final TimeValue delay;

    private final AtomicBoolean isPaused = new AtomicBoolean(false); // allow tests to simulate restarts
    private boolean isCleanupRunning;
    // one per project whose shard 0 primary is on this node, kept between runs
    private final Map<ProjectId, Cleanup> cleanups = new HashMap<>();
    private volatile Scheduler.Cancellable cancellable;
    // a run has started and not ended, also if the service was stopped since
    private boolean runInFlight;

    public StreamResultsMaintenanceService(
        ClusterService clusterService,
        String localNodeId,
        Settings nodeSettings,
        ThreadPool threadPool,
        Client client,
        StreamMetrics metrics
    ) {
        this.clusterService = clusterService;
        this.localNodeId = localNodeId;
        this.threadPool = threadPool;
        this.newCleanup = projectId -> new ExpiredStreamReaper(
            "project [" + projectId + "]",
            createSystemIndexClient(client, projectId),
            nodeId -> clusterService.state().nodes().nodeExists(nodeId),
            () -> cleanupStopped(projectId),
            threadPool::absoluteTimeInMillis,
            threadPool::relativeTimeInMillis,
            metrics
        );
        this.delay = STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.get(nodeSettings);
    }

    /** For tests, which replace the reaper. */
    StreamResultsMaintenanceService(
        ClusterService clusterService,
        String localNodeId,
        Settings nodeSettings,
        ThreadPool threadPool,
        Function<ProjectId, Cleanup> newCleanup
    ) {
        this.clusterService = clusterService;
        this.localNodeId = localNodeId;
        this.threadPool = threadPool;
        this.newCleanup = newCleanup;
        this.delay = STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.get(nodeSettings);
    }

    @Override
    protected void doStart() {
        clusterService.addListener(this);
    }

    @Override
    protected void doStop() {
        clusterService.removeListener(this);
        stopCleanup();
    }

    // exposed for tests
    public void pause() {
        if (isPaused.compareAndSet(false, true)) {
            synchronized (lifecycle) {
                assert lifecycle.started();
                doStop();
            }
        }
    }

    // exposed for tests
    public boolean unpause() {
        if (isPaused.compareAndSet(true, false)) {
            synchronized (lifecycle) {
                assert lifecycle.started();
                doStart();
            }
            return true;
        } else {
            return false;
        }
    }

    @Override
    protected final void doClose() {}

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        final ClusterState state = event.state();
        if (state.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
            // Wait until the gateway has recovered from disk.
            return;
        }
        tryStartCleanup(state);
    }

    synchronized void tryStartCleanup(ClusterState state) {
        if (lifecycle.stoppedOrClosed()) {
            return;
        }

        final List<ProjectId> projectsOnLocalNode = state.metadata().projects().keySet().stream().filter(project -> {
            IndexAbstraction index = state.projectState(project).metadata().getIndicesLookup().get(INDEX);

            if (index == null || index.getWriteIndex() == null) {
                return false;
            }

            final IndexRoutingTable indexRouting = state.routingTable(project).index(index.getWriteIndex());
            if (indexRouting == null) {
                return false;
            }
            final String primaryNodeId = indexRouting.shard(0).primaryShard().currentNodeId();
            return localNodeId.equals(primaryNodeId);
        }).toList();

        if (projectsOnLocalNode.isEmpty()) {
            cleanups.clear();
            if (isCleanupRunning) {
                stopCleanup();
            }
        } else {
            cleanups.keySet().retainAll(projectsOnLocalNode);
            projectsOnLocalNode.forEach(project -> cleanups.computeIfAbsent(project, newCleanup));
            if (isCleanupRunning == false) {
                isCleanupRunning = true;
                executeNextCleanup();
            }
        }
    }

    synchronized void executeNextCleanup() {
        // a run that is still in flight schedules the next one when it ends
        if (isCleanupRunning && runInFlight == false) {
            runInFlight = true;
            ActionListener<Void> listener = new CountDownActionListener(cleanups.size(), ActionListener.running(this::scheduleNextCleanup));
            for (Cleanup cleanup : cleanups.values()) {
                cleanupIndex(cleanup, listener);
            }
        }
    }

    private void cleanupIndex(Cleanup cleanup, ActionListener<Void> listener) {
        // completes the listener also if the cleanup throws, so that the next run is scheduled
        ActionListener.run(listener, cleanup::run);
    }

    synchronized void scheduleNextCleanup() {
        runInFlight = false;
        if (isCleanupRunning) {
            if (cancellable != null) {
                // a scheduled run that a stop came too late to cancel may have started this one: without this, two schedules would go on
                cancellable.cancel();
            }
            try {
                cancellable = threadPool.schedule(this::executeNextCleanup, delay, threadPool.generic());
            } catch (EsRejectedExecutionException e) {
                if (e.isExecutorShutdown()) {
                    logger.debug("failed to schedule next maintenance task; shutting down", e);
                } else {
                    throw e;
                }
            }
        }
    }

    synchronized void stopCleanup() {
        if (isCleanupRunning) {
            if (cancellable != null && cancellable.isCancelled() == false) {
                cancellable.cancel();
            }
            isCleanupRunning = false;
        }
    }

    /** Whether a run should end: the service has stopped, or the shard 0 primary of the project has left this node. */
    synchronized boolean cleanupStopped(ProjectId projectId) {
        return isCleanupRunning == false || cleanups.containsKey(projectId) == false;
    }

    /** Gate the setting behind {@link EsqlStreamResultsIndexDescriptor#FEATURE_FLAG} */
    public static List<Setting<?>> settings() {
        return EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() ? List.of(STREAM_RESULTS_CLEANUP_INTERVAL_SETTING) : List.of();
    }

    /** Removes the expired streams of one project. */
    @FunctionalInterface
    interface Cleanup {
        /** Must complete the listener. Is not called again before it has. */
        void run(ActionListener<Void> listener);
    }
}
