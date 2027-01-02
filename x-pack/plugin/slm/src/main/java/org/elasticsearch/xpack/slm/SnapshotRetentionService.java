/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.slm;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.LocalNodeMasterListener;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.scheduler.SchedulerEngine;
import org.elasticsearch.common.scheduler.TimeValueSchedule;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.ilm.LifecycleSettings;
import org.elasticsearch.xpack.core.scheduler.CronSchedule;
import org.elasticsearch.xpack.core.slm.SnapshotLifecyclePolicy;

import java.io.Closeable;
import java.time.Clock;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * The {@code SnapshotRetentionService} is responsible for scheduling the period kickoff of SLM's
 * snapshot retention. This means that when the retention schedule setting is configured, the
 * scheduler schedules a job that, when triggered, will delete snapshots according to the retention
 * policy configured in the {@link SnapshotLifecyclePolicy}.
 */
public class SnapshotRetentionService implements LocalNodeMasterListener, Closeable {

    static final String SLM_RETENTION_JOB_ID = "slm-retention-job";
    static final String SLM_RETENTION_MANUAL_JOB_ID = "slm-execute-manual-retention-job";

    private static final Logger logger = LogManager.getLogger(SnapshotRetentionService.class);

    private final SchedulerEngine scheduler;
    private final SnapshotRetentionTask retentionTask;
    private final Clock clock;
    private final AtomicBoolean running = new AtomicBoolean(true);

    private volatile String slmRetentionSchedule;
    private volatile TimeValue slmRetentionInterval;
    private volatile boolean isMaster = false;
    private volatile ClusterService clusterService;

    public SnapshotRetentionService(Settings settings, Supplier<SnapshotRetentionTask> taskSupplier, Clock clock) {
        this.clock = clock;
        this.scheduler = new SchedulerEngine(settings, clock);
        this.retentionTask = taskSupplier.get();
        this.scheduler.register(this.retentionTask);
        this.slmRetentionSchedule = LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING.get(settings);
        this.slmRetentionInterval = LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING.get(settings);
    }

    /**
     * Initializer method to avoid the publication of a self reference in the constructor.
     */
    public void init(ClusterService clusterService) {
        this.clusterService = clusterService;
        clusterService.addLocalNodeMasterListener(this);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING, this::setUpdateSchedule);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING, this::setUpdateInterval);
    }

    void setUpdateInterval(TimeValue retentionInterval) {
        this.slmRetentionInterval = retentionInterval;
        // The interval has changed, which takes precedence over the cron schedule, so reschedule the retention job
        rescheduleRetentionJob();
    }

    void setUpdateSchedule(String retentionSchedule) {
        this.slmRetentionSchedule = retentionSchedule;
        // The schedule has changed, so reschedule the retention job
        rescheduleRetentionJob();
    }

    // Only used for testing
    SchedulerEngine getScheduler() {
        return this.scheduler;
    }

    @Override
    public void onMaster() {
        this.isMaster = true;
        rescheduleRetentionJob();
    }

    @Override
    public void offMaster() {
        this.isMaster = false;
        cancelRetentionJob();
    }

    /**
     * Schedules retention by {@link LifecycleSettings#SLM_RETENTION_INTERVAL_SETTING} if it is set, which takes precedence, and otherwise
     * by the cron {@link LifecycleSettings#SLM_RETENTION_SCHEDULE_SETTING}. With neither, retention is not scheduled.
     */
    private void rescheduleRetentionJob() {
        final TimeValue interval = this.slmRetentionInterval;
        final String schedule = this.slmRetentionSchedule;
        if (this.running.get() && this.isMaster) {
            if (interval.equals(LifecycleSettings.SLM_RETENTION_INTERVAL_DISABLED) == false) {
                logger.debug("scheduling SLM retention job every [{}]", interval);
                this.scheduler.add(
                    new SchedulerEngine.Job(SLM_RETENTION_JOB_ID, new TimeValueSchedule(interval), intervalStartTime(interval))
                );
                return;
            } else if (Strings.hasText(schedule)) {
                logger.debug("scheduling SLM retention job for [{}]", schedule);
                this.scheduler.add(new SchedulerEngine.Job(SLM_RETENTION_JOB_ID, new CronSchedule(schedule)));
                return;
            }
        }
        // Not the master, or no schedule or interval is set, so cancel the scheduled retention job
        cancelRetentionJob();
    }

    /**
     * An interval schedule fires at {@code startTime + n * interval}. If the start time were simply when this node became master then
     * every change of master would restart the interval, so a cluster whose master changes more often than the interval would never
     * run retention, and clusters whose masters start together (e.g. during a rollout) would all run retention together.
     * Instead the grid of run times is anchored on an offset derived from the cluster UUID: it is the same on every master of a given
     * cluster, and different between clusters.
     *
     * @return the start time to schedule an interval with, or {@code null} to fall back to the time the job is scheduled if the cluster
     *         UUID is not known yet (it will be corrected the next time the job is rescheduled)
     */
    @Nullable
    private Long intervalStartTime(TimeValue interval) {
        final ClusterService clusterService = this.clusterService;
        if (clusterService == null) {
            return null;
        }
        final String clusterUuid = clusterService.state().metadata().clusterUUID();
        if (Metadata.UNKNOWN_CLUSTER_UUID.equals(clusterUuid)) {
            return null;
        }
        return alignedStartTime(clusterUuid, interval.millis(), clock.millis());
    }

    /**
     * @return the latest instant at or before {@code now} on the grid of run times for {@code intervalMillis} whose offset is derived from
     *         {@code clusterUuid}. Using the most recent grid point, rather than the offset itself, keeps the first run one interval at
     *         most from now: a start time far in the past would make the scheduler consider the first run overdue and fire immediately.
     */
    static long alignedStartTime(String clusterUuid, long intervalMillis, long now) {
        // String#hashCode is specified, so every node derives the same offset from the same UUID
        final long offset = Math.floorMod((long) clusterUuid.hashCode(), intervalMillis);
        return now - Math.floorMod(now - offset, intervalMillis);
    }

    private void cancelRetentionJob() {
        this.scheduler.scheduledJobIds().forEach(this.scheduler::remove);
    }

    /**
     * Manually trigger snapshot retention
     */
    public void triggerRetention() {
        if (this.isMaster) {
            long now = clock.millis();
            this.retentionTask.triggered(new SchedulerEngine.Event(SLM_RETENTION_MANUAL_JOB_ID, now, now));
        }
    }

    @Override
    public void close() {
        if (this.running.compareAndSet(true, false)) {
            this.scheduler.stop();
        }
    }
}
