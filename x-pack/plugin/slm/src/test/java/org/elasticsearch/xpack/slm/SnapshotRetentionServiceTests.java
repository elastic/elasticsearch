/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.slm;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.scheduler.SchedulerEngine;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ilm.LifecycleSettings;
import org.elasticsearch.xpack.core.slm.SnapshotLifecyclePolicyMetadataTests;
import org.elasticsearch.xpack.core.watcher.watch.ClockMock;
import org.elasticsearch.xpack.slm.history.SnapshotHistoryStore;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.Mockito.mock;

public class SnapshotRetentionServiceTests extends ESTestCase {

    private static final ClusterSettings clusterSettings;
    static {
        Set<Setting<?>> internalSettings = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        internalSettings.add(LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING);
        internalSettings.add(LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING);
        internalSettings.add(LifecycleSettings.SLM_MINIMUM_INTERVAL_SETTING);
        clusterSettings = new ClusterSettings(Settings.EMPTY, internalSettings);
    }

    public void testJobsAreScheduled() throws InterruptedException {
        ClockMock clock = new ClockMock();

        ThreadPool threadPool = new TestThreadPool("test");
        try (
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, clusterSettings);
            SnapshotRetentionService service = new SnapshotRetentionService(Settings.EMPTY, FakeRetentionTask::new, clock)
        ) {
            service.init(clusterService);
            assertThat(service.getScheduler().jobCount(), equalTo(0));

            service.onMaster();
            service.setUpdateSchedule(SnapshotLifecyclePolicyMetadataTests.randomCronSchedule());
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            service.offMaster();
            assertThat(service.getScheduler().jobCount(), equalTo(0));

            service.onMaster();
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            service.setUpdateSchedule("");
            assertThat(service.getScheduler().jobCount(), equalTo(0));

            // Service should not scheduled any jobs once closed
            service.close();
            service.onMaster();
            assertThat(service.getScheduler().jobCount(), equalTo(0));

            threadPool.shutdownNow();
        }
    }

    public void testIntervalScheduleIsScheduled() throws InterruptedException {
        ClockMock clock = new ClockMock();

        ThreadPool threadPool = new TestThreadPool("test");
        try (
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, clusterSettings);
            SnapshotRetentionService service = new SnapshotRetentionService(Settings.EMPTY, FakeRetentionTask::new, clock)
        ) {
            service.init(clusterService);
            service.onMaster();
            service.setUpdateInterval(TimeValue.timeValueMinutes(30));
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            service.offMaster();
            assertThat(service.getScheduler().jobCount(), equalTo(0));
        } finally {
            threadPool.shutdownNow();
            threadPool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    public void testIntervalScheduleIsScheduledWithKnownClusterUuid() throws InterruptedException {
        ClockMock clock = new ClockMock();

        ThreadPool threadPool = new TestThreadPool("test");
        try (
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, clusterSettings);
            SnapshotRetentionService service = new SnapshotRetentionService(Settings.EMPTY, FakeRetentionTask::new, clock)
        ) {
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state())
                    .metadata(Metadata.builder(clusterService.state().metadata()).clusterUUID(randomUUID()).clusterUUIDCommitted(true))
            );
            service.init(clusterService);
            service.onMaster();
            service.setUpdateInterval(TimeValue.timeValueMinutes(30));
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            // a change of master does not stop the job from being scheduled again
            service.offMaster();
            assertThat(service.getScheduler().jobCount(), equalTo(0));
            service.onMaster();
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));
        } finally {
            threadPool.shutdownNow();
            threadPool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    /**
     * The grid of run times must depend only on the cluster UUID and the interval, so that every master of a cluster agrees on it
     * whenever it was elected.
     */
    public void testAlignedStartTimeDoesNotDependOnWhenTheMasterWasElected() {
        final long interval = randomLongBetween(1, TimeValue.timeValueDays(7).millis());
        final String clusterUuid = randomUUID();
        final long now = randomLongBetween(1_000_000_000_000L, 2_000_000_000_000L);

        final long start = SnapshotRetentionService.alignedStartTime(clusterUuid, interval, now);
        // the first run is at most one interval away and is never overdue
        assertThat(start, lessThanOrEqualTo(now));
        assertThat(now - start, lessThan(interval));

        // a master elected at any other moment lands on the same grid of run times
        final long laterNow = now + randomLongBetween(0, 10 * interval);
        final long laterStart = SnapshotRetentionService.alignedStartTime(clusterUuid, interval, laterNow);
        assertThat(laterStart, lessThanOrEqualTo(laterNow));
        assertThat(laterNow - laterStart, lessThan(interval));
        assertThat((laterStart - start) % interval, equalTo(0L));
    }

    public void testAlignedStartTimeDiffersBetweenClusters() {
        final long interval = TimeValue.timeValueHours(1).millis();
        final long now = randomLongBetween(1_000_000_000_000L, 2_000_000_000_000L);
        final Set<Long> offsets = new HashSet<>();
        final int clusters = 1000;
        for (int i = 0; i < clusters; i++) {
            offsets.add(Math.floorMod(SnapshotRetentionService.alignedStartTime(randomUUID(), interval, now), interval));
        }
        // Not all clusters may run at the same time. With 1000 random offsets in an hour, a collision rate anywhere near this is
        // a sign that the offsets are not spread out.
        assertThat(offsets.size(), greaterThan(clusters * 9 / 10));
    }

    /**
     * The interval takes precedence over the cron schedule, and retention is only unscheduled when neither is set.
     */
    public void testIntervalTakesPrecedenceOverSchedule() throws InterruptedException {
        ClockMock clock = new ClockMock();

        ThreadPool threadPool = new TestThreadPool("test");
        try (
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, clusterSettings);
            SnapshotRetentionService service = new SnapshotRetentionService(Settings.EMPTY, FakeRetentionTask::new, clock)
        ) {
            service.init(clusterService);
            service.onMaster();
            // the default cron schedule is in effect
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            // an interval replaces the cron schedule rather than adding a second job
            service.setUpdateInterval(TimeValue.timeValueMinutes(30));
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            // the interval is still used when the cron schedule is unset
            service.setUpdateSchedule("");
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));

            // with neither there is nothing to schedule
            service.setUpdateInterval(LifecycleSettings.SLM_RETENTION_INTERVAL_DISABLED);
            assertThat(service.getScheduler().jobCount(), equalTo(0));

            // unsetting the interval falls back to the cron schedule
            service.setUpdateSchedule(SnapshotLifecyclePolicyMetadataTests.randomCronSchedule());
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));
            service.setUpdateInterval(TimeValue.timeValueMinutes(30));
            service.setUpdateInterval(LifecycleSettings.SLM_RETENTION_INTERVAL_DISABLED);
            assertThat(service.getScheduler().scheduledJobIds(), containsInAnyOrder(SnapshotRetentionService.SLM_RETENTION_JOB_ID));
        } finally {
            threadPool.shutdownNow();
            threadPool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    public void testRetentionIntervalSettingValidation() {
        // not set
        assertThat(
            LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING.get(Settings.EMPTY),
            equalTo(LifecycleSettings.SLM_RETENTION_INTERVAL_DISABLED)
        );
        // the default slm.minimum_interval is 15 minutes
        for (String valid : List.of("-1", "15m", "30m", "1h", "7d")) {
            Settings settings = Settings.builder().put(LifecycleSettings.SLM_RETENTION_INTERVAL, valid).build();
            assertThat(
                LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING.get(settings),
                equalTo(TimeValue.parseTimeValue(valid, LifecycleSettings.SLM_RETENTION_INTERVAL))
            );
        }
        for (String invalid : List.of("0", "-2", "0h", "1ms", "14m", "1m", "not an interval", "30")) {
            Settings settings = Settings.builder().put(LifecycleSettings.SLM_RETENTION_INTERVAL, invalid).build();
            expectThrows(IllegalArgumentException.class, () -> LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING.get(settings));
        }

        // the lower bound follows slm.minimum_interval
        Settings lowered = Settings.builder()
            .put(LifecycleSettings.SLM_MINIMUM_INTERVAL, "1m")
            .put(LifecycleSettings.SLM_RETENTION_INTERVAL, "5m")
            .build();
        assertThat(LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING.get(lowered), equalTo(TimeValue.timeValueMinutes(5)));
        Settings raised = Settings.builder()
            .put(LifecycleSettings.SLM_MINIMUM_INTERVAL, "2h")
            .put(LifecycleSettings.SLM_RETENTION_INTERVAL, "1h")
            .build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> LifecycleSettings.SLM_RETENTION_INTERVAL_SETTING.get(raised)
        );
        assertThat(e.getMessage(), containsString("must not be less than [slm.minimum_interval]"));
    }

    /**
     * The cron schedule setting accepts exactly what it always did: an interval is not a valid value for it.
     */
    public void testRetentionScheduleSettingStaysCronOnly() {
        Settings cron = Settings.builder().put(LifecycleSettings.SLM_RETENTION_SCHEDULE, "0 0/30 * * * ?").build();
        assertThat(LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING.get(cron), equalTo("0 0/30 * * * ?"));
        Settings interval = Settings.builder().put(LifecycleSettings.SLM_RETENTION_SCHEDULE, "1h").build();
        expectThrows(IllegalArgumentException.class, () -> LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING.get(interval));
    }

    public void testManualTriggering() throws InterruptedException {
        ClockMock clock = new ClockMock();
        AtomicInteger invoked = new AtomicInteger(0);

        ThreadPool threadPool = new TestThreadPool("test");
        try (
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, clusterSettings);
            SnapshotRetentionService service = new SnapshotRetentionService(Settings.EMPTY, () -> new FakeRetentionTask(event -> {
                assertThat(event.jobName(), equalTo(SnapshotRetentionService.SLM_RETENTION_MANUAL_JOB_ID));
                invoked.incrementAndGet();
            }), clock)
        ) {
            service.init(clusterService);
            service.onMaster();
            service.triggerRetention();
            assertThat(invoked.get(), equalTo(1));

            service.offMaster();
            service.triggerRetention();
            assertThat(invoked.get(), equalTo(1));

            service.onMaster();
            service.triggerRetention();
            assertThat(invoked.get(), equalTo(2));
        } finally {
            threadPool.shutdownNow();
            threadPool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private static class FakeRetentionTask extends SnapshotRetentionTask {
        private final Consumer<SchedulerEngine.Event> onTrigger;

        FakeRetentionTask() {
            this(evt -> {});
        }

        FakeRetentionTask(Consumer<SchedulerEngine.Event> onTrigger) {
            super(mock(Client.class), null, System::nanoTime, mock(SnapshotHistoryStore.class));
            this.onTrigger = onTrigger;
        }

        @Override
        public void triggered(SchedulerEngine.Event event) {
            onTrigger.accept(event);
        }
    }
}
