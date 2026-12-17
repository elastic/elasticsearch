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
            service.setUpdateSchedule("30m");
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
            service.setUpdateSchedule("30m");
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

    public void testRetentionScheduleSettingValidation() {
        for (String valid : List.of(
            "0 30 1 * * ?",
            "0 0/30 * * * ?",
            "0\t0/30\t*\t*\t*\t?",
            "0 30 1 ? * \n",
            "1h",
            "30m",
            "30 m",
            "90s",
            ""
        )) {
            Settings settings = Settings.builder().put(LifecycleSettings.SLM_RETENTION_SCHEDULE, valid).build();
            assertThat(LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING.get(settings), equalTo(valid));
        }
        for (String invalid : List.of("not a schedule", "0", "-1", "0h", "5 5", "0 30 1 * *", "0 0 25 * * ?")) {
            Settings settings = Settings.builder().put(LifecycleSettings.SLM_RETENTION_SCHEDULE, invalid).build();
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> LifecycleSettings.SLM_RETENTION_SCHEDULE_SETTING.get(settings)
            );
            assertThat(e.getMessage(), containsString("invalid cron expression or interval [" + invalid + "]"));
        }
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
