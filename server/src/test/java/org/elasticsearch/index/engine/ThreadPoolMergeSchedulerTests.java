/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergePolicy.OneMerge;
import org.apache.lucene.index.MergeScheduler.MergeSource;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MergeInfo;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergeSchedulerConfig;
import org.elasticsearch.index.engine.ThreadPoolMergeScheduler.MergeTask;
import org.elasticsearch.index.engine.ThreadPoolMergeScheduler.Schedule;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.OptionalLong;
import java.util.PriorityQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class ThreadPoolMergeSchedulerTests extends ESTestCase {

    private NodeEnvironment nodeEnvironment;

    @After
    public void closeNodeEnv() {
        if (nodeEnvironment != null) {
            nodeEnvironment.close();
            nodeEnvironment = null;
        }
    }

    public void testMergesExecuteInSizeOrder() throws IOException {
        DeterministicTaskQueue threadPoolTaskQueue = new DeterministicTaskQueue();
        Settings settings = Settings.builder()
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
            .getThreadPoolMergeExecutorService(threadPoolTaskQueue.getThreadPool(), settings, nodeEnvironment);
        var mergeMetrics = mock(MergeMetrics.class);
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
                threadPoolMergeExecutorService,
                merge -> 0,
                mergeMetrics
            )
        ) {
            List<OneMerge> executedMergesList = new ArrayList<>();
            int mergeCount = randomIntBetween(2, 10);
            for (int i = 0; i < mergeCount; i++) {
                MergeSource mergeSource = mock(MergeSource.class);
                OneMerge oneMerge = mockSizeTrackingMerge();
                when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
                doAnswer(invocation -> {
                    OneMerge merge = (OneMerge) invocation.getArguments()[0];
                    assertFalse(merge.isAborted());
                    executedMergesList.add(merge);
                    return null;
                }).when(mergeSource).merge(any(OneMerge.class));
                threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));

                // verify queued byte metric is recorded for each merge
                verify(mergeMetrics, times(i + 1)).incrementQueuedMergeBytes(any(), anyLong());
            }

            threadPoolTaskQueue.runAllTasks();
            assertThat(executedMergesList.size(), is(mergeCount));

            // verify metrics are reported for each merge
            verify(mergeMetrics, times(mergeCount)).moveQueuedMergeBytesToRunning(any(), anyLong());
            verify(mergeMetrics, times(mergeCount)).decrementRunningMergeBytes(any());
            verify(mergeMetrics, times(mergeCount)).markMergeMetrics(any(), anyLong(), anyLong());

            // assert merges are executed in ascending size order
            for (int i = 1; i < mergeCount; i++) {
                assertThat(
                    executedMergesList.get(i - 1).getStoreMergeInfo().estimatedMergeBytes(),
                    lessThanOrEqualTo(executedMergesList.get(i).getStoreMergeInfo().estimatedMergeBytes())
                );
            }
        }
        assertTrue(threadPoolMergeExecutorService.allDone());
    }

    /**
     * Temp outputs created through the directory handed out for a merge must be rate limited like regular outputs, which also means
     * they stop with a {@link MergePolicy.MergeAbortedException} once the merge has been aborted.
     */
    public void testTempOutputsOfMergeDirectoryAreRateLimited() throws Exception {
        DeterministicTaskQueue threadPoolTaskQueue = new DeterministicTaskQueue();
        Settings settings = Settings.builder()
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
            .getThreadPoolMergeExecutorService(threadPoolTaskQueue.getThreadPool(), settings, nodeEnvironment);
        try (
            Directory directory = newDirectory();
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
                threadPoolMergeExecutorService,
                merge -> 0,
                MergeMetrics.NOOP
            )
        ) {
            MergeSource mergeSource = mock(MergeSource.class);
            OneMerge oneMerge = mockSizeTrackingMerge();
            MergePolicy.OneMergeProgress mergeProgress = new MergePolicy.OneMergeProgress();
            when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
            when(oneMerge.getMergeProgress()).thenReturn(mergeProgress);
            when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
            AtomicReference<Exception> tempOutputFailure = new AtomicReference<>();
            doAnswer(invocation -> {
                OneMerge merge = (OneMerge) invocation.getArguments()[0];
                Directory mergeDirectory = threadPoolMergeScheduler.wrapForMerge(merge, directory);
                mergeProgress.abort();
                try (IndexOutput tempOutput = mergeDirectory.createTempOutput("prefix", "suffix", IOContext.DEFAULT)) {
                    // the rate limiter only checks if the merge is aborted once enough bytes were written
                    int length = 2 * 1024 * 1024;
                    tempOutput.writeBytes(new byte[length], length);
                } catch (Exception e) {
                    tempOutputFailure.set(e);
                }
                return null;
            }).when(mergeSource).merge(any(OneMerge.class));
            threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));

            threadPoolTaskQueue.runAllTasks();
            assertThat(tempOutputFailure.get(), instanceOf(MergePolicy.MergeAbortedException.class));
        }
        assertTrue(threadPoolMergeExecutorService.allDone());
    }

    public void testSimpleMergeTaskBacklogging() {
        int mergeExecutorThreadCount = randomIntBetween(1, 5);
        var mergeMetrics = mock(MergeMetrics.class);
        Settings mergeSchedulerSettings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), mergeExecutorThreadCount)
            .build();
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        // close method waits for running merges to finish, but this test leaves running merges around
        ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
            new ShardId("index", "_na_", 1),
            IndexSettingsModule.newIndexSettings("index", mergeSchedulerSettings),
            threadPoolMergeExecutorService,
            merge -> 0,
            mergeMetrics
        );
        // more merge tasks than merge threads
        int mergeCount = mergeExecutorThreadCount + randomIntBetween(1, 5);
        for (int i = 0; i < mergeCount; i++) {
            MergeSource mergeSource = mock(MergeSource.class);
            OneMerge oneMerge = mockSizeTrackingMerge();
            when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
            when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
            when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
            Schedule schedule = threadPoolMergeScheduler.schedule(
                threadPoolMergeScheduler.newMergeTask(mergeSource, oneMerge, randomFrom(MergeTrigger.values()))
            );
            if (i < mergeExecutorThreadCount) {
                assertThat(schedule, is(Schedule.RUN));
            } else {
                assertThat(schedule, is(Schedule.BACKLOG));
            }
        }
        assertThat(threadPoolMergeScheduler.getRunningMergeTasks().size(), is(mergeExecutorThreadCount));
        assertThat(threadPoolMergeScheduler.getBackloggedMergeTasks().size(), is(mergeCount - mergeExecutorThreadCount));

        // verify no metrics are recorded as no merges have been queued or executed through the merge scheduler
        verifyNoInteractions(mergeMetrics);
    }

    public void testSimpleMergeTaskReEnqueueingBySize() {
        int mergeExecutorThreadCount = randomIntBetween(1, 5);
        Settings mergeSchedulerSettings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), mergeExecutorThreadCount)
            .build();
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        // close method waits for running merges to finish, but this test leaves running merges around
        ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
            new ShardId("index", "_na_", 1),
            IndexSettingsModule.newIndexSettings("index", mergeSchedulerSettings),
            threadPoolMergeExecutorService,
            merge -> 0,
            MergeMetrics.NOOP
        );
        // sort backlogged merges by size
        PriorityQueue<MergeTask> backloggedMergeTasks = new PriorityQueue<>(
            16,
            Comparator.comparingLong(MergeTask::estimatedRemainingMergeSize)
        );
        // more merge tasks than merge threads
        int mergeCount = mergeExecutorThreadCount + randomIntBetween(2, 10);
        for (int i = 0; i < mergeCount; i++) {
            MergeSource mergeSource = mock(MergeSource.class);
            OneMerge oneMerge = mockSizeTrackingMerge();
            when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
            when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
            when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
            MergeTask mergeTask = threadPoolMergeScheduler.newMergeTask(mergeSource, oneMerge, randomFrom(MergeTrigger.values()));
            Schedule schedule = threadPoolMergeScheduler.schedule(mergeTask);
            if (i < mergeExecutorThreadCount) {
                assertThat(schedule, is(Schedule.RUN));
            } else {
                assertThat(schedule, is(Schedule.BACKLOG));
                backloggedMergeTasks.add(mergeTask);
            }
        }
        assertThat(threadPoolMergeScheduler.getRunningMergeTasks().size(), is(mergeExecutorThreadCount));
        assertThat(threadPoolMergeScheduler.getBackloggedMergeTasks().size(), is(backloggedMergeTasks.size()));
        int enqueuedTasksCount = mergeCount - mergeExecutorThreadCount;
        for (int i = 0; i < enqueuedTasksCount; i++) {
            assertThat(threadPoolMergeScheduler.getBackloggedMergeTasks().size(), is(enqueuedTasksCount - i));
            MergeTask runningMergeTask = randomFrom(threadPoolMergeScheduler.getRunningMergeTasks().values());
            runningMergeTask.run();
            var submittedMergeTaskCaptor = ArgumentCaptor.forClass(MergeTask.class);
            verify(threadPoolMergeExecutorService, times(i + 1)).reEnqueueBackloggedMergeTask(submittedMergeTaskCaptor.capture());
            assertThat(submittedMergeTaskCaptor.getValue(), is(backloggedMergeTasks.poll()));
            Schedule schedule = threadPoolMergeScheduler.schedule(submittedMergeTaskCaptor.getValue());
            assertThat(schedule, is(Schedule.RUN));
            assertThat(threadPoolMergeScheduler.getRunningMergeTasks().size(), is(mergeExecutorThreadCount));
        }
    }

    public void testIndexingThrottlingWhenSubmittingMergesWithDiskIOThrottlingEnabled() {
        testIndexingThrottlingWhenSubmittingMerges(true);
    }

    public void testIndexingThrottlingWhenSubmittingMergesWithDiskIOThrottlingDisabled() {
        testIndexingThrottlingWhenSubmittingMerges(false);
    }

    private void testIndexingThrottlingWhenSubmittingMerges(boolean withDiskIOThrottlingEnabled) {
        final int maxThreadCount = randomIntBetween(1, 5);
        // keep maxMergeCount >= maxThreadCount so the test exercises the configured thread count
        final int maxMergeCount = maxThreadCount + randomIntBetween(0, 5);
        List<MergeTask> submittedMergeTasks = new ArrayList<>();
        AtomicBoolean isUsingMaxTargetIORate = new AtomicBoolean(false);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mockThreadPoolMergeExecutorService(
            submittedMergeTasks,
            isUsingMaxTargetIORate
        );
        Settings mergeSchedulerSettings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), maxThreadCount)
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), maxMergeCount)
            .put(MergeSchedulerConfig.AUTO_THROTTLE_SETTING.getKey(), withDiskIOThrottlingEnabled)
            .build();
        TestThreadPoolMergeScheduler threadPoolMergeScheduler = new TestThreadPoolMergeScheduler(
            new ShardId("index", "_na_", 1),
            IndexSettingsModule.newIndexSettings("index", mergeSchedulerSettings),
            threadPoolMergeExecutorService
        );
        // make sure there are more merges submitted than the max merge count limit (which triggers IO throttling)
        int excessMerges = randomIntBetween(1, 10);
        int mergesToSubmit = maxMergeCount + excessMerges;
        boolean expectIndexThrottling = false;
        int submittedMerges = 0;
        // merges are submitted, while some are also scheduled (but none is run)
        while (submittedMerges < mergesToSubmit - 1) {
            isUsingMaxTargetIORate.set(randomBoolean());
            if (submittedMergeTasks.isEmpty() == false && randomBoolean()) {
                // maybe schedule one of the submitted merges (but still it's not run)
                MergeTask mergeTask = randomFrom(submittedMergeTasks);
                submittedMergeTasks.remove(mergeTask);
                mergeTask.schedule();
            } else {
                // submit one new merge
                MergeSource mergeSource = mock(MergeSource.class);
                OneMerge oneMerge = mockSizeTrackingMerge();
                when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
                threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
                submittedMerges++;
                if ((isUsingMaxTargetIORate.get() || withDiskIOThrottlingEnabled == false) && submittedMerges > maxMergeCount) {
                    expectIndexThrottling = true;
                } else if (submittedMerges <= maxMergeCount) {
                    expectIndexThrottling = false;
                }
            }
            // assert IO throttle state
            assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(expectIndexThrottling));
        }
        if (withDiskIOThrottlingEnabled) {
            // submit one last merge when IO throttling is at max value
            isUsingMaxTargetIORate.set(true);
        } else {
            // but if disk IO throttling is not enabled, indexing throttling should still be triggered
            isUsingMaxTargetIORate.set(randomBoolean());
        }
        MergeSource mergeSource = mock(MergeSource.class);
        OneMerge oneMerge = mockSizeTrackingMerge();
        when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
        when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
        when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
        threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
        // assert indexing throttling state because IO throttling is at max value OR disk IO throttling is disabled
        assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(true));
    }

    public void testIndexingThrottlingWhileMergesAreRunning() {
        final int maxThreadCount = randomIntBetween(1, 5);
        // keep maxMergeCount >= maxThreadCount so the test exercises the configured thread count
        final int maxMergeCount = maxThreadCount + randomIntBetween(0, 5);
        List<MergeTask> submittedMergeTasks = new ArrayList<>();
        List<MergeTask> scheduledToRunMergeTasks = new ArrayList<>();
        AtomicBoolean isUsingMaxTargetIORate = new AtomicBoolean(false);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mockThreadPoolMergeExecutorService(
            submittedMergeTasks,
            isUsingMaxTargetIORate
        );
        Settings mergeSchedulerSettings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), maxThreadCount)
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), maxMergeCount)
            .build();
        TestThreadPoolMergeScheduler threadPoolMergeScheduler = new TestThreadPoolMergeScheduler(
            new ShardId("index", "_na_", 1),
            IndexSettingsModule.newIndexSettings("index", mergeSchedulerSettings),
            threadPoolMergeExecutorService
        );
        int mergesToRun = randomIntBetween(0, 5);
        // make sure there are more merges submitted and not run
        int excessMerges = randomIntBetween(1, 10);
        int mergesToSubmit = maxMergeCount + mergesToRun + excessMerges;
        int mergesOutstanding = 0;
        boolean expectIndexThrottling = false;
        // merges are submitted, while some are also scheduled and run
        while (mergesToSubmit > 0) {
            isUsingMaxTargetIORate.set(randomBoolean());
            if (submittedMergeTasks.isEmpty() == false && randomBoolean()) {
                // maybe schedule one submitted merge
                MergeTask mergeTask = randomFrom(submittedMergeTasks);
                submittedMergeTasks.remove(mergeTask);
                Schedule schedule = mergeTask.schedule();
                if (schedule == Schedule.RUN) {
                    scheduledToRunMergeTasks.add(mergeTask);
                }
            } else {
                if (mergesToRun > 0 && scheduledToRunMergeTasks.isEmpty() == false && randomBoolean()) {
                    // maybe run one scheduled merge
                    MergeTask mergeTask = randomFrom(scheduledToRunMergeTasks);
                    scheduledToRunMergeTasks.remove(mergeTask);
                    mergeTask.run();
                    mergesToRun--;
                    mergesOutstanding--;
                } else {
                    // submit one merge
                    MergeSource mergeSource = mock(MergeSource.class);
                    OneMerge oneMerge = mockSizeTrackingMerge();
                    when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                    when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                    when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
                    threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
                    mergesToSubmit--;
                    mergesOutstanding++;
                }
                if (isUsingMaxTargetIORate.get() && mergesOutstanding > maxMergeCount) {
                    expectIndexThrottling = true;
                } else if (mergesOutstanding <= maxMergeCount) {
                    expectIndexThrottling = false;
                }
            }
            // assert IO throttle state
            assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(expectIndexThrottling));
        }
        // execute all remaining merges (submitted or scheduled)
        while (mergesToRun > 0 || submittedMergeTasks.isEmpty() == false || scheduledToRunMergeTasks.isEmpty() == false) {
            // simulate that the {@link ThreadPoolMergeExecutorService} maybe peaked IO un-throttling
            isUsingMaxTargetIORate.set(randomBoolean());
            if (submittedMergeTasks.isEmpty() == false && (scheduledToRunMergeTasks.isEmpty() || randomBoolean())) {
                // maybe schedule one submitted merge
                MergeTask mergeTask = randomFrom(submittedMergeTasks);
                submittedMergeTasks.remove(mergeTask);
                Schedule schedule = mergeTask.schedule();
                if (schedule == Schedule.RUN) {
                    scheduledToRunMergeTasks.add(mergeTask);
                }
            } else {
                // maybe run one scheduled merge
                MergeTask mergeTask = randomFrom(scheduledToRunMergeTasks);
                scheduledToRunMergeTasks.remove(mergeTask);
                mergeTask.run();
                mergesToRun--;
                mergesOutstanding--;
                if (isUsingMaxTargetIORate.get() && mergesOutstanding > maxMergeCount) {
                    expectIndexThrottling = true;
                } else if (mergesOutstanding <= maxMergeCount) {
                    expectIndexThrottling = false;
                }
            }
            // assert IO throttle state
            assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(expectIndexThrottling));
        }
        // all merges done
        assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(false));
    }

    /**
     * Verifies count-based indexing throttle with a custom {@code getMaxMergeCount()} override and no auto IO throttle,
     * which is the mechanism stateless Elasticsearch relies on. Throttle activates when submitted-minus-done merges exceed
     * the configured threshold, and deactivates once enough merges complete.
     */
    public void testIndexingThrottlingWithCustomMaxMergeCount() {
        int maxConcurrentMerges = randomIntBetween(1, 4);
        int factor = randomIntBetween(1, 3);
        int threshold = factor * maxConcurrentMerges;

        List<MergeTask> submittedMergeTasks = new ArrayList<>();
        AtomicBoolean isUsingMaxTargetIORate = new AtomicBoolean(randomBoolean());
        ThreadPoolMergeExecutorService executor = mockThreadPoolMergeExecutorService(submittedMergeTasks, isUsingMaxTargetIORate);
        when(executor.getMaxConcurrentMerges()).thenReturn(maxConcurrentMerges);

        TestStatelessStyleScheduler scheduler = new TestStatelessStyleScheduler(
            factor,
            new ShardId("index", "_na_", 0),
            IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
            executor
        );

        assertFalse("should not be throttled initially", scheduler.isIndexingThrottlingEnabled());
        for (int i = 0; i < threshold; i++) {
            submitMockMerge(scheduler);
            assertFalse("at or below threshold should not throttle", scheduler.isIndexingThrottlingEnabled());
        }
        submitMockMerge(scheduler);
        assertTrue("exceeding threshold should throttle", scheduler.isIndexingThrottlingEnabled());

        // schedule and run one merge to bring active count back to threshold → throttle off
        MergeTask task = submittedMergeTasks.remove(0);
        assertEquals(Schedule.RUN, task.schedule());
        task.run();
        assertFalse("returning to threshold should deactivate throttle", scheduler.isIndexingThrottlingEnabled());
    }

    private static void submitMockMerge(ThreadPoolMergeScheduler scheduler) {
        MergeSource mergeSource = mock(MergeSource.class);
        OneMerge oneMerge = mockSizeTrackingMerge();
        when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
        when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
        when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
        scheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
    }

    public void testMergeSourceWithFollowUpMergesRunSequentially() throws Exception {
        // test with min 2 allowed concurrent merges
        int mergeExecutorThreadCount = randomIntBetween(2, 5);
        Settings settings = Settings.builder()
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), mergeExecutorThreadCount)
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), mergeExecutorThreadCount)
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        try (TestThreadPool testThreadPool = new TestThreadPool("test", settings)) {
            ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
                .getThreadPoolMergeExecutorService(testThreadPool, settings, nodeEnvironment);
            assertThat(threadPoolMergeExecutorService.getMaxConcurrentMerges(), equalTo(mergeExecutorThreadCount));
            try (
                ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                    new ShardId("index", "_na_", 1),
                    IndexSettingsModule.newIndexSettings("index", settings),
                    threadPoolMergeExecutorService,
                    merge -> 0,
                    MergeMetrics.NOOP
                )
            ) {
                MergeSource mergeSource = mock(MergeSource.class);
                OneMerge firstMerge = mockSizeTrackingMerge();
                when(firstMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                when(firstMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                // at least one followup merge
                int followUpMergeCount = randomIntBetween(1, 9);
                OneMerge[] followUpMerges = new OneMerge[followUpMergeCount];
                for (int i = 0; i < followUpMergeCount; i++) {
                    OneMerge oneMerge = mockSizeTrackingMerge();
                    when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                    when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                    followUpMerges[i] = oneMerge;
                }
                // The scheduler pulls merges from the merge source until it has none left. Like the IndexWriter would, the merge source
                // only makes a follow-up merge available once the previous merge has finished, so that merges are produced one by one.
                AtomicInteger pulledMerges = new AtomicInteger();
                AtomicInteger finishedMerges = new AtomicInteger();
                when(mergeSource.getNextMerge()).thenAnswer(invocation -> {
                    int idx = pulledMerges.get();
                    if (idx > finishedMerges.get() || idx > followUpMergeCount) {
                        return null;
                    }
                    pulledMerges.incrementAndGet();
                    return idx == 0 ? firstMerge : followUpMerges[idx - 1];
                });
                AtomicBoolean isMergeInProgress = new AtomicBoolean();
                AtomicInteger runMergeIdx = new AtomicInteger();
                Semaphore runMergeSemaphore = new Semaphore(0);
                Semaphore nextMergeSemaphore = new Semaphore(0);
                doAnswer(invocation -> {
                    // assert only one merge can be in-progress at any point-in-time
                    assertTrue(isMergeInProgress.compareAndSet(false, true));
                    OneMerge mergeInvocation = (OneMerge) invocation.getArguments()[0];
                    assertFalse(mergeInvocation.isAborted());
                    // assert merges run in the order they are produced by the merge source
                    if (runMergeIdx.get() == 0) {
                        assertThat(mergeInvocation, is(firstMerge));
                    } else {
                        assertThat(mergeInvocation, is(followUpMerges[runMergeIdx.get() - 1]));
                    }
                    runMergeIdx.incrementAndGet();
                    // await before returning from the merge in order to really ensure that follow-up merges don't run concurrently
                    nextMergeSemaphore.release();
                    runMergeSemaphore.acquire();
                    assertTrue(isMergeInProgress.compareAndSet(true, false));
                    // only now the merge source can produce the follow-up merge
                    finishedMerges.incrementAndGet();
                    return null;
                }).when(mergeSource).merge(any(OneMerge.class));
                // trigger run merges on the merge source
                threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
                boolean done = false;
                while (done == false) {
                    // let merges run, but wait for the in-progress one to signal it is running
                    nextMergeSemaphore.acquire();
                    done = runMergeIdx.get() > followUpMergeCount;
                    runMergeSemaphore.release();
                }
                assertBusy(() -> assertTrue(threadPoolMergeExecutorService.allDone()));
            }
        }
    }

    /**
     * All the merges that are pending in the merge source must be submitted to the executor by a single invocation of
     * {@link ThreadPoolMergeScheduler#merge}, rather than lingering in the merge source (the IndexWriter's queue), where they would not
     * count towards the node merge queue, or towards the indexing throttling.
     */
    public void testAllPendingMergesAreSubmittedEagerly() throws Exception {
        final int maxThreadCount = randomIntBetween(1, 5);
        final int maxMergeCount = maxThreadCount + randomIntBetween(0, 5);
        List<MergeTask> submittedMergeTasks = new ArrayList<>();
        // the merge IO rate is irrelevant when IO throttling is disabled
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mockThreadPoolMergeExecutorService(
            submittedMergeTasks,
            new AtomicBoolean(false)
        );
        Settings mergeSchedulerSettings = Settings.builder()
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), maxThreadCount)
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), maxMergeCount)
            .put(MergeSchedulerConfig.AUTO_THROTTLE_SETTING.getKey(), false)
            .build();
        try (
            TestThreadPoolMergeScheduler threadPoolMergeScheduler = new TestThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                IndexSettingsModule.newIndexSettings("index", mergeSchedulerSettings),
                threadPoolMergeExecutorService
            )
        ) {
            // more pending merges than the max merge count, but all registered with the merge source before the scheduler is invoked
            int pendingMergeCount = maxMergeCount + randomIntBetween(1, 10);
            OneMerge[] pendingMerges = new OneMerge[pendingMergeCount + 1];
            for (int i = 0; i < pendingMergeCount; i++) {
                OneMerge oneMerge = mockSizeTrackingMerge();
                when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                pendingMerges[i] = oneMerge;
            }
            // the last element is null, i.e. the merge source has no more pending merges
            MergeSource mergeSource = mock(MergeSource.class);
            when(mergeSource.getNextMerge()).thenReturn(pendingMerges[0], Arrays.copyOfRange(pendingMerges, 1, pendingMerges.length));
            assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(false));

            threadPoolMergeScheduler.merge(
                mergeSource,
                randomValueOtherThan(MergeTrigger.CLOSING, () -> randomFrom(MergeTrigger.values()))
            );

            // every pending merge made it to the executor, in the order in which they were pulled, and the merge source was drained
            assertThat(submittedMergeTasks, hasSize(pendingMergeCount));
            for (int i = 0; i < pendingMergeCount; i++) {
                assertThat(submittedMergeTasks.get(i).getOnGoingMerge().getMerge(), is(pendingMerges[i]));
            }
            verify(mergeSource, times(pendingMergeCount + 1)).getNextMerge();
            // the merges that would otherwise be hidden in the merge source are enough to throttle indexing
            assertThat(threadPoolMergeScheduler.isIndexingThrottlingEnabled(), is(true));
        }
    }

    /**
     * The scheduler must stop pulling merges from the merge source as soon as it fails, the remaining pending merges are the
     * responsibility of the IndexWriter, which aborts them when closing. The merge that was already pulled must still be aborted,
     * because Lucene considers it as running.
     */
    public void testPullingMergesStopsAfterTragicEvent() throws Exception {
        List<MergeTask> submittedMergeTasks = new ArrayList<>();
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mockThreadPoolMergeExecutorService(
            submittedMergeTasks,
            new AtomicBoolean(false)
        );
        try (
            TestThreadPoolMergeScheduler threadPoolMergeScheduler = new TestThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
                threadPoolMergeExecutorService
            )
        ) {
            OneMerge pulledMerge = mockSizeTrackingMerge();
            when(pulledMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
            when(pulledMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
            OneMerge neverPulledMerge = mockSizeTrackingMerge();
            MergeSource mergeSource = mock(MergeSource.class);
            when(mergeSource.getNextMerge()).thenAnswer(invocation -> {
                // the scheduler fails after the first merge was pulled, but before it was submitted
                threadPoolMergeScheduler.onTragicEvent(new IOException("tragedy"));
                return pulledMerge;
            }).thenReturn(neverPulledMerge, (OneMerge) null);

            threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));

            verify(mergeSource, times(1)).getNextMerge();
            // the pulled merge is aborted instead of being submitted
            assertThat(submittedMergeTasks, hasSize(0));
            verify(pulledMerge).setAborted();
            verify(neverPulledMerge, never()).setAborted();
        }
    }

    public void testMergesRunConcurrently() throws Exception {
        // min 2 allowed concurrent merges, per scheduler
        int mergeSchedulerMaxThreadCount = randomIntBetween(2, 4);
        // the merge executor has at least 1 extra thread available
        int mergeExecutorThreadCount = mergeSchedulerMaxThreadCount + randomIntBetween(1, 3);
        Settings settings = Settings.builder()
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), mergeExecutorThreadCount)
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), mergeSchedulerMaxThreadCount)
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        var mergeMetrics = mock(MergeMetrics.class);
        nodeEnvironment = newNodeEnvironment(settings);
        try (TestThreadPool testThreadPool = new TestThreadPool("test", settings)) {
            ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
                .getThreadPoolMergeExecutorService(testThreadPool, settings, nodeEnvironment);
            assertThat(threadPoolMergeExecutorService.getMaxConcurrentMerges(), equalTo(mergeExecutorThreadCount));
            ThreadPoolExecutor threadPoolExecutor = (ThreadPoolExecutor) testThreadPool.executor(ThreadPool.Names.MERGE);
            try (
                ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                    new ShardId("index", "_na_", 1),
                    IndexSettingsModule.newIndexSettings("index", settings),
                    threadPoolMergeExecutorService,
                    merge -> 0,
                    mergeMetrics
                )
            ) {
                // at least 1 extra merge than there are concurrently allowed
                int mergeCount = mergeExecutorThreadCount + randomIntBetween(1, 10);
                Semaphore runMergeSemaphore = new Semaphore(0);
                for (int i = 0; i < mergeCount; i++) {
                    MergeSource mergeSource = mock(MergeSource.class);
                    OneMerge oneMerge = mockSizeTrackingMerge();
                    when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                    when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                    when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
                    doAnswer(invocation -> {
                        OneMerge merge = (OneMerge) invocation.getArguments()[0];
                        assertFalse(merge.isAborted());
                        // wait to be signalled before completing
                        runMergeSemaphore.acquire();
                        return null;
                    }).when(mergeSource).merge(any(OneMerge.class));
                    threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));

                    // verify queued byte metric is recorded for each merge
                    verify(mergeMetrics, times(i + 1)).incrementQueuedMergeBytes(any(), anyLong());
                }

                for (int completedMergesCount = 0; completedMergesCount < mergeCount
                    - mergeSchedulerMaxThreadCount; completedMergesCount++) {
                    int finalCompletedMergesCount = completedMergesCount;
                    assertBusy(() -> {
                        // assert that there are merges running concurrently at the max allowed concurrency rate
                        assertThat(threadPoolMergeScheduler.getRunningMergeTasks().size(), is(mergeSchedulerMaxThreadCount));
                        // with the other merges backlogged
                        assertThat(
                            threadPoolMergeScheduler.getBackloggedMergeTasks().size(),
                            is(mergeCount - mergeSchedulerMaxThreadCount - finalCompletedMergesCount)
                        );
                        // also check the same for the thread-pool executor
                        assertThat(threadPoolMergeExecutorService.getRunningMergeTasks().size(), is(mergeSchedulerMaxThreadCount));
                        // queued merge tasks do not include backlogged merges
                        assertThat(threadPoolMergeExecutorService.getMergeTasksQueueLength(), is(0));
                        // also check thread-pool stats for the same
                        // there are active thread-pool threads waiting for the backlogged merge tasks to be re-enqueued
                        int activeMergeThreads = Math.min(mergeCount - finalCompletedMergesCount, mergeExecutorThreadCount);
                        assertThat(threadPoolExecutor.getActiveCount(), is(activeMergeThreads));
                        assertThat(threadPoolExecutor.getQueue().size(), is(mergeCount - finalCompletedMergesCount - activeMergeThreads));
                    });
                    // let one merge task finish running
                    runMergeSemaphore.release();
                }
                // there are now fewer merges still running than available threads
                for (int remainingMergesCount = mergeSchedulerMaxThreadCount; remainingMergesCount >= 0; remainingMergesCount--) {
                    int finalRemainingMergesCount = remainingMergesCount;
                    assertBusy(() -> {
                        // there are fewer available merges than available threads
                        assertThat(threadPoolMergeScheduler.getRunningMergeTasks().size(), is(finalRemainingMergesCount));
                        // no more backlogged merges
                        assertThat(threadPoolMergeScheduler.getBackloggedMergeTasks().size(), is(0));
                        // also check thread-pool executor for the same
                        assertThat(threadPoolMergeExecutorService.getRunningMergeTasks().size(), is(finalRemainingMergesCount));
                        // no more backlogged merges
                        assertThat(threadPoolMergeExecutorService.getMergeTasksQueueLength(), is(0));
                        // also check thread-pool stats for the same
                        assertThat(threadPoolExecutor.getActiveCount(), is(finalRemainingMergesCount));
                        assertThat(threadPoolExecutor.getQueue().size(), is(0));
                    });
                    // let one merge task finish running
                    runMergeSemaphore.release();
                }
                assertBusy(() -> assertTrue(threadPoolMergeExecutorService.allDone()));

                // verify metrics are recorded for each merge
                verify(mergeMetrics, times(mergeCount)).moveQueuedMergeBytesToRunning(any(), anyLong());
                verify(mergeMetrics, times(mergeCount)).decrementRunningMergeBytes(any());
                verify(mergeMetrics, times(mergeCount)).markMergeMetrics(any(), anyLong(), anyLong());
            }
        }
    }

    public void testSchedulerCloseWaitsForRunningMerge() throws Exception {
        int mergeSchedulerMaxThreadCount = randomIntBetween(1, 3);
        int mergeExecutorThreadCount = randomIntBetween(1, 3);
        Settings settings = Settings.builder()
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), mergeExecutorThreadCount)
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), mergeSchedulerMaxThreadCount)
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        try (TestThreadPool testThreadPool = new TestThreadPool("test", settings)) {
            ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
                .getThreadPoolMergeExecutorService(testThreadPool, settings, nodeEnvironment);
            assertThat(threadPoolMergeExecutorService.getMaxConcurrentMerges(), equalTo(mergeExecutorThreadCount));
            try (
                ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                    new ShardId("index", "_na_", 1),
                    IndexSettingsModule.newIndexSettings("index", settings),
                    threadPoolMergeExecutorService,
                    merge -> 0,
                    MergeMetrics.NOOP
                )
            ) {
                CountDownLatch mergeDoneLatch = new CountDownLatch(1);
                CountDownLatch mergeRunningLatch = new CountDownLatch(1);
                MergeSource mergeSource = mock(MergeSource.class);
                OneMerge oneMerge = mockSizeTrackingMerge();
                when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
                doAnswer(invocation -> {
                    mergeRunningLatch.countDown();
                    OneMerge merge = (OneMerge) invocation.getArguments()[0];
                    assertFalse(merge.isAborted());
                    // wait to be signalled before completing the merge
                    mergeDoneLatch.await();
                    return null;
                }).when(mergeSource).merge(any(OneMerge.class));
                // submit the merge
                threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
                Thread t = new Thread(() -> {
                    try {
                        threadPoolMergeScheduler.close();
                    } catch (IOException e) {
                        fail(e);
                    }
                });
                // test expects that there definitely is a running merge before closing the merge scheduler
                mergeRunningLatch.await();
                // closes the merge scheduler
                t.start();
                try {
                    assertTrue(t.isAlive());
                    // ensure the merge scheduler is effectively "closed"
                    assertBusy(() -> {
                        MergeSource mergeSource2 = mock(MergeSource.class);
                        threadPoolMergeScheduler.merge(mergeSource2, randomFrom(MergeTrigger.values()));
                        // when the merge scheduler is closed it won't pull in any new merges from the merge source
                        verifyNoInteractions(mergeSource2);
                    });
                    // assert the merge still shows up as "running"
                    assertThat(threadPoolMergeScheduler.getRunningMergeTasks().keySet(), contains(oneMerge));
                    assertThat(threadPoolMergeScheduler.getBackloggedMergeTasks().size(), is(0));
                    assertTrue(t.isAlive());
                    // signal the merge to finish
                    mergeDoneLatch.countDown();
                } finally {
                    t.join();
                }
                assertBusy(() -> {
                    assertThat(threadPoolMergeScheduler.getRunningMergeTasks().size(), is(0));
                    assertThat(threadPoolMergeScheduler.getBackloggedMergeTasks().size(), is(0));
                    assertTrue(threadPoolMergeExecutorService.allDone());
                });
            }
        }
    }

    public void testAutoIOThrottleForMergeTasksWhenSchedulerDisablesIt() throws Exception {
        // merge scheduler configured with auto IO throttle disabled
        Settings settings = Settings.builder().put(MergeSchedulerConfig.AUTO_THROTTLE_SETTING.getKey(), false).build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("index", settings);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        MergePolicy.OneMergeProgress oneMergeProgress = new MergePolicy.OneMergeProgress();
        OneMerge oneMerge = mockSizeTrackingMerge();
        when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomNonNegativeLong()));
        when(oneMerge.getMergeProgress()).thenReturn(oneMergeProgress);
        MergeSource mergeSource = mock(MergeSource.class);
        when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                indexSettings,
                threadPoolMergeExecutorService,
                merge -> 0,
                MergeMetrics.NOOP
            )
        ) {
            threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
            var submittedMergeTaskCaptor = ArgumentCaptor.forClass(MergeTask.class);
            verify(threadPoolMergeExecutorService).submitMergeTask(submittedMergeTaskCaptor.capture());
            assertFalse(submittedMergeTaskCaptor.getValue().supportsIOThrottling());
        }
    }

    public void testAutoIOThrottleForMergeTasks() throws Exception {
        final Settings.Builder settingsBuilder = Settings.builder();
        // merge scheduler configured with auto IO throttle enabled
        if (randomBoolean()) {
            settingsBuilder.put(MergeSchedulerConfig.AUTO_THROTTLE_SETTING.getKey(), true);
        }
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("index", settingsBuilder.build());
        MergePolicy.OneMergeProgress oneMergeProgress = new MergePolicy.OneMergeProgress();
        OneMerge oneMerge = mockSizeTrackingMerge();
        // forced merge with a set number of segments
        when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomNonNegativeLong(), randomNonNegativeInt()));
        when(oneMerge.getMergeProgress()).thenReturn(oneMergeProgress);
        MergeSource mergeSource = mock(MergeSource.class);
        // the merge scheduler pulls merges until the merge source has none left, so the single merge is re-stubbed before each use
        when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                indexSettings,
                threadPoolMergeExecutorService,
                merge -> 0,
                MergeMetrics.NOOP
            )
        ) {
            threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
            var submittedMergeTaskCaptor = ArgumentCaptor.forClass(MergeTask.class);
            verify(threadPoolMergeExecutorService).submitMergeTask(submittedMergeTaskCaptor.capture());
            // forced merge tasks should not be IO throttled
            assertFalse(submittedMergeTaskCaptor.getValue().supportsIOThrottling());
        }
        // NOT a forced merge
        when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomNonNegativeLong(), -1));
        when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
        threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                indexSettings,
                threadPoolMergeExecutorService,
                merge -> 0,
                MergeMetrics.NOOP
            )
        ) {
            // merge submitted upon closing
            threadPoolMergeScheduler.merge(mergeSource, MergeTrigger.CLOSING);
            var submittedMergeTaskCaptor = ArgumentCaptor.forClass(MergeTask.class);
            verify(threadPoolMergeExecutorService).submitMergeTask(submittedMergeTaskCaptor.capture());
            // merge tasks submitted when closing should not be IO throttled
            assertFalse(submittedMergeTaskCaptor.getValue().supportsIOThrottling());
        }
        // otherwise, merge tasks should be auto IO throttled
        when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
        threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                indexSettings,
                threadPoolMergeExecutorService,
                merge -> 0,
                MergeMetrics.NOOP
            )
        ) {
            // merge submitted upon closing
            threadPoolMergeScheduler.merge(
                mergeSource,
                randomValueOtherThan(MergeTrigger.CLOSING, () -> randomFrom(MergeTrigger.values()))
            );
            var submittedMergeTaskCaptor = ArgumentCaptor.forClass(MergeTask.class);
            verify(threadPoolMergeExecutorService).submitMergeTask(submittedMergeTaskCaptor.capture());
            // merge tasks should be auto IO throttled
            assertTrue(submittedMergeTaskCaptor.getValue().supportsIOThrottling());
        }
    }

    public void testMergeSchedulerAbortsMergeWhenShouldSkipMergeIsTrue() throws IOException {
        DeterministicTaskQueue threadPoolTaskQueue = new DeterministicTaskQueue();
        Settings settings = Settings.builder()
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
            .getThreadPoolMergeExecutorService(threadPoolTaskQueue.getThreadPool(), settings, nodeEnvironment);
        var mergeMetrics = mock(MergeMetrics.class);
        try (
            // build a scheduler that always returns true for shouldSkipMerge
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
                threadPoolMergeExecutorService,
                merge -> 0,
                mergeMetrics
            ) {
                @Override
                protected boolean shouldSkipMerge() {
                    return true;
                }
            }
        ) {
            int mergeCount = randomIntBetween(2, 10);
            for (int i = 0; i < mergeCount; i++) {
                MergeSource mergeSource = mock(MergeSource.class);
                OneMerge oneMerge = mockSizeTrackingMerge();
                when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);

                // create the merge task
                MergeTask mergeTask = threadPoolMergeScheduler.newMergeTask(mergeSource, oneMerge, randomFrom(MergeTrigger.values()));

                // verify that calling schedule on the merge task indicates the merge should be aborted
                Schedule schedule = threadPoolMergeScheduler.schedule(mergeTask);
                assertThat(schedule, is(Schedule.ABORT));

                // run the merge through the scheduler
                threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));

                // verify queued merge byte metrics are still recorded for each merge
                verify(mergeMetrics, times(i + 1)).incrementQueuedMergeBytes(any(), anyLong());
            }

            // run all merges; they should all be aborted
            threadPoolTaskQueue.runAllTasks();

            // verify queued bytes metrics are moved to running and decremented
            verify(mergeMetrics, times(mergeCount)).moveQueuedMergeBytesToRunning(any(), anyLong());
            verify(mergeMetrics, times(mergeCount)).decrementRunningMergeBytes(any());

            // verify we did not mark the merges as merged
            verify(mergeMetrics, times(0)).markMergeMetrics(any(), anyLong(), anyLong());
        }
    }

    public void testFailedMergeIsCountedAsFailure() throws IOException {
        DeterministicTaskQueue threadPoolTaskQueue = new DeterministicTaskQueue();
        Settings settings = Settings.builder()
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
            .getThreadPoolMergeExecutorService(threadPoolTaskQueue.getThreadPool(), settings, nodeEnvironment);
        IndexMode indexMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB, IndexMode.LOOKUP);
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings(
            "index",
            Settings.builder().put(IndexSettings.MODE.getKey(), indexMode).build()
        );
        var mergeMetrics = mock(MergeMetrics.class);
        // the engines' schedulers swallow the exception in handleMergeException and return; the base scheduler rethrows it
        boolean rethrowMergeException = randomBoolean();
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                indexSettings,
                threadPoolMergeExecutorService,
                merge -> 0,
                mergeMetrics
            ) {
                @Override
                protected void handleMergeException(Throwable t) {
                    if (rethrowMergeException) {
                        super.handleMergeException(t);
                    }
                }
            }
        ) {
            MergeSource mergeSource = mock(MergeSource.class);
            OneMerge oneMerge = mockSizeTrackingMerge();
            when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
            when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
            when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
            Throwable error = randomFrom(new IOException("boom"), new IllegalStateException("boom"));
            doAnswer(invocation -> {
                when(oneMerge.isAborted()).thenReturn(true);
                throw error;
            }).when(mergeSource).merge(any(OneMerge.class));
            threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
            if (rethrowMergeException) {
                assertSame(error, expectThrows(MergePolicy.MergeException.class, threadPoolTaskQueue::runAllTasks).getCause());
            } else {
                threadPoolTaskQueue.runAllTasks();
            }

            // a real exception goes to onFailure; setting the merge aborted too must not also trigger onAborted
            verify(mergeMetrics, times(1)).onFailure(eq(indexMode), same(error));
            verify(mergeMetrics, times(0)).onAborted(any());
            verify(mergeMetrics, times(0)).markMergeMetrics(any(), anyLong(), anyLong());
        }
    }

    public void testAbortedMergeIsCountedAsAbort() throws IOException {
        DeterministicTaskQueue threadPoolTaskQueue = new DeterministicTaskQueue();
        Settings settings = Settings.builder()
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = ThreadPoolMergeExecutorServiceTests
            .getThreadPoolMergeExecutorService(threadPoolTaskQueue.getThreadPool(), settings, nodeEnvironment);
        IndexMode indexMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB, IndexMode.LOOKUP);
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings(
            "index",
            Settings.builder().put(IndexSettings.MODE.getKey(), indexMode).build()
        );
        var mergeMetrics = mock(MergeMetrics.class);
        try (
            ThreadPoolMergeScheduler threadPoolMergeScheduler = new ThreadPoolMergeScheduler(
                new ShardId("index", "_na_", 1),
                indexSettings,
                threadPoolMergeExecutorService,
                merge -> 0,
                mergeMetrics
            )
        ) {
            MergeSource mergeSource = mock(MergeSource.class);
            OneMerge oneMerge = mockSizeTrackingMerge();
            when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
            when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
            when(mergeSource.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
            // IndexWriter swallows the MergeAbortedException and returns normally with isAborted() set
            doAnswer(invocation -> {
                when(oneMerge.isAborted()).thenReturn(true);
                return null;
            }).when(mergeSource).merge(any(OneMerge.class));
            threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
            threadPoolTaskQueue.runAllTasks();

            // an abort goes to onAborted, not onFailure
            verify(mergeMetrics, times(1)).onAborted(eq(indexMode));
            verify(mergeMetrics, times(0)).onFailure(any(), any());
            verify(mergeMetrics, times(0)).markMergeMetrics(any(), anyLong(), anyLong());
        }
    }

    /**
     * The tests never commit a merge, so {@link SizeTrackingOneMerge#mergeFinished} is never invoked to record the merged segment size.
     * Stub it directly, as the scheduler asserts that a size is present.
     */
    private static SizeTrackingOneMerge mockSizeTrackingMerge() {
        SizeTrackingOneMerge merge = mock(SizeTrackingOneMerge.class);
        when(merge.mergedSegmentSizeInBytes()).thenReturn(OptionalLong.of(randomNonNegativeLong()));
        return merge;
    }

    private static MergeInfo getNewMergeInfo(long estimatedMergeBytes) {
        return getNewMergeInfo(estimatedMergeBytes, randomFrom(-1, randomNonNegativeInt()));
    }

    private static MergeInfo getNewMergeInfo(long estimatedMergeBytes, int maxNumSegments) {
        return new MergeInfo(randomNonNegativeInt(), estimatedMergeBytes, randomBoolean(), maxNumSegments);
    }

    static class TestThreadPoolMergeScheduler extends ThreadPoolMergeScheduler {
        AtomicBoolean isIndexingThrottlingEnabled = new AtomicBoolean(false);

        TestThreadPoolMergeScheduler(
            ShardId shardId,
            IndexSettings indexSettings,
            ThreadPoolMergeExecutorService threadPoolMergeExecutorService
        ) {
            super(shardId, indexSettings, threadPoolMergeExecutorService, merge -> 0, MergeMetrics.NOOP);
        }

        @Override
        protected void enableIndexingThrottling(int numRunningMerges, int numQueuedMerges, int configuredMaxMergeCount) {
            isIndexingThrottlingEnabled.set(true);
        }

        @Override
        protected void disableIndexingThrottling(int numRunningMerges, int numQueuedMerges, int configuredMaxMergeCount) {
            isIndexingThrottlingEnabled.set(false);
        }

        boolean isIndexingThrottlingEnabled() {
            return isIndexingThrottlingEnabled.get();
        }
    }

    /**
     * A test scheduler with stateless-like behaviour: no auto IO throttle and a custom merge count threshold derived from
     * {@code factor * executor.getMaxConcurrentMerges()}. The unlimited thread count ensures that all scheduled merge tasks
     * are immediately set to RUN (not backlogged), matching the stateless production configuration.
     */
    static class TestStatelessStyleScheduler extends TestThreadPoolMergeScheduler {
        private final int factor;

        TestStatelessStyleScheduler(int factor, ShardId shardId, IndexSettings indexSettings, ThreadPoolMergeExecutorService executor) {
            super(shardId, indexSettings, executor);
            this.factor = factor;
        }

        @Override
        protected boolean isAutoThrottle() {
            return false;
        }

        @Override
        protected int getMaxMergeCount() {
            return factor * getThreadPoolMergeExecutorService().getMaxConcurrentMerges();
        }

        @Override
        protected int getMaxThreadCount() {
            return Integer.MAX_VALUE;
        }
    }

    static ThreadPoolMergeExecutorService mockThreadPoolMergeExecutorService(
        List<MergeTask> submittedMergeTasks,
        AtomicBoolean isUsingMaxTargetIORate
    ) {
        ThreadPoolMergeExecutorService threadPoolMergeExecutorService = mock(ThreadPoolMergeExecutorService.class);
        doAnswer(invocation -> {
            MergeTask mergeTask = (MergeTask) invocation.getArguments()[0];
            submittedMergeTasks.add(mergeTask);
            return null;
        }).when(threadPoolMergeExecutorService).submitMergeTask(any(MergeTask.class));
        doAnswer(invocation -> {
            MergeTask mergeTask = (MergeTask) invocation.getArguments()[0];
            submittedMergeTasks.add(mergeTask);
            return null;
        }).when(threadPoolMergeExecutorService).reEnqueueBackloggedMergeTask(any(MergeTask.class));
        doAnswer(invocation -> isUsingMaxTargetIORate.get()).when(threadPoolMergeExecutorService).usingMaxTargetIORateBytesPerSec();
        return threadPoolMergeExecutorService;
    }
}
