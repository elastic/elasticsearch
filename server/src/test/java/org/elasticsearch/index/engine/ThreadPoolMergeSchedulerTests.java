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
import org.elasticsearch.index.merge.OnGoingMerge;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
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
                // at least one followup merge + null (i.e. no more followups)
                int followUpMergeCount = randomIntBetween(2, 10);
                OneMerge[] followUpMerges = new OneMerge[followUpMergeCount];
                followUpMerges[followUpMergeCount - 1] = null;
                for (int i = 0; i < followUpMergeCount - 1; i++) {
                    OneMerge oneMerge = mockSizeTrackingMerge();
                    when(oneMerge.getStoreMergeInfo()).thenReturn(getNewMergeInfo(randomLongBetween(1L, 10L)));
                    when(oneMerge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
                    followUpMerges[i] = oneMerge;
                }
                // the merge source with follow-up merges
                when(mergeSource.getNextMerge()).thenReturn(firstMerge, followUpMerges);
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
                    return null;
                }).when(mergeSource).merge(any(OneMerge.class));
                // trigger run merges on the merge source
                threadPoolMergeScheduler.merge(mergeSource, randomFrom(MergeTrigger.values()));
                boolean done = false;
                while (done == false) {
                    // let merges run, but wait for the in-progress one to signal it is running
                    nextMergeSemaphore.acquire();
                    done = runMergeIdx.get() >= followUpMergeCount;
                    runMergeSemaphore.release();
                }
                assertBusy(() -> assertTrue(threadPoolMergeExecutorService.allDone()));
            }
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
        when(mergeSource.getNextMerge()).thenReturn(oneMerge);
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
        when(mergeSource.getNextMerge()).thenReturn(oneMerge);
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

    public void testAbortPendingMerges_abortsBackloggedMergesButNotRunningOnes() throws Exception {
        final int maxThreadCount = randomIntBetween(1, 3);
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var scheduler = newScheduler(
            executor,
            Settings.builder()
                .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), maxThreadCount)
                .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), maxThreadCount + 10)
                .build(),
            MergeMetrics.NOOP
        );

        final List<TestMerge> running = new ArrayList<>();
        final List<TestMerge> backlogged = new ArrayList<>();
        final int backloggedCount = randomIntBetween(1, 5);
        for (int i = 0; i < maxThreadCount + backloggedCount; i++) {
            final var merge = new TestMerge();
            final var schedule = scheduler.schedule(scheduler.newMergeTask(merge.source, merge.oneMerge, MergeTrigger.SEGMENT_FLUSH));
            if (i < maxThreadCount) {
                assertThat(schedule, is(Schedule.RUN));
                running.add(merge);
            } else {
                assertThat(schedule, is(Schedule.BACKLOG));
                backlogged.add(merge);
            }
        }
        assertThat(scheduler.getBackloggedMergeTasks().size(), equalTo(backloggedCount));

        scheduler.abortPendingMerges();

        assertThat(scheduler.getBackloggedMergeTasks().size(), equalTo(0));
        for (var merge : backlogged) {
            // aborting a merge task runs the merge, which returns right away as it is aborted, so that the IndexWriter can finish with it
            verify(merge.oneMerge).setAborted();
            verify(merge.source, times(1)).merge(merge.oneMerge);
        }
        for (var merge : running) {
            verify(merge.oneMerge, never()).setAborted();
            verify(merge.source, never()).merge(any());
        }
        assertThat(scheduler.getRunningMergeTasks().size(), equalTo(maxThreadCount));
    }

    public void testAbortPendingMerges_abortsQueuedMergesAndReportsEachToListenersOnce() throws Exception {
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var events = new ConcurrentHashMap<String, List<String>>();
        executor.registerMergeEventListener(new RecordingListener(events));
        final var scheduler = newScheduler(executor, Settings.EMPTY, MergeMetrics.NOOP);

        // the task queue does not run anything, as if all merge threads were busy
        final List<TestMerge> merges = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(1, 10); i++) {
            final var merge = new TestMerge();
            merges.add(merge);
            scheduler.merge(merge.source, randomFrom(MergeTrigger.values()));
        }
        assertThat(executor.getMergeTasksQueueLength(), equalTo(merges.size()));
        assertThat(events.size(), equalTo(merges.size()));
        events.values().forEach(e -> assertThat(e, equalTo(List.of("queued"))));

        scheduler.abortPendingMerges();

        assertThat(executor.getMergeTasksQueueLength(), equalTo(0));
        for (var merge : merges) {
            verify(merge.oneMerge).setAborted();
            verify(merge.source, times(1)).merge(merge.oneMerge);
        }
        assertThat(events.size(), equalTo(merges.size()));
        events.values().forEach(e -> assertThat(e, equalTo(List.of("queued", "aborted"))));
    }

    public void testAbortPendingMerges_causesSubsequentMergeToPullNothing() throws Exception {
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var scheduler = newScheduler(executor, Settings.EMPTY, MergeMetrics.NOOP);

        scheduler.abortPendingMerges();

        final var merge = new TestMerge();
        scheduler.merge(merge.source, MergeTrigger.SEGMENT_FLUSH);

        verify(merge.source, never()).getNextMerge();
        assertThat(executor.getMergeTasksQueueLength(), equalTo(0));
    }

    public void testAbortPendingMerges_causesSubsequentScheduleToAbort() throws Exception {
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var scheduler = newScheduler(executor, Settings.EMPTY, MergeMetrics.NOOP);

        scheduler.abortPendingMerges();

        final var merge = new TestMerge();
        assertThat(
            scheduler.schedule(scheduler.newMergeTask(merge.source, merge.oneMerge, MergeTrigger.SEGMENT_FLUSH)),
            is(Schedule.ABORT)
        );

        assertThat(scheduler.getRunningMergeTasks().size(), equalTo(0));
        assertThat(scheduler.getBackloggedMergeTasks().size(), equalTo(0));
    }

    public void testAbortPendingMerges_abortsMergeBeingQueuedConcurrently() throws Exception {
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var scheduler = newScheduler(executor, Settings.EMPTY, MergeMetrics.NOOP);
        final var abortWhenQueued = new AtomicBoolean(true);
        // the merge event listener is notified while the merge is being queued, before it is in the queue
        executor.registerMergeEventListener(new MergeEventListener() {
            @Override
            public void onMergeQueued(OnGoingMerge merge, long estimateMergeMemoryBytes) {
                if (abortWhenQueued.getAndSet(false)) {
                    scheduler.abortPendingMerges();
                }
            }

            @Override
            public void onMergeStarted(OnGoingMerge merge) {}

            @Override
            public void onMergeCompleted(OnGoingMerge merge) {}

            @Override
            public void onMergeAborted(OnGoingMerge merge) {}
        });

        final var merge = new TestMerge();
        scheduler.merge(merge.source, MergeTrigger.SEGMENT_FLUSH);

        assertFalse(abortWhenQueued.get());
        assertThat(executor.getMergeTasksQueueLength(), equalTo(0));
        verify(merge.oneMerge).setAborted();
        verify(merge.source, times(1)).merge(merge.oneMerge);
    }

    public void testAbortPendingMerges_leavesMetricsAndMergeCountBalanced() throws Exception {
        final var queuedMerges = new AtomicInteger();
        final var runningMerges = new AtomicInteger();
        final var mergeMetrics = mock(MergeMetrics.class);
        doAnswer(invocation -> {
            queuedMerges.incrementAndGet();
            return null;
        }).when(mergeMetrics).incrementQueuedMergeBytes(any(), anyLong());
        doAnswer(invocation -> {
            assertThat("queued merges", queuedMerges.decrementAndGet(), greaterThanOrEqualTo(0));
            runningMerges.incrementAndGet();
            return null;
        }).when(mergeMetrics).moveQueuedMergeBytesToRunning(any(), anyLong());
        doAnswer(invocation -> {
            assertThat("running merges", runningMerges.decrementAndGet(), greaterThanOrEqualTo(0));
            return null;
        }).when(mergeMetrics).decrementRunningMergeBytes(any());

        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var queuedOrRunning = new AtomicInteger();
        final var scheduler = new CountingScheduler(
            executor,
            IndexSettingsModule.newIndexSettings("index", Settings.EMPTY),
            mergeMetrics,
            queuedOrRunning
        );

        // merges that are aborted while they are queued
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            scheduler.merge(new TestMerge().source, randomFrom(MergeTrigger.values()));
        }
        assertThat(queuedMerges.get(), greaterThanOrEqualTo(1));
        scheduler.abortPendingMerges();

        // merges that are aborted as they are submitted
        for (int i = 0; i < randomIntBetween(1, 5); i++) {
            // a merge that was pulled from Lucene before the scheduler was told to abort, and is only submitted now
            final var merge = new TestMerge();
            scheduler.submitNewMergeTask(
                new ThreadPoolMergeScheduler.PendingMerge(merge.source, merge.oneMerge, MergeTrigger.SEGMENT_FLUSH)
            );
        }

        assertThat(executor.getMergeTasksQueueLength(), equalTo(0));
        assertThat(queuedMerges.get(), equalTo(0));
        assertThat(runningMerges.get(), equalTo(0));
        assertThat(queuedOrRunning.get(), equalTo(0));
    }

    /// Aborting a merge updates the indexing throttling, which for the engine's merge scheduler takes the scheduler's monitor after the
    /// throttling lock. So the scheduler must not hold its monitor while aborting, or the lock order would be inverted.
    public void testAbortPendingMerges_doesNotHoldSchedulerMonitorWhileAborting() throws Exception {
        final List<Boolean> abortedHoldingMonitor = Collections.synchronizedList(new ArrayList<>());
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var scheduler = new ThreadPoolMergeScheduler(
            new ShardId("index", "_na_", 1),
            IndexSettingsModule.newIndexSettings(
                "index",
                Settings.builder()
                    .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), 1)
                    .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), 11)
                    .build()
            ),
            executor,
            merge -> 0,
            MergeMetrics.NOOP
        ) {
            @Override
            protected void mergeExecutedOrAborted(OnGoingMerge merge) {
                abortedHoldingMonitor.add(Thread.holdsLock(this));
            }

            @Override
            protected void enableIndexingThrottling(int numRunningMerges, int numQueuedMerges, int configuredMaxMergeCount) {
                abortedHoldingMonitor.add(Thread.holdsLock(this));
            }

            @Override
            protected void disableIndexingThrottling(int numRunningMerges, int numQueuedMerges, int configuredMaxMergeCount) {
                abortedHoldingMonitor.add(Thread.holdsLock(this));
            }
        };
        executor.registerMergeEventListener(new MergeEventListener() {
            @Override
            public void onMergeQueued(OnGoingMerge merge, long estimateMergeMemoryBytes) {}

            @Override
            public void onMergeStarted(OnGoingMerge merge) {}

            @Override
            public void onMergeCompleted(OnGoingMerge merge) {}

            @Override
            public void onMergeAborted(OnGoingMerge merge) {
                abortedHoldingMonitor.add(Thread.holdsLock(scheduler));
            }
        });

        // one running merge, and backlogged merges
        final var running = new TestMerge();
        assertThat(
            scheduler.schedule(scheduler.newMergeTask(running.source, running.oneMerge, MergeTrigger.SEGMENT_FLUSH)),
            is(Schedule.RUN)
        );
        for (int i = 0; i < randomIntBetween(1, 3); i++) {
            final var merge = new TestMerge();
            assertThat(
                scheduler.schedule(scheduler.newMergeTask(merge.source, merge.oneMerge, MergeTrigger.SEGMENT_FLUSH)),
                is(Schedule.BACKLOG)
            );
        }
        // and merges queued in the executor
        for (int i = 0; i < randomIntBetween(1, 3); i++) {
            scheduler.merge(new TestMerge().source, MergeTrigger.SEGMENT_FLUSH);
        }
        abortedHoldingMonitor.clear();

        scheduler.abortPendingMerges();

        assertThat(abortedHoldingMonitor.isEmpty(), is(false));
        assertThat("the monitor of the scheduler was held while merges were aborted", abortedHoldingMonitor.contains(true), is(false));
    }

    public void testAbortPendingMerges_leavesNoExecutionsBehindInThreadPool() throws Exception {
        final Settings settings = Settings.builder()
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 4)
            // a single merge of the scheduler runs at a time, so the others are backlogged
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), 1)
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), 100)
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        try (TestThreadPool threadPool = new TestThreadPool(getTestName(), settings)) {
            final var executor = ThreadPoolMergeExecutorServiceTests.getThreadPoolMergeExecutorService(
                threadPool,
                settings,
                nodeEnvironment
            );
            final var threadPoolExecutor = (ThreadPoolExecutor) threadPool.executor(ThreadPool.Names.MERGE);
            final var scheduler = newScheduler(executor, settings, MergeMetrics.NOOP);

            // one merge runs, and blocks
            final var running = new TestMerge();
            final var runningMergeStarted = new CountDownLatch(1);
            final var releaseRunningMerge = new CountDownLatch(1);
            doAnswer(invocation -> {
                runningMergeStarted.countDown();
                safeAwait(releaseRunningMerge);
                return null;
            }).when(running.source).merge(any());
            scheduler.merge(running.source, MergeTrigger.SEGMENT_FLUSH);
            safeAwait(runningMergeStarted);

            // the other merges are backlogged by the scheduler, while the thread pool keeps an execution waiting for each of them
            final List<TestMerge> backlogged = new ArrayList<>();
            for (int i = 0; i < randomIntBetween(1, 2); i++) {
                final var merge = new TestMerge();
                backlogged.add(merge);
                scheduler.merge(merge.source, MergeTrigger.SEGMENT_FLUSH);
            }
            assertBusy(() -> assertThat(scheduler.getBackloggedMergeTasks().size(), equalTo(backlogged.size())));

            scheduler.abortPendingMerges();

            for (var merge : backlogged) {
                verify(merge.oneMerge).setAborted();
            }
            // only the running merge is left in the thread pool
            assertBusy(() -> {
                assertThat(threadPoolExecutor.getActiveCount(), equalTo(1));
                assertThat(threadPoolExecutor.getQueue().size(), equalTo(0));
            });
            releaseRunningMerge.countDown();
            assertBusy(() -> {
                assertThat(threadPoolExecutor.getActiveCount(), equalTo(0));
                assertTrue(executor.allDone());
            });
        }
    }

    public void testOnTragicEvent_leavesNoExecutionsBehindInThreadPool() throws Exception {
        final Settings settings = Settings.builder()
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 4)
            // a single merge of the scheduler runs at a time, so the others are backlogged
            .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), 1)
            .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), 100)
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        nodeEnvironment = newNodeEnvironment(settings);
        try (TestThreadPool threadPool = new TestThreadPool(getTestName(), settings)) {
            final var executor = ThreadPoolMergeExecutorServiceTests.getThreadPoolMergeExecutorService(
                threadPool,
                settings,
                nodeEnvironment
            );
            final var threadPoolExecutor = (ThreadPoolExecutor) threadPool.executor(ThreadPool.Names.MERGE);
            final var scheduler = newScheduler(executor, settings, MergeMetrics.NOOP);

            // one merge runs, and blocks
            final var running = new TestMerge();
            final var runningMergeStarted = new CountDownLatch(1);
            final var releaseRunningMerge = new CountDownLatch(1);
            doAnswer(invocation -> {
                runningMergeStarted.countDown();
                safeAwait(releaseRunningMerge);
                return null;
            }).when(running.source).merge(any());
            scheduler.merge(running.source, MergeTrigger.SEGMENT_FLUSH);
            safeAwait(runningMergeStarted);

            // the other merges are backlogged by the scheduler, while the thread pool keeps an execution waiting for each of them
            final List<TestMerge> backlogged = new ArrayList<>();
            for (int i = 0; i < randomIntBetween(1, 2); i++) {
                final var merge = new TestMerge();
                backlogged.add(merge);
                scheduler.merge(merge.source, MergeTrigger.SEGMENT_FLUSH);
            }
            assertBusy(() -> assertThat(scheduler.getBackloggedMergeTasks().size(), equalTo(backlogged.size())));

            scheduler.onTragicEvent(new IOException("simulated merge failure"));

            for (var merge : backlogged) {
                verify(merge.oneMerge).setAborted();
            }
            // only the running merge is left in the thread pool
            assertBusy(() -> {
                assertThat(threadPoolExecutor.getActiveCount(), equalTo(1));
                assertThat(threadPoolExecutor.getQueue().size(), equalTo(0));
            });
            releaseRunningMerge.countDown();
            assertBusy(() -> {
                assertThat(threadPoolExecutor.getActiveCount(), equalTo(0));
                assertTrue(executor.allDone());
            });
        }
    }

    /// A merge of the shard can fail while pending merges are being aborted. The failure is a tragic event, which first aborts the merges
    /// that the scheduler still has, and then closes the IndexWriter. Closing waits for every merge that was pulled from the IndexWriter
    /// to be done. The IndexWriter can be closed by the thread that aborts pending merges, if it aborts a merge after the tragic event.
    /// That thread must then not hold merges that are not done, or closing waits for them forever.
    public void testAbortPendingMerges_holdsNoOtherMergesWhenTragicEventClosesWriter() throws Exception {
        final var taskQueue = new DeterministicTaskQueue();
        final var executor = newExecutor(taskQueue);
        final var scheduler = newScheduler(
            executor,
            Settings.builder()
                .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), 1)
                .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), 100)
                .build(),
            MergeMetrics.NOOP
        );

        final var running = new TestMerge();
        assertThat(
            scheduler.schedule(scheduler.newMergeTask(running.source, running.oneMerge, MergeTrigger.SEGMENT_FLUSH)),
            is(Schedule.RUN)
        );
        // the pending merges are either backlogged, as one merge already runs, or queued in the executor, as the task queue does not
        // run anything
        final boolean backlogged = randomBoolean();
        final List<TestMerge> pending = new ArrayList<>();
        for (int i = 0; i < randomIntBetween(2, 4); i++) {
            final var merge = new TestMerge();
            if (backlogged) {
                assertThat(
                    scheduler.schedule(scheduler.newMergeTask(merge.source, merge.oneMerge, MergeTrigger.SEGMENT_FLUSH)),
                    is(Schedule.BACKLOG)
                );
            } else {
                scheduler.merge(merge.source, MergeTrigger.SEGMENT_FLUSH);
            }
            pending.add(merge);
        }

        final List<OneMerge> done = Collections.synchronizedList(new ArrayList<>());
        final var tragicEventHappened = new AtomicBoolean();
        final var notDoneWhenWriterCloses = new AtomicReference<List<OneMerge>>();
        for (var merge : pending) {
            doAnswer(invocation -> {
                if (tragicEventHappened.compareAndSet(false, true)) {
                    // the running merge fails on its own thread, just before this merge is aborted
                    final var mergeThread = new Thread(() -> scheduler.onTragicEvent(new IOException("simulated merge failure")));
                    mergeThread.start();
                    mergeThread.join();
                    // this abort sees the tragic event, and closes the IndexWriter, which waits for the other pending merges
                    notDoneWhenWriterCloses.set(
                        pending.stream().map(m -> m.oneMerge).filter(m -> m != merge.oneMerge && done.contains(m) == false).toList()
                    );
                }
                done.add(merge.oneMerge);
                return null;
            }).when(merge.source).merge(merge.oneMerge);
        }

        scheduler.abortPendingMerges();

        assertTrue(tragicEventHappened.get());
        assertThat("merges that closing the IndexWriter would wait for forever", notDoneWhenWriterCloses.get(), empty());
        assertThat(done.size(), equalTo(pending.size()));
    }

    private ThreadPoolMergeExecutorService newExecutor(DeterministicTaskQueue taskQueue) {
        final Settings settings = Settings.builder()
            // disable fs available disk space feature for this test
            .put(ThreadPoolMergeExecutorService.INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING.getKey(), "0s")
            .build();
        try {
            nodeEnvironment = newNodeEnvironment(settings);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return ThreadPoolMergeExecutorServiceTests.getThreadPoolMergeExecutorService(taskQueue.getThreadPool(), settings, nodeEnvironment);
    }

    private static ThreadPoolMergeScheduler newScheduler(
        ThreadPoolMergeExecutorService executor,
        Settings settings,
        MergeMetrics mergeMetrics
    ) {
        return new ThreadPoolMergeScheduler(
            new ShardId("index", "_na_", 1),
            IndexSettingsModule.newIndexSettings("index", settings),
            executor,
            merge -> 0,
            mergeMetrics
        );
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

    /// A merge, and the merge source that it comes from.
    private static final class TestMerge {
        final MergeSource source = mock(MergeSource.class);
        final OneMerge oneMerge;

        TestMerge() {
            // the scheduler asserts that a merged segment size is recorded, which the tests, that never commit a merge, do not do
            final var merge = mock(SizeTrackingOneMerge.class);
            when(merge.mergedSegmentSizeInBytes()).thenReturn(OptionalLong.of(randomNonNegativeLong()));
            when(merge.getStoreMergeInfo()).thenReturn(new MergeInfo(randomNonNegativeInt(), randomLongBetween(1L, 10L), false, -1));
            when(merge.getMergeProgress()).thenReturn(new MergePolicy.OneMergeProgress());
            this.oneMerge = merge;
            try {
                when(source.getNextMerge()).thenReturn(oneMerge, (OneMerge) null);
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }
    }

    /// Records the events that it receives for each merge.
    private static final class RecordingListener implements MergeEventListener {
        private final Map<String, List<String>> events;

        RecordingListener(Map<String, List<String>> events) {
            this.events = events;
        }

        private void record(OnGoingMerge merge, String event) {
            events.computeIfAbsent(merge.getId(), id -> Collections.synchronizedList(new ArrayList<>())).add(event);
        }

        @Override
        public void onMergeQueued(OnGoingMerge merge, long estimateMergeMemoryBytes) {
            record(merge, "queued");
        }

        @Override
        public void onMergeStarted(OnGoingMerge merge) {
            record(merge, "started");
        }

        @Override
        public void onMergeCompleted(OnGoingMerge merge) {
            record(merge, "completed");
        }

        @Override
        public void onMergeAborted(OnGoingMerge merge) {
            record(merge, "aborted");
        }
    }

    /// A scheduler that, like the stateless engine's, counts the merges that are queued or running.
    private static final class CountingScheduler extends ThreadPoolMergeScheduler {
        private final AtomicInteger queuedOrRunning;

        CountingScheduler(
            ThreadPoolMergeExecutorService executor,
            IndexSettings indexSettings,
            MergeMetrics mergeMetrics,
            AtomicInteger queuedOrRunning
        ) {
            super(new ShardId("index", "_na_", 1), indexSettings, executor, merge -> 0, mergeMetrics);
            this.queuedOrRunning = queuedOrRunning;
        }

        @Override
        protected void mergeQueued(OnGoingMerge merge) {
            queuedOrRunning.incrementAndGet();
        }

        @Override
        protected void mergeExecutedOrAborted(OnGoingMerge merge) {
            assertThat("queued or running merges", queuedOrRunning.decrementAndGet(), greaterThanOrEqualTo(0));
        }
    }
}
