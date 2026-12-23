/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.telemetry.RecordingMeterRegistry.measures;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.sameInstance;

public class MergeBlobRegionPrefetchRunnerTests extends ESTestCase {

    private static final String METRIC_PREFIX = "es.throttled_task_runner.merge_blob_region_prefetch.tasks.";

    private DeterministicTaskQueue taskQueue;
    private RecordingMeterRegistry meterRegistry;
    private int cap;
    private MergeBlobRegionPrefetchRunner runner;

    @Before
    public void createRunner() {
        taskQueue = new DeterministicTaskQueue();
        meterRegistry = new RecordingMeterRegistry();
        cap = between(1, 5);
        runner = new MergeBlobRegionPrefetchRunner(
            taskQueue.getThreadPool().executor(StatelessThreadPools.PREWARM_THREAD_POOL),
            cap,
            taskQueue.getThreadPool(),
            meterRegistry
        );
    }

    /// At most `cap` region fetches run at a time, each completed fetch starts exactly one held back fetch, the next one in enqueue
    /// order, and every caller listener gets the result of its own region fetch.
    ///
    /// The task queue runs tasks in random order, but the runner picks the next region in FIFO order when it submits it, and every
    /// submitted task runs in [DeterministicTaskQueue#runAllRunnableTasks], so the set of started regions is deterministic.
    public void testHoldsBackRegionsBeyondCap() throws Exception {
        final int numberOfRegions = cap + between(1, 5);
        // the listener given to each started region fetch, by region index, left uncompleted so the test decides when each fetch ends
        final Map<Integer, ActionListener<Void>> startedFetches = new HashMap<>();
        final List<PlainActionFuture<Void>> callerListeners = new ArrayList<>();
        for (int i = 0; i < numberOfRegions; i++) {
            final int region = i;
            callerListeners.add(enqueue(listener -> assertNull(startedFetches.put(region, listener))));
        }
        taskQueue.runAllRunnableTasks();
        assertThat(startedFetches.keySet(), equalTo(regions(0, cap)));
        assertTrue(callerListeners.stream().noneMatch(PlainActionFuture::isDone));
        assertMetrics(numberOfRegions - cap, cap, cap);

        // the failure each completed region was failed with, or null if it succeeded
        final Map<Integer, RuntimeException> completed = new HashMap<>();
        while (completed.size() < numberOfRegions) {
            final int region = randomValueOtherThanMany(completed::containsKey, () -> randomFrom(startedFetches.keySet()));
            final RuntimeException failure = randomBoolean() ? null : new RuntimeException(randomAlphaOfLength(10));
            completed.put(region, failure);
            final int startedBefore = startedFetches.size();
            if (failure == null) {
                startedFetches.get(region).onResponse(null);
            } else {
                startedFetches.get(region).onFailure(failure);
            }
            taskQueue.runAllRunnableTasks();

            assertCallerListenerCompleted(callerListeners.get(region), failure);
            assertThat(startedFetches.keySet(), equalTo(regions(0, Math.min(numberOfRegions, completed.size() + cap))));
            assertMetrics(
                numberOfRegions - startedFetches.size(),
                startedFetches.size() - completed.size(),
                startedFetches.size() - startedBefore
            );
        }
        for (int region = 0; region < numberOfRegions; region++) {
            assertCallerListenerCompleted(callerListeners.get(region), completed.get(region));
        }
    }

    /// A region fetch that fails its listener or throws must still free its slot, otherwise the runner counts it as running forever
    /// and after `cap` such failures no merge region is fetched again.
    public void testReleasesSlotWhenFetchFailsOrThrows() throws Exception {
        final List<RuntimeException> failures = new ArrayList<>();
        final List<PlainActionFuture<Void>> failedCallerListeners = new ArrayList<>();
        for (int i = 0; i < cap; i++) {
            final var failure = new RuntimeException(randomAlphaOfLength(10));
            failures.add(failure);
            final boolean fail = randomBoolean();
            failedCallerListeners.add(enqueue(listener -> {
                if (fail) {
                    listener.onFailure(failure);
                } else {
                    throw failure;
                }
            }));
        }
        final var lastCallerListener = enqueue(listener -> listener.onResponse(null));
        taskQueue.runAllRunnableTasks();

        for (int i = 0; i < cap; i++) {
            assertCallerListenerCompleted(failedCallerListeners.get(i), failures.get(i));
        }
        assertTrue("the last region fetch starts once a failed one frees its slot", lastCallerListener.isDone());
        safeGet(lastCallerListener);
        assertMetrics(0, 0, cap + 1);
    }

    private PlainActionFuture<Void> enqueue(Consumer<ActionListener<Void>> regionFetch) {
        final var callerListener = new PlainActionFuture<Void>();
        runner.enqueue(regionFetch, callerListener);
        return callerListener;
    }

    /// The region indices in `[from, to)`.
    private static Set<Integer> regions(int from, int to) {
        return IntStream.range(from, to).boxed().collect(Collectors.toSet());
    }

    private static void assertCallerListenerCompleted(PlainActionFuture<Void> callerListener, @Nullable RuntimeException expectedFailure) {
        assertTrue(callerListener.isDone());
        if (expectedFailure == null) {
            safeGet(callerListener);
        } else {
            assertThat(expectThrows(ExecutionException.class, callerListener::get).getCause(), sameInstance(expectedFailure));
        }
    }

    /// Checks the queue and running gauges, and the number of queue latency samples since the previous call.
    private void assertMetrics(long expectedQueued, long expectedRunning, int expectedNewQueueLatencySamples) {
        final var recorder = meterRegistry.getRecorder();
        recorder.collect();
        assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, METRIC_PREFIX + "queue.size"), measures(expectedQueued));
        assertThat(recorder.getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, METRIC_PREFIX + "running.current"), measures(expectedRunning));
        assertThat(
            recorder.getMeasurements(InstrumentType.LONG_HISTOGRAM, METRIC_PREFIX + "queue.latency.histogram"),
            hasSize(expectedNewQueueLatencySamples)
        );
        recorder.resetCalls();
    }
}
