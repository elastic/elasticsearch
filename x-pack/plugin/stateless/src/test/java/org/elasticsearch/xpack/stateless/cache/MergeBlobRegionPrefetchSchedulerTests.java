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
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;

import static org.elasticsearch.telemetry.RecordingMeterRegistry.measures;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.sameInstance;

public class MergeBlobRegionPrefetchSchedulerTests extends ESTestCase {

    private static final String METRIC_PREFIX = "es.throttled_task_runner.merge_blob_region_prefetch.tasks.";

    private final DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private final int cap = between(1, 5);
    private final MergeBlobRegionPrefetchScheduler scheduler = new MergeBlobRegionPrefetchScheduler(
        cap,
        taskQueue.getThreadPool(),
        meterRegistry
    );

    /// At most `cap` region fetches run at a time, each held back fetch starts once a running one completes, and every caller listener
    /// gets the result of its own region fetch.
    public void testHoldsBackRegionsBeyondCap() throws Exception {
        final int numberOfRegions = cap + between(1, 5);
        // the listener given to each started region fetch, by region index, left uncompleted so the test decides when each fetch ends
        final Map<Integer, ActionListener<Boolean>> startedFetches = new HashMap<>();
        final List<PlainActionFuture<Boolean>> callerListeners = new ArrayList<>();
        for (int i = 0; i < numberOfRegions; i++) {
            final int region = i;
            callerListeners.add(schedule(listener -> assertNull(startedFetches.put(region, listener))));
        }
        taskQueue.runAllRunnableTasks();
        assertThat(startedFetches.keySet(), hasSize(cap));
        assertTrue(callerListeners.stream().noneMatch(PlainActionFuture::isDone));
        assertMetrics(numberOfRegions - cap, cap, cap);

        final Map<Integer, Boolean> results = new HashMap<>();
        while (results.size() < numberOfRegions) {
            final int region = randomValueOtherThanMany(results::containsKey, () -> randomFrom(startedFetches.keySet()));
            final boolean result = randomBoolean();
            results.put(region, result);
            final int startedBefore = startedFetches.size();
            startedFetches.get(region).onResponse(result);
            taskQueue.runAllRunnableTasks();

            assertThat(safeGet(callerListeners.get(region)), equalTo(result));
            assertThat(startedFetches.keySet(), hasSize(Math.min(numberOfRegions, results.size() + cap)));
            assertMetrics(
                numberOfRegions - startedFetches.size(),
                startedFetches.size() - results.size(),
                startedFetches.size() - startedBefore
            );
        }
        for (int region = 0; region < numberOfRegions; region++) {
            assertThat(safeGet(callerListeners.get(region)), equalTo(results.get(region)));
        }
    }

    /// A region fetch that fails its listener or throws must still free its slot, otherwise the scheduler counts it as running forever
    /// and after `cap` such failures no merge region is fetched again.
    public void testReleasesSlotWhenFetchFailsOrThrows() throws Exception {
        final List<RuntimeException> failures = new ArrayList<>();
        final List<PlainActionFuture<Boolean>> failedCallerListeners = new ArrayList<>();
        for (int i = 0; i < cap; i++) {
            final var failure = new RuntimeException(randomAlphaOfLength(10));
            failures.add(failure);
            final boolean fail = randomBoolean();
            failedCallerListeners.add(schedule(listener -> {
                if (fail) {
                    listener.onFailure(failure);
                } else {
                    throw failure;
                }
            }));
        }
        final boolean result = randomBoolean();
        final var lastCallerListener = schedule(listener -> listener.onResponse(result));
        taskQueue.runAllRunnableTasks();

        for (int i = 0; i < cap; i++) {
            final var future = failedCallerListeners.get(i);
            assertTrue(future.isDone());
            assertThat(expectThrows(ExecutionException.class, future::get).getCause(), sameInstance(failures.get(i)));
        }
        assertThat("the last region fetch starts once a failed one frees its slot", safeGet(lastCallerListener), equalTo(result));
        assertMetrics(0, 0, cap + 1);
    }

    private PlainActionFuture<Boolean> schedule(Consumer<ActionListener<Boolean>> regionFetch) {
        final var callerListener = new PlainActionFuture<Boolean>();
        scheduler.schedule(randomNonNegativeLong(), regionFetch, callerListener);
        return callerListener;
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
