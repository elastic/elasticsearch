/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsThreadPoolExecutor;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

public class CaptureHandoffTests extends ESTestCase {

    public void testDropsWithoutBlockingWhenTheQueueIsFull() throws Exception {
        EsThreadPoolExecutor executor = executor(1, 2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        AtomicInteger processed = new AtomicInteger();
        try {
            CaptureHandoff handoff = new CaptureHandoff(executor, search -> {
                started.countDown();
                safeAwait(release);
                processed.incrementAndGet();
            }, () -> 0L);

            assertTrue(handoff.offer(capturedSearch()));
            safeAwait(started);
            assertTrue("queued", handoff.offer(capturedSearch()));
            assertTrue("queued", handoff.offer(capturedSearch()));
            int overflow = between(1, 20);
            for (int i = 0; i < overflow; i++) {
                assertFalse("the queue is full, so it is dropped and says so", handoff.offer(capturedSearch()));
            }

            assertThat(handoff.dropped(), equalTo((long) overflow));

            release.countDown();
            assertBusy(() -> assertThat(processed.get(), equalTo(3)));
        } finally {
            release.countDown();
            terminate(executor);
        }
    }

    public void testAFailureIsCountedAndTheThreadGoesOnWithTheNextCapture() throws Exception {
        EsThreadPoolExecutor executor = executor(1, 10);
        AtomicInteger processed = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        try {
            CaptureHandoff handoff = new CaptureHandoff(executor, search -> {
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalStateException("a bug in the pipeline");
                }
                processed.incrementAndGet();
            }, () -> 0L);

            assertTrue(handoff.offer(capturedSearch()));
            assertTrue("a failure later on the thread of the pool is not a capture that was dropped", handoff.offer(capturedSearch()));

            assertBusy(() -> assertThat(processed.get(), equalTo(1)));
            assertThat(handoff.failed(), equalTo(1L));
            assertThat(handoff.dropped(), equalTo(0L));
            assertThat("the failure did not cost the pool its thread", executor.getCompletedTaskCount(), equalTo(2L));
        } finally {
            terminate(executor);
        }
    }

    private EsThreadPoolExecutor executor(int threads, int queueSize) {
        return EsExecutors.newFixed(
            getTestName(),
            threads,
            queueSize,
            EsExecutors.daemonThreadFactory("test", getTestName()),
            new ThreadContext(Settings.EMPTY),
            EsExecutors.TaskTrackingConfig.DO_NOT_TRACK
        );
    }

    private static void terminate(EsThreadPoolExecutor executor) {
        executor.shutdownNow();
    }

    private static CapturedSearch capturedSearch() {
        CapturedQuery query = new CapturedQuery(
            new String[] { "idx" },
            SearchRequest.DEFAULT_INDICES_OPTIONS,
            "vec",
            new float[] { 1f },
            10,
            10,
            100,
            null,
            null,
            List.of(),
            null
        );
        return new CapturedSearch(query, List.of(), 1, 1.0);
    }
}
