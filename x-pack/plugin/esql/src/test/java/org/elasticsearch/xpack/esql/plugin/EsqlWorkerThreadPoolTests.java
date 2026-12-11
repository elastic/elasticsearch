/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.TaskExecutionTimeTrackingEsThreadPoolExecutor;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xpack.esql.datasources.DatasetByteCache;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.plugin.EsqlPlugin.ESQL_WORKER_THREAD_POOL_NAME;
import static org.elasticsearch.xpack.esql.plugin.EsqlPlugin.ESQL_WORKER_THREAD_POOL_SIZE;
import static org.elasticsearch.xpack.esql.plugin.EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;

public class EsqlWorkerThreadPoolTests extends ESTestCase {

    public void testDefaultThreadPoolSize() {
        EsqlPlugin plugin = new EsqlPlugin();
        Settings settings = Settings.EMPTY;
        List<ExecutorBuilder<?>> builders = plugin.getExecutorBuilders(settings);
        // Two pools: the esql_worker compute pool plus the dedicated esql_external_io pool that runs blocking
        // external reads and the streaming parse pipeline. They are kept separate so the parse pipeline cannot
        // starve the compute drivers that consume its output (the heap-attack external stall). The byte cache's
        // fill pool is a third, with its feature flag on.
        assertEquals(DatasetByteCache.FEATURE_FLAG.isEnabled() ? 3 : 2, builders.size());
    }

    /** With its feature flag on, the byte cache's fill pool is registered on every node, whether or not the cache has a size. */
    public void testCacheFillPoolRegisteredOnEveryNode() {
        assumeTrue("the fill pool exists only with the cache's feature flag on", DatasetByteCache.FEATURE_FLAG.isEnabled());
        EsqlPlugin plugin = new EsqlPlugin();
        for (Settings settings : List.of(Settings.EMPTY, Settings.builder().put(DatasetByteCache.MAX_SIZE.getKey(), "1gb").build())) {
            List<ExecutorBuilder<?>> builders = plugin.getExecutorBuilders(settings);
            assertEquals(3, builders.size());
            assertTrue(
                builders.get(2)
                    .getRegisteredSettings()
                    .stream()
                    .anyMatch(s -> s.getKey().equals("thread_pool." + EsqlPlugin.EXTERNAL_CACHE_FILL_THREAD_POOL_NAME + ".max"))
            );
        }
    }

    public void testExternalIoPoolRegistered() {
        EsqlPlugin plugin = new EsqlPlugin();
        Settings settings = Settings.EMPTY;
        List<ExecutorBuilder<?>> builders = plugin.getExecutorBuilders(settings);
        ExecutorBuilder<?> externalIo = builders.stream()
            .filter(b -> b instanceof ScalingExecutorBuilder)
            .findFirst()
            .orElseThrow(() -> new AssertionError("esql_external_io scaling pool not registered"));
        Setting<?> maxSetting = externalIo.getRegisteredSettings()
            .stream()
            .filter(s -> s.getKey().equals("thread_pool." + EXTERNAL_IO_THREAD_POOL_NAME + ".max"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("esql_external_io max setting not registered"));
        // The pool max tracks the single external-concurrency knob (defaults to the heap- and CPU-scaled value).
        assertEquals(ExternalSourceSettings.externalIoThreads(settings), maxSetting.getDefault(Settings.EMPTY));
    }

    public void testExternalIoPoolTracksConcurrencyOverride() {
        EsqlPlugin plugin = new EsqlPlugin();
        Settings settings = Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 37).build();
        List<ExecutorBuilder<?>> builders = plugin.getExecutorBuilders(settings);
        ExecutorBuilder<?> externalIo = builders.stream()
            .filter(b -> b instanceof ScalingExecutorBuilder)
            .findFirst()
            .orElseThrow(() -> new AssertionError("esql_external_io scaling pool not registered"));
        Setting<?> maxSetting = externalIo.getRegisteredSettings()
            .stream()
            .filter(s -> s.getKey().equals("thread_pool." + EXTERNAL_IO_THREAD_POOL_NAME + ".max"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("esql_external_io max setting not registered"));
        // The raw override is 37; the pool max follows the memory-capped effective concurrency.
        assertEquals(ExternalSourceSettings.externalIoThreads(settings), maxSetting.getDefault(settings));
    }

    public void testCustomThreadPoolSize() {
        Settings settings = Settings.builder().put(ESQL_WORKER_THREAD_POOL_SIZE.getKey(), 42).build();
        int configured = ESQL_WORKER_THREAD_POOL_SIZE.get(settings);
        assertEquals(42, configured);
    }

    public void testDefaultSettingValue() {
        Settings settings = Settings.EMPTY;
        int configured = ESQL_WORKER_THREAD_POOL_SIZE.get(settings);
        assertEquals(-1, configured);
    }

    public void testSettingRegistered() {
        EsqlPlugin plugin = new EsqlPlugin();
        boolean found = false;
        for (var setting : plugin.getSettings()) {
            if (setting.getKey().equals(ESQL_WORKER_THREAD_POOL_SIZE.getKey())) {
                found = true;
                break;
            }
        }
        assertTrue("ESQL_WORKER_THREAD_POOL_SIZE should be registered", found);
    }

    public void testThreadPoolNameConstant() {
        assertEquals("esql_worker", ESQL_WORKER_THREAD_POOL_NAME);
    }

    // --- worker queue size formula ---

    public void testWorkerQueueSizeFloor() {
        // with no heap and a single CPU the floor of 1000 must hold
        assertEquals(1000, EsqlPlugin.workerQueueSize(0, 1));
    }

    public void testWorkerQueueSizeFloorWithSmallValues() {
        // 512 MB heap, 4 CPUs: (512 + 4*400)/2 = (512+1600)/2 = 1056, above floor
        assertEquals(1056, EsqlPlugin.workerQueueSize(512L * 1024 * 1024, 4));
    }

    public void testWorkerQueueSizeScalesWithHeap() {
        // 4 GB heap, 8 CPUs: (4096 + 8*400)/2 = (4096+3200)/2 = 3648
        assertEquals(3648, EsqlPlugin.workerQueueSize(4L * 1024 * 1024 * 1024, 8));
    }

    public void testWorkerQueueSizeScalesWithCpus() {
        // 0 heap, enough CPUs to exceed 1000: need (n*400)/2 > 1000 => n > 5
        // 6 CPUs: (0 + 6*400)/2 = 1200 > 1000
        assertEquals(1200, EsqlPlugin.workerQueueSize(0, 6));
    }

    public void testWorkerQueueSizeNeverBelowFloor() {
        // exhaustive check: any combination of tiny heap and few CPUs must stay >= 1000
        for (int cpus = 1; cpus <= 5; cpus++) {
            for (long heapMb = 0; heapMb <= 1000; heapMb += 100) {
                int size = EsqlPlugin.workerQueueSize(heapMb * 1024 * 1024, cpus);
                assertTrue("queue size must be >= 1000, got " + size + " for " + heapMb + "MB heap, " + cpus + " CPUs", size >= 1000);
            }
        }
    }

    public void testEsqlWorkerTracksOngoingTasks() throws Exception {
        EsqlPlugin plugin = new EsqlPlugin();
        var builders = plugin.getExecutorBuilders(Settings.EMPTY);
        var workerBuilder = builders.get(0);

        var threadPool = new TestThreadPool(getTestName(), workerBuilder);
        try {
            assertThat(
                "esql_worker must be a TaskExecutionTimeTrackingEsThreadPoolExecutor so the search-load sampler can read it",
                threadPool.executor(ESQL_WORKER_THREAD_POOL_NAME),
                instanceOf(TaskExecutionTimeTrackingEsThreadPoolExecutor.class)
            );
            var executor = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor(ESQL_WORKER_THREAD_POOL_NAME);

            // While there are no running tasks the ongoing map must be empty.
            assertThat("no tasks running yet", executor.getOngoingTasks().size(), equalTo(0));

            var started = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            executor.execute(() -> {
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            started.await();
            // The task is running but has not completed, so it must appear in ongoing tasks.
            assertThat("in-flight driver must be visible as an ongoing task", executor.getOngoingTasks().size(), greaterThan(0));

            release.countDown();
        } finally {
            terminate(threadPool);
        }
    }

    public void testGetExecutorBuildersUsesFormula() {
        // verify the builder registered for the esql_worker pool defaults to the formula result
        EsqlPlugin plugin = new EsqlPlugin();
        Settings settings = Settings.EMPTY;
        int allocatedProcessors = EsExecutors.allocatedProcessors(settings);
        long heapBytes = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        int expectedQueueSize = EsqlPlugin.workerQueueSize(heapBytes, allocatedProcessors);

        List<ExecutorBuilder<?>> builders = plugin.getExecutorBuilders(settings);
        ExecutorBuilder<?> workerBuilder = builders.get(0);
        Setting<?> queueSizeSetting = workerBuilder.getRegisteredSettings()
            .stream()
            .filter(s -> s.getKey().equals(ESQL_WORKER_THREAD_POOL_NAME + ".queue_size"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("queue_size setting not registered"));

        assertEquals(expectedQueueSize, queueSizeSetting.getDefault(Settings.EMPTY));
    }

    public void testExternalIoPoolTracksExecutionTime() throws Exception {
        EsqlPlugin plugin = new EsqlPlugin();
        var builders = plugin.getExecutorBuilders(Settings.EMPTY);
        var threadPool = new TestThreadPool(getTestName(), builders.get(0), builders.get(1));
        try {
            assertThat(threadPool.executor(EXTERNAL_IO_THREAD_POOL_NAME), instanceOf(TaskExecutionTimeTrackingEsThreadPoolExecutor.class));
            var io = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor(EXTERNAL_IO_THREAD_POOL_NAME);
            io.execute(() -> spinNanos(25_000));
            assertBusy(() -> assertThat(io.getCompletedTaskCount(), equalTo(1L)));
            assertThat("no target, so the pool attributes nothing", io.getAttributedTaskExecutionTime(), equalTo(0L));

            AtomicLong charged = new AtomicLong();
            Executor charging = TaskLoadAttribution.charging(io, (nanos, cpuNanos, finishNanos) -> charged.addAndGet(nanos));
            charging.execute(() -> spinNanos(25_000));
            assertBusy(() -> {
                assertThat(charged.get(), greaterThan(0L));
                assertThat(io.getAttributedTaskExecutionTime(), greaterThan(0L));
            });
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * {@code executeProducer} submits an {@link AbstractRunnable} with {@code isForceExecution=true}.
     * Wrapping the executor (never the task) must keep the force flag and still call {@code onRejection}.
     */
    public void testChargingPreservesForceExecutionAndOnRejection() throws Exception {
        EsqlPlugin plugin = new EsqlPlugin();
        var builders = plugin.getExecutorBuilders(Settings.EMPTY);
        var threadPool = new TestThreadPool(getTestName(), builders.get(0), builders.get(1));
        try {
            var worker = threadPool.executor(ESQL_WORKER_THREAD_POOL_NAME);
            AtomicBoolean forceSeen = new AtomicBoolean();
            Executor inspectThenRun = command -> {
                assertThat(command, instanceOf(AbstractRunnable.class));
                forceSeen.set(((AbstractRunnable) command).isForceExecution());
                worker.execute(command);
            };
            AtomicBoolean ran = new AtomicBoolean();
            AbstractRunnable forceTask = new AbstractRunnable() {
                @Override
                public boolean isForceExecution() {
                    return true;
                }

                @Override
                protected void doRun() {
                    ran.set(true);
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e.toString());
                }
            };
            TaskLoadAttribution.charging(inspectThenRun, (nanos, cpuNanos, finishNanos) -> {}).execute(forceTask);
            assertBusy(() -> assertTrue(ran.get()));
            assertTrue("charging wrapper must keep isForceExecution", forceSeen.get());

            AtomicBoolean rejected = new AtomicBoolean();
            AtomicReference<Exception> failure = new AtomicReference<>();
            Executor rejecting = command -> {
                assertThat(command, instanceOf(AbstractRunnable.class));
                assertTrue(((AbstractRunnable) command).isForceExecution());
                ((AbstractRunnable) command).onRejection(new EsRejectedExecutionException("full", false));
            };
            AbstractRunnable rejectedTask = new AbstractRunnable() {
                @Override
                public boolean isForceExecution() {
                    return true;
                }

                @Override
                protected void doRun() {
                    fail("must not run when rejected");
                }

                @Override
                public void onRejection(Exception e) {
                    rejected.set(true);
                }

                @Override
                public void onFailure(Exception e) {
                    failure.set(e);
                }
            };
            TaskLoadAttribution.charging(rejecting, (nanos, cpuNanos, finishNanos) -> {}).execute(rejectedTask);
            assertTrue("rejection must call onRejection, not onFailure", rejected.get());
            assertNull(failure.get());
        } finally {
            terminate(threadPool);
        }
    }

    private static void spinNanos(long nanos) {
        long start = System.nanoTime();
        while (System.nanoTime() - start < nanos) {
            Thread.onSpinWait();
        }
    }
}
