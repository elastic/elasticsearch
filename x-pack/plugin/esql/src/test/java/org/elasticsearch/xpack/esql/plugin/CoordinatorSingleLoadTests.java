/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.TaskExecutionTimeTrackingEsThreadPoolExecutor;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.DriverExecutor;
import org.elasticsearch.compute.operator.LocalSourceOperator;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xpack.esql.plugin.ComputeService.ComputeLoadTargets;
import org.elasticsearch.xpack.esql.plugin.ComputeService.CoordinatorLoad;
import org.elasticsearch.xpack.esql.plugin.ComputeService.DatasetLoad;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Unit tests for {@link ComputeService#computeLoadTargets}: coordinator {@code "single"} computes
 * keep driver and parallel-worker time out of {@link DatasetLoad} while still counting it in
 * {@link QueryLoad} and {@link Driver#searchLoad()}, and route producer/I/O per dataset.
 */
public class CoordinatorSingleLoadTests extends ESTestCase {

    private static final class RecordingTarget implements TaskLoadAttribution.Target {
        private final AtomicLong nanos = new AtomicLong();
        private final AtomicLong cpuNanos = new AtomicLong();
        private final AtomicLong calls = new AtomicLong();

        @Override
        public void charge(long nanos, long cpuNanos, long finishNanos) {
            this.nanos.addAndGet(nanos);
            this.cpuNanos.addAndGet(cpuNanos);
            this.calls.incrementAndGet();
        }

        long nanos() {
            return nanos.get();
        }

        long calls() {
            return calls.get();
        }
    }

    public void testCoordinatorSingleSeparatesDriverAndDatasetCharges() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(
            getTestName(),
            attributingBuilder("test-driver"),
            attributingBuilder("test-parallel"),
            attributingBuilder("test-producer"),
            attributingBuilder("test-io")
        );
        try {
            var driverPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-driver");
            var parallelPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-parallel");
            var producerPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-producer");
            var ioPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-io");

            QueryLoad queryLoad = new QueryLoad();
            TaskId queryId = new TaskId("coord-node", 42);
            DatasetLoad computeLoad = new DatasetLoad(ProjectId.DEFAULT, Set.of("ds_a", "ds_b"));
            Map<Set<String>, RecordingTarget> datasetTargets = new HashMap<>();
            ComputeLoadTargets targets = ComputeService.computeLoadTargets(
                "single",
                queryId,
                computeLoad,
                queryLoad,
                (projectId, datasets) -> {
                    RecordingTarget target = new RecordingTarget();
                    RecordingTarget prev = datasetTargets.put(Set.copyOf(datasets), target);
                    assertThat("duplicate target registration for " + datasets, prev, nullValue());
                    return target;
                }
            );

            assertThat(targets.driverTarget(), instanceOf(CoordinatorLoad.class));
            assertThat(targets.waitingLoad(), sameInstance(queryLoad));

            RecordingTarget dsATarget = datasetTargets.get(Set.of("ds_a"));
            RecordingTarget dsBTarget = datasetTargets.get(Set.of("ds_b"));
            RecordingTarget fallbackTarget = datasetTargets.get(Set.of("ds_a", "ds_b"));
            assertThat(dsATarget, notNullValue());
            assertThat(dsBTarget, notNullValue());
            assertThat(fallbackTarget, notNullValue());

            MockBigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(16));
            BlockFactory blockFactory = BlockFactory.builder(bigArrays).build();
            DriverContext driverContext = new DriverContext(bigArrays, blockFactory, null, "single");
            AtomicLong driverSpin = new AtomicLong();
            LocalSourceOperator source = new LocalSourceOperator(() -> {
                if (driverSpin.getAndIncrement() > 0) {
                    return null;
                }
                spinNanos(100_000);
                return new Page(blockFactory.newConstantIntBlockWith(1, 1));
            });
            Driver driver = new Driver(
                "session",
                "single",
                "cluster",
                "coord-node",
                System.currentTimeMillis(),
                System.nanoTime(),
                driverContext,
                () -> "single",
                source,
                List.of(),
                new PageConsumerOperator(Page::releaseBlocks),
                TimeValue.timeValueHours(1),
                () -> {}
            );
            driver.loadTarget(targets.driverTarget());
            DriverExecutor driverExecutor = new DriverExecutor() {
                @Override
                public void execute(Runnable command) {
                    driverPool.execute(command);
                }

                @Override
                public void executeResumed(AbstractRunnable task) {
                    driverPool.execute(task);
                }
            };
            PlainActionFuture<Void> driverDone = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), driverExecutor, driver, Driver.DEFAULT_MAX_ITERATIONS, driverDone);
            driverDone.get(10, TimeUnit.SECONDS);

            // Wait for the driver pool task itself to finish charging any trailing work on driverPool.
            assertBusy(() -> assertThat(driverPool.getCompletedTaskCount(), equalTo(1L)));
            // Driver charges must NOT reach any dataset or fallback target.
            assertThat(dsATarget.calls(), equalTo(0L));
            assertThat(dsATarget.nanos(), equalTo(0L));
            assertThat(dsBTarget.calls(), equalTo(0L));
            assertThat(fallbackTarget.calls(), equalTo(0L));

            // Parallel worker charges must go to QueryLoad, NOT to any dataset or fallback target.
            runCharged(TaskLoadAttribution.charging(parallelPool, targets.parallelWorkerTarget()), parallelPool, 1L);
            assertThat(dsATarget.calls(), equalTo(0L));
            assertThat(dsATarget.nanos(), equalTo(0L));
            assertThat(dsBTarget.calls(), equalTo(0L));
            assertThat(fallbackTarget.calls(), equalTo(0L));

            // Producer and I/O charges for ds_a must reach only dsATarget (not dsBTarget or fallbackTarget) and QueryLoad.
            runCharged(TaskLoadAttribution.charging(producerPool, targets.externalCompute().loadFor("ds_a")), producerPool, 1L);
            runCharged(TaskLoadAttribution.charging(ioPool, targets.externalCompute().ioTargetFor("ds_a")), ioPool, 1L);

            assertBusy(() -> assertThat(dsATarget.calls(), equalTo(2L)));
            assertThat(dsBTarget.calls(), equalTo(0L));
            assertThat(fallbackTarget.calls(), equalTo(0L));
            long producerTime = producerPool.getAttributedTaskExecutionTime();
            long ioTime = ioPool.getAttributedTaskExecutionTime();
            long parallelTime = parallelPool.getAttributedTaskExecutionTime();
            long driverPoolTime = driverPool.getAttributedTaskExecutionTime();

            assertThat(producerTime, greaterThan(0L));
            assertThat(ioTime, greaterThan(0L));
            assertThat(parallelTime, greaterThan(0L));
            assertThat(driverPoolTime, greaterThan(0L));

            assertThat(dsATarget.nanos(), equalTo(producerTime + ioTime));

            DriverCompletionInfo completionInfo = DriverCompletionInfo.excludingProfiles(List.of(driver), 0L, queryLoad, 0L, false);
            long driverSearchLoad = driver.searchLoad().snapshot().loadNanos();
            long outsideDriversLoad = queryLoad.snapshot().loadNanos();
            assertThat(driverSearchLoad, greaterThan(0L));
            assertThat(outsideDriversLoad, equalTo(parallelTime + producerTime + ioTime));
            assertThat(completionInfo.searchLoad().loadNanos(), equalTo(driverSearchLoad + outsideDriversLoad));
        } finally {
            terminate(threadPool);
        }
    }

    public void testNonDataDatasetLoadRoutesCoordinatorOffDatasetRegardlessOfLabel() {
        QueryLoad queryLoad = new QueryLoad();
        DatasetLoad computeLoad = new DatasetLoad(ProjectId.DEFAULT, Set.of("ds_a", "ds_b"));
        Map<Set<String>, RecordingTarget> datasetTargets = new HashMap<>();
        ComputeLoadTargets targets = ComputeService.computeLoadTargets(
            "sub0.coord",
            new TaskId("coord-node", 7),
            computeLoad,
            queryLoad,
            (projectId, datasets) -> {
                RecordingTarget target = new RecordingTarget();
                RecordingTarget prev = datasetTargets.put(Set.copyOf(datasets), target);
                assertThat("duplicate target registration for " + datasets, prev, nullValue());
                return target;
            }
        );

        assertThat(targets.driverTarget(), instanceOf(CoordinatorLoad.class));
        RecordingTarget dsATarget = datasetTargets.get(Set.of("ds_a"));
        RecordingTarget dsBTarget = datasetTargets.get(Set.of("ds_b"));
        RecordingTarget fallbackTarget = datasetTargets.get(Set.of("ds_a", "ds_b"));
        targets.driverTarget().charge(1_000L, 500L, System.nanoTime());
        targets.parallelWorkerTarget().charge(2_000L, 1_000L, System.nanoTime());
        assertThat(dsATarget.calls(), equalTo(0L));
        assertThat(dsBTarget.calls(), equalTo(0L));
        assertThat(fallbackTarget.calls(), equalTo(0L));

        targets.externalCompute().loadFor("ds_a").charge(3_000L, 1_500L, System.nanoTime());
        assertThat(dsATarget.nanos(), equalTo(3_000L));
        assertThat(dsBTarget.calls(), equalTo(0L));
        assertThat(fallbackTarget.calls(), equalTo(0L));
        assertThat(queryLoad.snapshot().loadNanos(), equalTo(5_000L));
    }

    public void testDataReduceAndNullLoadsKeepExistingRouting() {
        QueryLoad dataQueryLoad = new QueryLoad();
        DatasetLoad dataDatasetLoad = new DatasetLoad(ProjectId.DEFAULT, Set.of("ds_a"));
        ComputeLoadTargets dataTargets = ComputeService.computeLoadTargets(
            ComputeService.DATA_DESCRIPTION,
            new TaskId("coord-node", 1),
            dataDatasetLoad,
            dataQueryLoad
        );
        assertThat(dataTargets.driverTarget(), sameInstance(dataDatasetLoad));
        assertThat(dataTargets.waitingLoad(), sameInstance(dataQueryLoad));
        assertThat(dataTargets.externalCompute().loadFor("ds_a"), notNullValue());
        dataTargets.parallelWorkerTarget().charge(250L, 100L, System.nanoTime());
        assertThat(dataQueryLoad.snapshot().loadNanos(), equalTo(250L));

        QueryLoad reduceQueryLoad = new QueryLoad();
        RecordingTarget reduceTarget = new RecordingTarget();
        ComputeLoadTargets reduceTargets = ComputeService.computeLoadTargets(
            ComputeService.REDUCE_DESCRIPTION,
            new TaskId("coord-node", 1),
            reduceTarget,
            reduceQueryLoad
        );
        assertThat(reduceTargets.driverTarget(), sameInstance(reduceTarget));
        reduceTargets.parallelWorkerTarget().charge(400L, 200L, System.nanoTime());
        assertThat(reduceTarget.nanos(), equalTo(400L));
        assertThat(reduceQueryLoad.snapshot().loadNanos(), equalTo(400L));

        QueryLoad finalQueryLoad = new QueryLoad();
        ComputeLoadTargets finalTargets = ComputeService.computeLoadTargets("final", new TaskId("coord-node", 1), null, finalQueryLoad);
        assertThat(finalTargets.driverTarget(), nullValue());
        assertThat(finalTargets.parallelWorkerTarget(), nullValue());
        assertThat(finalTargets.waitingLoad(), nullValue());
        assertThat(finalTargets.externalCompute().loadFor("ds_a"), nullValue());
        assertThat(finalTargets.externalCompute().ioTargetFor("ds_a"), nullValue());
    }

    private static FixedExecutorBuilder attributingBuilder(String name) {
        return new FixedExecutorBuilder(
            Settings.EMPTY,
            name,
            1,
            1024,
            name,
            EsExecutors.TaskTrackingConfig.builder()
                .trackExecutionTime(EsExecutors.TaskTrackingConfig.DEFAULT_EXECUTION_TIME_EWMA_ALPHA_FOR_TEST)
                .attributeTaskLoad()
                .build()
        );
    }

    private static void runCharged(Executor charging, TaskExecutionTimeTrackingEsThreadPoolExecutor inner, long completed)
        throws Exception {
        charging.execute(() -> spinNanos(50_000));
        assertBusy(() -> assertThat(inner.getCompletedTaskCount(), equalTo(completed)));
    }

    private static void spinNanos(long nanos) {
        long start = System.nanoTime();
        while (System.nanoTime() - start < nanos) {
            Thread.onSpinWait();
        }
    }
}
