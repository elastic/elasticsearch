/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.RelativeByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.engine.ThreadPoolMergeScheduler.MergeTask;
import org.elasticsearch.monitor.fs.FsInfo;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongUnaryOperator;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import static org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_MAX_HEADROOM_SETTING;
import static org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_WATERMARK_SETTING;
import static org.elasticsearch.index.engine.ThreadPoolMergeScheduler.Schedule.ABORT;
import static org.elasticsearch.index.engine.ThreadPoolMergeScheduler.Schedule.BACKLOG;
import static org.elasticsearch.index.engine.ThreadPoolMergeScheduler.Schedule.RUN;
import static org.elasticsearch.index.engine.ThreadPoolMergeScheduler.USE_THREAD_POOL_MERGE_SCHEDULER_SETTING;
import static org.elasticsearch.monitor.fs.FsProbe.getFSInfo;

/// A node-level service that executes Lucene segment merge tasks submitted by per-shard [ThreadPoolMergeScheduler]
/// instances.
///
/// All merge work on a node goes through this single executor. The number of merges running in parallel across all
/// shards is bounded by [#maxConcurrentMerges].
/// An [adaptive rate][#newTargetIORateBytesPerSec(long, int, int, int)] is applied to merge I/O to avoid starving
/// indexing or search. The [AvailableDiskSpacePeriodicMonitor] also periodically checks available disk space and
/// the [MergeTaskPriorityBlockingQueue] will block new merges when the node approaches the
/// `INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING` value.
///
/// @see ThreadPoolMergeScheduler
///
public class ThreadPoolMergeExecutorService implements Closeable {
    /// Factor applied to the default `merge` thread pool max size (which is the number of allocated processors on the node).
    /// Values in `(0.0, 1.0]` reduce the number of merges that may run concurrently on the node, which lowers peak merge heap
    /// usage (e.g. when merging large HNSW vector graphs) at the cost of merge throughput. The resulting max size is rounded to the
    /// nearest integer and floored to at least 1, and never exceeds the number of allocated processors.
    ///
    /// This is intended as a mitigation knob for nodes prone to running out of memory during concurrent merges. It is node-scoped and
    /// non-dynamic: the merge thread pool is sized once at node start, so changes take effect only on restart. An explicitly configured
    /// `thread_pool.merge.max` takes precedence over the value derived from this factor.
    public static final Setting<Double> INDICES_MERGE_THREAD_POOL_MAX_SIZE_FACTOR_SETTING = Setting.doubleSetting(
        "indices.merge.thread_pool.max_size_factor",
        1.0,
        Math.ulp(0.0),
        1.0,
        Property.NodeScope
    );
    /** How frequently we check disk usage (default: 5 seconds). */
    public static final Setting<TimeValue> INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING = Setting.positiveTimeSetting(
        "indices.merge.disk.check_interval",
        TimeValue.timeValueSeconds(5),
        Property.Dynamic,
        Property.NodeScope
    );
    /**
     * The occupied disk space threshold beyond which NO new merges are started.
     * Conservatively, the estimated temporary disk space required for the to-be-started merge is counted as occupied disk space.
     * Defaults to the routing allocation flood stage limit value (beyond which shards are toggled read-only).
     */
    public static final Setting<RelativeByteSizeValue> INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING = new Setting<>(
        "indices.merge.disk.watermark.high",
        CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_WATERMARK_SETTING,
        (s) -> RelativeByteSizeValue.parseRelativeByteSizeValue(s, "indices.merge.disk.watermark.high"),
        new Setting.Validator<>() {
            @Override
            public void validate(RelativeByteSizeValue value) {}

            @Override
            public void validate(RelativeByteSizeValue value, Map<Setting<?>, Object> settings, boolean isPresent) {
                if (isPresent && settings.get(USE_THREAD_POOL_MERGE_SCHEDULER_SETTING).equals(Boolean.FALSE)) {
                    throw new IllegalArgumentException(
                        "indices merge watermark setting is only effective when ["
                            + USE_THREAD_POOL_MERGE_SCHEDULER_SETTING.getKey()
                            + "] is set to [true]"
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                List<Setting<?>> res = List.of(INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING, USE_THREAD_POOL_MERGE_SCHEDULER_SETTING);
                return res.iterator();
            }
        },
        Property.Dynamic,
        Property.NodeScope
    );
    /**
     * The available disk space headroom below which NO new merges are started.
     * Conservatively, the estimated temporary disk space required for the to-be-started merge is NOT counted as available disk space.
     * Defaults to the routing allocation flood stage headroom value (below which shards are toggled read-only),
     * unless the merge occupied disk space threshold is specified, in which case the default headroom value here is unset.
     */
    public static final Setting<ByteSizeValue> INDICES_MERGE_DISK_HIGH_MAX_HEADROOM_SETTING = new Setting<>(
        "indices.merge.disk.watermark.high.max_headroom",
        (settings) -> {
            // if the user explicitly set a value for the occupied disk space threshold, disable the implicit headroom value
            if (INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING.exists(settings)) {
                return "-1";
            } else {
                return CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_MAX_HEADROOM_SETTING.get(settings).toString();
            }
        },
        (s) -> ByteSizeValue.parseBytesSizeValue(s, "indices.merge.disk.watermark.high.max_headroom"),
        new Setting.Validator<>() {
            @Override
            public void validate(ByteSizeValue value) {}

            @Override
            public void validate(final ByteSizeValue value, final Map<Setting<?>, Object> settings, boolean isPresent) {
                if (isPresent) {
                    if (value.equals(ByteSizeValue.MINUS_ONE)) {
                        throw new IllegalArgumentException(
                            "setting a headroom value to less than 0 is not supported, use [null] value to unset"
                        );
                    }
                    if (settings.get(USE_THREAD_POOL_MERGE_SCHEDULER_SETTING).equals(Boolean.FALSE)) {
                        throw new IllegalArgumentException(
                            "indices merge max headroom setting is only effective when ["
                                + USE_THREAD_POOL_MERGE_SCHEDULER_SETTING.getKey()
                                + "] is set to [true]"
                        );
                    }
                }
                final RelativeByteSizeValue highWatermark = (RelativeByteSizeValue) settings.get(INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING);
                final ByteSizeValue highHeadroom = (ByteSizeValue) settings.get(INDICES_MERGE_DISK_HIGH_MAX_HEADROOM_SETTING);
                if (highWatermark.isAbsolute() && highHeadroom.equals(ByteSizeValue.MINUS_ONE) == false) {
                    throw new IllegalArgumentException(
                        "indices merge max headroom setting is set, but indices merge disk watermark value is not a relative value ["
                            + highWatermark.getStringRep()
                            + "]"
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                List<Setting<?>> res = List.of(
                    INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING,
                    INDICES_MERGE_DISK_HIGH_MAX_HEADROOM_SETTING,
                    USE_THREAD_POOL_MERGE_SCHEDULER_SETTING
                );
                return res.iterator();
            }
        },
        Property.Dynamic,
        Property.NodeScope
    );
    /**
     * Floor for IO write rate limit of individual merge tasks (we will never go any lower than this)
     */
    static final ByteSizeValue MIN_IO_RATE = ByteSizeValue.ofMb(5L);
    /**
     * Ceiling for IO write rate limit of individual merge tasks (we will never go any higher than this)
     */
    static final ByteSizeValue MAX_IO_RATE = ByteSizeValue.ofMb(10240L);
    /**
     * Initial value for IO write rate limit of individual merge tasks when doAutoIOThrottle is true
     */
    static final ByteSizeValue START_IO_RATE = ByteSizeValue.ofMb(20L);

    private static final Logger logger = LogManager.getLogger(ThreadPoolMergeExecutorService.class);

    /**
     * Total number of submitted merge tasks that support IO auto throttling and that have not yet been run (or aborted).
     * This includes merge tasks that are currently running and that are backlogged (by their respective merge schedulers).
     */
    private final AtomicInteger ioThrottledMergeTasksCount = new AtomicInteger();
    /**
     * The merge tasks that are waiting execution. This does NOT include backlogged or currently executing merge tasks.
     * For instance, this can be empty while there are backlogged merge tasks awaiting re-enqueuing.
     * The budget (estimation) for a merge task is the disk space (still) required for it to complete. As the merge progresses,
     * its budget decreases (as the bytes already written have been incorporated into the filesystem stats about the used disk space).
     */
    private final MergeTaskPriorityBlockingQueue queuedMergeTasks = new MergeTaskPriorityBlockingQueue();
    /**
     * The set of all merge tasks currently being executed by merge threads from the pool.
     * These are tracked notably in order to be able to update their disk IO throttle rate, after they have started, while executing.
     */
    private final Set<MergeTask> runningMergeTasks = ConcurrentCollections.newConcurrentSet();
    /**
     * Current IO write throttle rate, in bytes per sec, that's in effect for all currently running merge tasks,
     * across all {@link ThreadPoolMergeScheduler}s that use this instance of the queue.
     */
    private final AtomicIORate targetIORateBytesPerSec = new AtomicIORate(START_IO_RATE.getBytes());
    private final ExecutorService executorService;
    /**
     * The maximum number of concurrently running merges, given the number of threads in the pool.
     */
    private final int maxConcurrentMerges;
    private final int concurrentMergesFloorLimitForThrottling;
    private final int concurrentMergesCeilLimitForThrottling;
    private final AvailableDiskSpacePeriodicMonitor availableDiskSpacePeriodicMonitor;

    private final List<MergeEventListener> mergeEventListeners = new CopyOnWriteArrayList<>();

    public static @Nullable ThreadPoolMergeExecutorService maybeCreateThreadPoolMergeExecutorService(
        ThreadPool threadPool,
        ClusterSettings clusterSettings,
        NodeEnvironment nodeEnvironment
    ) {
        if (clusterSettings.get(USE_THREAD_POOL_MERGE_SCHEDULER_SETTING)) {
            return new ThreadPoolMergeExecutorService(threadPool, clusterSettings, nodeEnvironment);
        } else {
            // register no-op setting update consumers so that setting validations work properly
            // (some validations are bypassed if there are no update consumers registered),
            // i.e. to reject watermark and max headroom updates if the thread pool merge scheduler is disabled
            clusterSettings.addSettingsUpdateConsumer(INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING, (ignored) -> {});
            clusterSettings.addSettingsUpdateConsumer(INDICES_MERGE_DISK_HIGH_MAX_HEADROOM_SETTING, (ignored) -> {});
            clusterSettings.addSettingsUpdateConsumer(INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING, (ignored) -> {});
            return null;
        }
    }

    private ThreadPoolMergeExecutorService(ThreadPool threadPool, ClusterSettings clusterSettings, NodeEnvironment nodeEnvironment) {
        this.executorService = threadPool.executor(ThreadPool.Names.MERGE);
        this.maxConcurrentMerges = threadPool.info(ThreadPool.Names.MERGE).getMax();
        // the intent here is to throttle down whenever we submit a task and no other task is running
        this.concurrentMergesFloorLimitForThrottling = 2;
        this.concurrentMergesCeilLimitForThrottling = maxConcurrentMerges * 2;
        assert concurrentMergesFloorLimitForThrottling <= concurrentMergesCeilLimitForThrottling;
        this.availableDiskSpacePeriodicMonitor = startDiskSpaceMonitoring(
            threadPool,
            nodeEnvironment.dataPaths(),
            clusterSettings,
            (availableDiskSpaceByteSize) -> this.queuedMergeTasks.updateBudget(availableDiskSpaceByteSize.getBytes())
        );
    }

    boolean submitMergeTask(MergeTask mergeTask) {
        assert mergeTask.hasStartedRunning() == false;
        // first enqueue the runnable that runs exactly one merge task (the smallest it can find)
        if (enqueueMergeTaskExecution() == false) {
            // if the thread pool cannot run the merge, just abort it
            mergeTask.abort();
            return false;
        } else {
            if (mergeTask.supportsIOThrottling()) {
                // count enqueued merge tasks that support IO auto throttling, and maybe adjust IO rate for all
                int currentTaskCount = ioThrottledMergeTasksCount.incrementAndGet();
                targetIORateBytesPerSec.update(
                    currentTargetIORateBytesPerSec -> newTargetIORateBytesPerSec(
                        currentTargetIORateBytesPerSec,
                        currentTaskCount,
                        concurrentMergesFloorLimitForThrottling,
                        concurrentMergesCeilLimitForThrottling
                    ),
                    (prevTargetIORateBytesPerSec, newTargetIORateBytesPerSec) -> {
                        // it's OK to have this method update merge tasks concurrently, with different targetMBPerSec values,
                        // as it's not important that all merge tasks are throttled to the same IO rate at all time.
                        // For performance reasons, we don't synchronize the updates to targetMBPerSec values with the update of running
                        // merges.
                        if (prevTargetIORateBytesPerSec != newTargetIORateBytesPerSec) {
                            runningMergeTasks.forEach(runningMergeTask -> {
                                if (runningMergeTask.supportsIOThrottling()) {
                                    runningMergeTask.setIORateLimit(newTargetIORateBytesPerSec);
                                }
                            });
                        }
                    }
                );
            }
            // then enqueue the merge task proper
            enqueueMergeTask(mergeTask);
            return true;
        }
    }

    void reEnqueueBackloggedMergeTask(MergeTask mergeTask) {
        assert mergeTask.hasStartedRunning() == false;
        enqueueMergeTask(mergeTask);
    }

    private void enqueueMergeTask(MergeTask mergeTask) {
        // To ensure that for a given merge onMergeQueued is called before onMergeAborted or onMergeCompleted, we call onMergeQueued
        // before adding the merge task to the queue. Adding to the queue should not fail.
        mergeEventListeners.forEach(l -> l.onMergeQueued(mergeTask.getOnGoingMerge(), mergeTask.getMergeMemoryEstimateBytes()));
        boolean added = queuedMergeTasks.enqueue(mergeTask);
        assert added;
    }

    public boolean allDone() {
        return queuedMergeTasks.isQueueEmpty() && runningMergeTasks.isEmpty() && ioThrottledMergeTasksCount.get() == 0L;
    }

    public boolean isMergingBlockedDueToInsufficientDiskSpace() {
        return availableDiskSpacePeriodicMonitor.isScheduled() && queuedMergeTasks.queueHeadIsOverTheAvailableBudget();
    }

    /**
     * Enqueues a runnable that executes exactly one merge task, the smallest that is runnable at some point in time.
     * A merge task is not runnable if its scheduler already reached the configured max-allowed concurrency level.
     */
    private boolean enqueueMergeTaskExecution() {
        try {
            executorService.execute(() -> {
                // one such runnable always executes a SINGLE merge task from the queue
                // this is important for merge queue statistics, i.e. the executor's queue size represents the current amount of merges
                while (true) {
                    PriorityBlockingQueueWithBudget<MergeTask>.ElementWithReleasableBudget smallestMergeTaskWithReleasableBudget;
                    try {
                        // Will block if there are backlogged merges until they're enqueued again
                        // (for e.g. if the per-shard concurrent merges count limit is reached).
                        // Will also block if there is insufficient budget (i.e. estimated available disk space
                        // for the smallest merge task to run to completion)
                        smallestMergeTaskWithReleasableBudget = queuedMergeTasks.take();
                        if (smallestMergeTaskWithReleasableBudget == null) {
                            // the merge task that this execution was submitted for was aborted without being taken, see
                            // abortQueuedMergeTasks and abortBackloggedMergeTasks, so there is nothing left for it to run
                            break;
                        }
                    } catch (InterruptedException e) {
                        // An active worker thread has been interrupted while waiting for backlogged merges to be re-enqueued.
                        // In this case, we terminate the worker thread promptly and forget about the backlogged merges.
                        // It is OK to forget about merges in this case, because active worker threads are only interrupted
                        // when the node is shutting down, in which case in-memory accounting of merging activity is not relevant.
                        // As part of {@link java.util.concurrent.ThreadPoolExecutor#shutdownNow()} the thread pool's work queue
                        // is also drained, so any queued merge tasks are also forgotten.
                        break;
                    }
                    try (var ignored = smallestMergeTaskWithReleasableBudget) {
                        MergeTask smallestMergeTask = smallestMergeTaskWithReleasableBudget.element();
                        // let the task's scheduler decide if it can actually run the merge task now
                        ThreadPoolMergeScheduler.Schedule schedule = smallestMergeTask.schedule();
                        if (schedule == RUN) {
                            runMergeTask(smallestMergeTask);
                            break;
                        } else if (schedule == ABORT) {
                            abortMergeTask(smallestMergeTask);
                            break;
                        } else {
                            assert schedule == BACKLOG;
                            // The merge task is backlogged by the merge scheduler, try to get the next smallest one.
                            // It's then the duty of the said merge scheduler to re-enqueue the backlogged merge task when
                            // itself decides that the merge task could be run. Note that it is possible that this merge
                            // task is re-enqueued and re-took before the budget hold-up here is released upon the next
                            // {@link PriorityBlockingQueueWithBudget#updateBudget} invocation.
                        }
                    }
                }
            });
            return true;
        } catch (Throwable t) {
            // cannot execute merges because the executor is shutting down
            assert t instanceof RejectedExecutionException;
            return false;
        }
    }

    private void runMergeTask(MergeTask mergeTask) {
        assert mergeTask.hasStartedRunning() == false;
        boolean added = runningMergeTasks.add(mergeTask);
        assert added : "starting merge task [" + mergeTask + "] registered as already running";
        try {
            if (mergeTask.supportsIOThrottling()) {
                mergeTask.setIORateLimit(targetIORateBytesPerSec.get());
            }
            mergeEventListeners.forEach(l -> l.onMergeStarted(mergeTask.getOnGoingMerge()));
            mergeTask.run();
        } finally {
            boolean removed = runningMergeTasks.remove(mergeTask);
            assert removed : "completed merge task [" + mergeTask + "] not registered as running";
            if (mergeTask.supportsIOThrottling()) {
                ioThrottledMergeTasksCount.decrementAndGet();
            }
            mergeEventListeners.forEach(l -> l.onMergeCompleted(mergeTask.getOnGoingMerge()));
        }
    }

    void abortMergeTask(MergeTask mergeTask) {
        assert mergeTask.hasStartedRunning() == false;
        assert runningMergeTasks.contains(mergeTask) == false;
        try {
            mergeTask.abort();
        } finally {
            if (mergeTask.supportsIOThrottling()) {
                ioThrottledMergeTasksCount.decrementAndGet();
            }
            mergeEventListeners.forEach(l -> l.onMergeAborted(mergeTask.getOnGoingMerge()));
        }
    }

    private void abortMergeTasks(Collection<MergeTask> mergeTasks) {
        if (mergeTasks != null && mergeTasks.isEmpty() == false) {
            for (var mergeTask : mergeTasks) {
                abortMergeTask(mergeTask);
            }
        }
    }

    /// Removes all [MergeTask]s that match the predicate from the queue, and aborts them. The thread pool executions that were
    /// submitted for the removed merge tasks are cancelled, so that they do not wait in the thread pool for other merge tasks.
    ///
    /// @param predicate the predicate to filter merge tasks to be aborted
    void abortQueuedMergeTasks(Predicate<MergeTask> predicate) {
        final var queuedMergesToAbort = new HashSet<MergeTask>();
        final int removed = queuedMergeTasks.drainMatchingElementsTo(predicate, queuedMergesToAbort);
        if (removed > 0) {
            queuedMergeTasks.cancelTakes(removed);
            abortMergeTasks(queuedMergesToAbort);
        }
    }

    /// Removes one [MergeTask] that matches the predicate from the queue, if there is one, and aborts it. The thread pool execution
    /// that was submitted for the removed merge task is cancelled, so that it does not wait in the thread pool for other merge tasks.
    ///
    /// @param predicate the predicate to filter the merge task to be aborted
    /// @return whether a merge task was removed and aborted
    boolean abortQueuedMergeTask(Predicate<MergeTask> predicate) {
        final MergeTask mergeTask = queuedMergeTasks.removeFirstMatchingElement(predicate);
        if (mergeTask == null) {
            return false;
        }
        queuedMergeTasks.cancelTakes(1);
        abortMergeTask(mergeTask);
        return true;
    }

    /// Aborts a [MergeTask] that was backlogged by its scheduler, and so is not in the queue. The thread pool execution that was
    /// submitted for this merge task is cancelled, so that it does not wait in the thread pool for the task to be enqueued again.
    ///
    /// @param mergeTask a backlogged merge task, which must not be enqueued again
    void abortBackloggedMergeTask(MergeTask mergeTask) {
        queuedMergeTasks.cancelTakes(1);
        abortMergeTask(mergeTask);
    }

    /**
     * Start monitoring the available disk space, and update the available budget for running merge tasks
     * Note: this doesn't work correctly for nodes with multiple data paths, as it only considers the data path with the MOST
     * available disk space. In this case, merges will NOT be blocked for shards on data paths with insufficient available
     * disk space, as long as a single data path has enough available disk space to run merges for any shards that it stores
     * (i.e. multiple data path is not really supported when blocking merges due to insufficient available disk space
     * (but nothing blows up either, if using multiple data paths))
     */
    static AvailableDiskSpacePeriodicMonitor startDiskSpaceMonitoring(
        ThreadPool threadPool,
        NodeEnvironment.DataPath[] dataPaths,
        ClusterSettings clusterSettings,
        Consumer<ByteSizeValue> availableDiskSpaceUpdateConsumer
    ) {
        AvailableDiskSpacePeriodicMonitor availableDiskSpacePeriodicMonitor = new AvailableDiskSpacePeriodicMonitor(
            dataPaths,
            threadPool,
            clusterSettings.get(INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING),
            clusterSettings.get(INDICES_MERGE_DISK_HIGH_MAX_HEADROOM_SETTING),
            clusterSettings.get(INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING),
            availableDiskSpaceByteSize -> {
                if (availableDiskSpaceByteSize.equals(ByteSizeValue.MINUS_ONE)) {
                    // The merge executor is currently unaware of the available disk space because of an error.
                    // Merges are NOT blocked if the available disk space is insufficient.
                    availableDiskSpaceUpdateConsumer.accept(ByteSizeValue.ofBytes(Long.MAX_VALUE));
                } else {
                    availableDiskSpaceUpdateConsumer.accept(availableDiskSpaceByteSize);
                }
            }
        );
        if (availableDiskSpacePeriodicMonitor.isScheduled() == false) {
            // in case the disk space monitor starts off as disabled, then make sure that merging is NOT blocked
            // (in the other case, merging IS blocked until the first update for the available disk space)
            availableDiskSpaceUpdateConsumer.accept(ByteSizeValue.ofBytes(Long.MAX_VALUE));
        }
        // in case the settings are updated together (in the same PUT settings call), the consumer is invoked ONCE for the update
        // this avoids spurious computations based on a mix of old and new values, if there were separate consumers for each setting
        clusterSettings.addSettingsUpdateConsumer(
            INDICES_MERGE_DISK_HIGH_WATERMARK_SETTING,
            INDICES_MERGE_DISK_HIGH_MAX_HEADROOM_SETTING,
            availableDiskSpacePeriodicMonitor::setHighStageConfig
        );
        clusterSettings.addSettingsUpdateConsumer(
            INDICES_MERGE_DISK_CHECK_INTERVAL_SETTING,
            availableDiskSpacePeriodicMonitor::setCheckInterval
        );
        return availableDiskSpacePeriodicMonitor;
    }

    static class AvailableDiskSpacePeriodicMonitor implements Closeable {
        private static final Logger LOGGER = LogManager.getLogger(AvailableDiskSpacePeriodicMonitor.class);
        private final NodeEnvironment.DataPath[] dataPaths;
        private final ThreadPool threadPool;

        private record HighStageConfig(RelativeByteSizeValue watermark, ByteSizeValue maxHeadroom) {}

        private volatile HighStageConfig highStageConfig;

        private volatile TimeValue checkInterval;
        private final Consumer<ByteSizeValue> updateConsumer;
        private volatile boolean closed;
        private volatile Scheduler.Cancellable monitor;

        AvailableDiskSpacePeriodicMonitor(
            NodeEnvironment.DataPath[] dataPaths,
            ThreadPool threadPool,
            RelativeByteSizeValue highStageWatermark,
            ByteSizeValue highStageMaxHeadroom,
            TimeValue checkInterval,
            Consumer<ByteSizeValue> updateConsumer
        ) {
            this.dataPaths = dataPaths;
            this.threadPool = threadPool;
            this.highStageConfig = new HighStageConfig(highStageWatermark, highStageMaxHeadroom);
            this.checkInterval = checkInterval;
            this.updateConsumer = updateConsumer;
            this.closed = false;
            reschedule();
        }

        void setCheckInterval(TimeValue checkInterval) {
            this.checkInterval = checkInterval;
            reschedule();
        }

        void setHighStageConfig(RelativeByteSizeValue watermark, ByteSizeValue maxHeadroom) {
            this.highStageConfig = new HighStageConfig(watermark, maxHeadroom); // single volatile write
        }

        private synchronized void reschedule() {
            if (monitor != null) {
                monitor.cancel();
            }
            if (closed == false && checkInterval.duration() > 0) {
                // do an eager run,
                // in order to increase responsiveness in case the period is long and something blocks waiting for the first update
                threadPool.generic().execute(this::run);
                monitor = threadPool.scheduleWithFixedDelay(this::run, checkInterval, threadPool.generic());
            } else {
                monitor = null;
            }
        }

        boolean isScheduled() {
            return monitor != null && closed == false;
        }

        @Override
        public void close() throws IOException {
            closed = true;
            reschedule();
        }

        private void run() {
            if (closed) {
                return;
            }
            FsInfo.Path mostAvailablePath = null;
            IOException fsInfoException = null;
            for (NodeEnvironment.DataPath dataPath : dataPaths) {
                try {
                    FsInfo.Path fsInfo = getFSInfo(dataPath); // uncached
                    if (mostAvailablePath == null || mostAvailablePath.getAvailable().getBytes() < fsInfo.getAvailable().getBytes()) {
                        mostAvailablePath = fsInfo;
                    }
                } catch (IOException e) {
                    if (fsInfoException == null) {
                        fsInfoException = e;
                    } else {
                        fsInfoException.addSuppressed(e);
                    }
                }
            }
            if (fsInfoException != null) {
                LOGGER.warn("unexpected exception reading filesystem info", fsInfoException);
            }
            if (mostAvailablePath == null) {
                LOGGER.error("Cannot read filesystem info for node data paths " + Arrays.toString(dataPaths));
                updateConsumer.accept(ByteSizeValue.MINUS_ONE);
                return;
            }
            long mostAvailableDiskSpaceBytes = mostAvailablePath.getAvailable().getBytes();
            // read both settings together, in case they are both updated together, to avoid spurious computations based on an old/new pair
            HighStageConfig config = this.highStageConfig;
            mostAvailableDiskSpaceBytes -= getFreeBytesThreshold(mostAvailablePath.getTotal(), config.watermark(), config.maxHeadroom())
                .getBytes();
            // clamp available space to 0
            long maxMergeSizeLimit = Math.max(0L, mostAvailableDiskSpaceBytes);
            updateConsumer.accept(ByteSizeValue.ofBytes(maxMergeSizeLimit));
        }

        private static ByteSizeValue getFreeBytesThreshold(
            ByteSizeValue total,
            RelativeByteSizeValue watermark,
            ByteSizeValue maxHeadroom
        ) {
            // If bytes are given, they can be readily returned as free bytes.
            // If percentages are given, we need to calculate the free bytes.
            if (watermark.isAbsolute()) {
                return watermark.getAbsolute();
            }
            return ByteSizeValue.subtract(total, watermark.calculateValue(total, maxHeadroom));
        }
    }

    static class MergeTaskPriorityBlockingQueue extends PriorityBlockingQueueWithBudget<MergeTask> {
        private static final Logger LOGGER = LogManager.getLogger(MergeTaskPriorityBlockingQueue.class);

        MergeTaskPriorityBlockingQueue() {
            // by default, start with 0 budget (so takes on this queue will always block until the first {@link #updateBudget} is invoked)
            // use the estimated *remaining* merge size as the budget function so that the disk space budget of elements is updated
            super(MergeTask::estimatedRemainingMergeSize, 0L);
        }

        // exposed for tests
        long getAvailableBudget() {
            return super.availableBudget;
        }

        // exposed for tests
        MergeTask peekQueue() {
            return enqueuedByBudget.peek().v1();
        }

        @Override
        void postBudgetUpdate() {
            assert super.lock.isHeldByCurrentThread();
            Tuple<MergeTask, Long> head = enqueuedByBudget.peek();
            if (head != null && head.v2() > availableBudget) {
                LOGGER.warn(
                    String.format(
                        Locale.ROOT,
                        "There are merge tasks enqueued but there's insufficient disk space available to execute them "
                            + "(the smallest merge task requires [%d] bytes, but the available disk space is only [%d] bytes)",
                        head.v2(),
                        availableBudget
                    )
                );
                if (LOGGER.isDebugEnabled()) {
                    if (unreleasedBudgetPerElement.isEmpty()) {
                        LOGGER.debug(
                            String.format(
                                Locale.ROOT,
                                "There are no merge tasks currently running, "
                                    + "but there are [%d] enqueued ones that are blocked because of insufficient disk space "
                                    + "(the smallest merge task requires [%d] bytes, but the available disk space is only [%d] bytes)",
                                enqueuedByBudget.size(),
                                head.v2(),
                                availableBudget
                            )
                        );
                    } else {
                        StringBuilder messageBuilder = new StringBuilder();
                        messageBuilder.append("The following merge tasks are currently running [");
                        for (var runningMergeTask : super.unreleasedBudgetPerElement.entrySet()) {
                            messageBuilder.append(runningMergeTask.getKey().element().toString());
                            messageBuilder.append(" with disk space budgets in bytes ").append(runningMergeTask.getValue()).append(" , ");
                        }
                        messageBuilder.delete(messageBuilder.length() - 3, messageBuilder.length());
                        messageBuilder.append("], and there are [")
                            .append(enqueuedByBudget.size())
                            .append("] additional enqueued ones that are blocked because of insufficient disk space");
                        messageBuilder.append(" (the smallest merge task requires [")
                            .append(head.v2())
                            .append("] bytes, but the available disk space is only [")
                            .append(availableBudget)
                            .append("] bytes)");
                        LOGGER.debug(messageBuilder.toString());
                    }
                }
            }
        }
    }

    /**
     * Similar to a regular priority queue, but the {@link #take()} operation will also block if the smallest element
     * (according to the specified "budget" function) is larger than an updatable limit budget.
     */
    static class PriorityBlockingQueueWithBudget<E> {
        private final ToLongFunction<? super E> budgetFunction;
        protected final PriorityQueue<Tuple<E, Long>> enqueuedByBudget;
        protected final IdentityHashMap<ElementWithReleasableBudget, Budgets> unreleasedBudgetPerElement;
        private final ReentrantLock lock;
        private final Condition elementAvailable;
        protected long availableBudget;
        // the number of blocked or future take calls that return null instead of blocking, see cancelTakes
        private int cancelledTakes;

        PriorityBlockingQueueWithBudget(ToLongFunction<? super E> budgetFunction, long initialAvailableBudget) {
            this.budgetFunction = budgetFunction;
            this.enqueuedByBudget = new PriorityQueue<>(64, Comparator.comparingLong(Tuple::v2));
            this.unreleasedBudgetPerElement = new IdentityHashMap<>();
            this.lock = new ReentrantLock();
            this.elementAvailable = lock.newCondition();
            this.availableBudget = initialAvailableBudget;
        }

        boolean enqueue(E e) {
            final ReentrantLock lock = this.lock;
            lock.lock();
            try {
                enqueuedByBudget.offer(new Tuple<>(e, budgetFunction.applyAsLong(e)));
                elementAvailable.signal();
            } finally {
                lock.unlock();
            }
            return true;
        }

        /**
         * Dequeues the smallest element (according to the specified "budget" function) if its budget is below the available limit.
         * This method invocation blocks if the queue is empty or the element's budget is above the available limit.
         * If a take has been cancelled by {@link #cancelTakes}, then this method returns null instead of blocking.
         */
        ElementWithReleasableBudget take() throws InterruptedException {
            final ReentrantLock lock = this.lock;
            lock.lockInterruptibly();
            try {
                Tuple<E, Long> head;
                // blocks until the smallest budget element fits the currently available budget
                while ((head = enqueuedByBudget.peek()) == null || head.v2() > availableBudget) {
                    if (cancelledTakes > 0) {
                        cancelledTakes--;
                        return null;
                    }
                    elementAvailable.await();
                }
                head = enqueuedByBudget.poll();
                // deducts and holds up that element's budget from the available budget
                return newElementWithReleasableBudget(head.v1(), head.v2());
            } finally {
                lock.unlock();
            }
        }

        /// Removes the elements that match the predicate from the queue and adds them to the collection.
        int drainMatchingElementsTo(Predicate<E> predicate, Collection<? super E> c) {
            int removed = 0;
            final ReentrantLock lock = this.lock;
            lock.lock();
            try {
                for (Iterator<Tuple<E, Long>> iterator = enqueuedByBudget.iterator(); iterator.hasNext();) {
                    E item = iterator.next().v1();
                    if (predicate.test(item)) {
                        iterator.remove();
                        c.add(item);
                        removed++;
                    }
                }
                return removed;
            } finally {
                lock.unlock();
            }
        }

        /// Removes the first element found that matches the predicate from the queue, and returns it, or returns null if none does.
        @Nullable
        E removeFirstMatchingElement(Predicate<E> predicate) {
            final ReentrantLock lock = this.lock;
            lock.lock();
            try {
                for (Iterator<Tuple<E, Long>> iterator = enqueuedByBudget.iterator(); iterator.hasNext();) {
                    E item = iterator.next().v1();
                    if (predicate.test(item)) {
                        iterator.remove();
                        return item;
                    }
                }
                return null;
            } finally {
                lock.unlock();
            }
        }

        /// Cancels the given number of calls to [#take()]: instead of blocking until an element is available, each of them returns null.
        /// Each call to `take()` expects to receive one element, so this must be called for each element that will never be taken,
        /// such as one that was removed from the queue or will never be enqueued again.
        void cancelTakes(int count) {
            assert count > 0 : count;
            final ReentrantLock lock = this.lock;
            lock.lock();
            try {
                cancelledTakes += count;
                elementAvailable.signalAll();
            } finally {
                lock.unlock();
            }
        }

        /**
         * Updates the available budged given the passed-in argument, from which it deducts the budget hold up by taken elements
         * that are still in use. The elements budget is also updated by re-applying the budget function.
         * The newly updated budget is used to potentially block {@link #take()} operations if the smallest-budget enqueued element
         * is over this newly computed available budget.
         */
        void updateBudget(long availableBudget) {
            final ReentrantLock lock = this.lock;
            lock.lock();
            try {
                this.availableBudget = availableBudget;
                // updates the budget of enqueued elements (and possibly reorders the priority queue)
                updateBudgetOfEnqueuedElementsAndReorderQueue();
                // update the budget of dequeued, but still in-use elements (these are the elements that are consuming budget)
                unreleasedBudgetPerElement.replaceAll((e, v) -> v.updateBudgetEstimation(budgetFunction.applyAsLong(e.element())));
                // the available budget is decreased by the budget of still in-use elements (dequeued elements that are still in-use)
                this.availableBudget -= unreleasedBudgetPerElement.values()
                    .stream()
                    .mapToLong(i -> i.latestBudgetEstimationForElement)
                    .sum();
                elementAvailable.signalAll();
                postBudgetUpdate();
            } finally {
                lock.unlock();
            }
        }

        void postBudgetUpdate() {
            assert lock.isHeldByCurrentThread();
        }

        private void updateBudgetOfEnqueuedElementsAndReorderQueue() {
            assert this.lock.isHeldByCurrentThread();
            int queueSizeBefore = enqueuedByBudget.size();
            var it = enqueuedByBudget.iterator();
            List<Tuple<E, Long>> elementsToReorder = new ArrayList<>();
            while (it.hasNext()) {
                var elementWithBudget = it.next();
                Long previousBudget = elementWithBudget.v2();
                long latestBudget = budgetFunction.applyAsLong(elementWithBudget.v1());
                if (previousBudget.equals(latestBudget) == false) {
                    // the budget (estimation) of an enqueued element has changed
                    // this element will be reordered by removing and reinserting using the latest budget (estimation)
                    it.remove();
                    elementsToReorder.add(new Tuple<>(elementWithBudget.v1(), latestBudget));
                }
            }
            // reinsert elements based on the latest budget (estimation)
            for (var reorderedElement : elementsToReorder) {
                enqueuedByBudget.offer(reorderedElement);
            }
            assert queueSizeBefore == enqueuedByBudget.size();
        }

        boolean isQueueEmpty() {
            return enqueuedByBudget.isEmpty();
        }

        boolean queueHeadIsOverTheAvailableBudget() {
            var head = enqueuedByBudget.peek();
            return head != null && head.v2() > availableBudget;
        }

        int queueSize() {
            return enqueuedByBudget.size();
        }

        private ElementWithReleasableBudget newElementWithReleasableBudget(E element, long budget) {
            ElementWithReleasableBudget elementWithReleasableBudget = new ElementWithReleasableBudget(element);
            assert this.lock.isHeldByCurrentThread();
            // the taken element holds up some budget
            var prev = this.unreleasedBudgetPerElement.put(elementWithReleasableBudget, new Budgets(budget, budget, this.availableBudget));
            assert prev == null;
            this.availableBudget -= budget;
            assert this.availableBudget >= 0L;
            return elementWithReleasableBudget;
        }

        private void release(ElementWithReleasableBudget elementWithReleasableBudget) {
            final ReentrantLock lock = this.lock;
            lock.lock();
            try {
                assert elementWithReleasableBudget.isClosed() == false;
                // when the taken element is not used anymore, it will not influence subsequent computations for available budget,
                // but its allotted budget is not yet released
                var val = unreleasedBudgetPerElement.remove(elementWithReleasableBudget);
                assert val != null;
            } finally {
                lock.unlock();
            }
        }

        private boolean isReleased(ElementWithReleasableBudget elementWithReleasableBudget) {
            return unreleasedBudgetPerElement.containsKey(elementWithReleasableBudget) == false;
        }

        class ElementWithReleasableBudget implements Releasable {
            private final E element;

            private ElementWithReleasableBudget(E element) {
                this.element = element;
            }

            /**
             * Must be invoked when the caller is done with the element that it previously took from the queue.
             * The budget it's holding is not immediately released, but the next time {@link #updateBudget(long)}
             * is invoked this element's budget won't deduct from the total available.
             */
            @Override
            public void close() {
                PriorityBlockingQueueWithBudget.this.release(this);
            }

            boolean isClosed() {
                return PriorityBlockingQueueWithBudget.this.isReleased(this);
            }

            E element() {
                return element;
            }
        }

        record Budgets(long initialBudgetEstimationForElement, long latestBudgetEstimationForElement, long initialTotalAvailableBudget) {
            Budgets updateBudgetEstimation(long latestBudgetEstimationForElement) {
                return new Budgets(
                    this.initialBudgetEstimationForElement,
                    latestBudgetEstimationForElement,
                    this.initialTotalAvailableBudget
                );
            }
        }
    }

    private static long newTargetIORateBytesPerSec(
        long currentTargetIORateBytesPerSec,
        int currentlySubmittedIOThrottledMergeTasks,
        int concurrentMergesFloorLimitForThrottling,
        int concurrentMergesCeilLimitForThrottling
    ) {
        final long newTargetIORateBytesPerSec;
        if (currentlySubmittedIOThrottledMergeTasks < concurrentMergesFloorLimitForThrottling
            && currentTargetIORateBytesPerSec > MIN_IO_RATE.getBytes()) {
            // decrease target IO rate by 10% (capped)
            newTargetIORateBytesPerSec = Math.max(
                MIN_IO_RATE.getBytes(),
                currentTargetIORateBytesPerSec - currentTargetIORateBytesPerSec / 10L
            );
            logger.debug("Decreasing target IO rate for merges to {}", newTargetIORateBytesPerSec);
        } else if (currentlySubmittedIOThrottledMergeTasks > concurrentMergesCeilLimitForThrottling
            && currentTargetIORateBytesPerSec < MAX_IO_RATE.getBytes()) {
                // increase target IO rate by 20% (capped)
                newTargetIORateBytesPerSec = Math.min(
                    MAX_IO_RATE.getBytes(),
                    currentTargetIORateBytesPerSec + currentTargetIORateBytesPerSec / 5L
                );
                logger.debug("Increasing target IO rate for merges to {}", newTargetIORateBytesPerSec);
            } else {
                newTargetIORateBytesPerSec = currentTargetIORateBytesPerSec;
            }
        return newTargetIORateBytesPerSec;
    }

    static class AtomicIORate {
        private final AtomicLong ioRate;

        AtomicIORate(long initialIORate) {
            ioRate = new AtomicLong(initialIORate);
        }

        long get() {
            return ioRate.get();
        }

        // Exactly like {@link AtomicLong#updateAndGet} but calls the consumer rather than return the new (updated) value.
        // The consumer receives both the previous and the updated values (which can be equal).
        void update(LongUnaryOperator updateFunction, AtomicIORate.UpdateConsumer updateConsumer) {
            long prev = ioRate.get(), next = 0L;
            for (boolean haveNext = false;;) {
                if (haveNext == false) next = updateFunction.applyAsLong(prev);
                if (ioRate.weakCompareAndSetVolatile(prev, next)) {
                    updateConsumer.accept(prev, next);
                    return;
                }
                haveNext = (prev == (prev = ioRate.get()));
            }
        }

        @FunctionalInterface
        interface UpdateConsumer {
            void accept(long prev, long next);
        }
    }

    public boolean usingMaxTargetIORateBytesPerSec() {
        return MAX_IO_RATE.getBytes() == targetIORateBytesPerSec.get();
    }

    public void registerMergeEventListener(MergeEventListener consumer) {
        mergeEventListeners.add(consumer);
    }

    // exposed for tests
    Set<MergeTask> getRunningMergeTasks() {
        return runningMergeTasks;
    }

    // exposed for tests
    int getMergeTasksQueueLength() {
        return queuedMergeTasks.queueSize();
    }

    // exposed for tests
    long getDiskSpaceAvailableForNewMergeTasks() {
        return queuedMergeTasks.getAvailableBudget();
    }

    // exposed for tests and stats
    long getTargetIORateBytesPerSec() {
        return targetIORateBytesPerSec.get();
    }

    public int getMaxConcurrentMerges() {
        return maxConcurrentMerges;
    }

    @Override
    public void close() throws IOException {
        availableDiskSpacePeriodicMonitor.close();
    }
}
