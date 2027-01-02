/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.compute.operator.exchange.ExchangeBuffer;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SliceRunReader;
import org.elasticsearch.compute.spill.SpillCompletion;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A parallel version of {@link HashAggregationOperator} that partitions the aggregation state so
 * many workers can build and combine it concurrently.
 *
 * <p>Aggregation runs in two phases. In the first phase, incoming pages are queued on an input
 * exchange and workers compete to drain it, each aggregating the pages it processes into its own
 * private {@link HashAggregationOperator}. Whenever a worker's state exceeds its key-count or
 * memory threshold, the worker splits that state into partitions and hands them off to a shared
 * registry. After the last input page has been processed, every worker performs one final split.
 *
 * <p>The second phase begins once all workers have completed their final split. Workers claim
 * partitions from the registry, merge the slices of that partition produced by all the splits,
 * and emit the resulting pages to an output exchange, where the driver picks them up.
 *
 * <p>Known limitations: the exchanges are sized and throttled by page count rather than by bytes,
 * which causes unnecessary yields and reschedules. Increasing {@link #pagesPerWorker} mitigates
 * this at the cost of buffering more memory. The emit phase now can dump the entire partition
 * to the exchange instead checking the capacity for every emit.
 *
 * <p>The same partitioning spills large aggregations to disk without sorting keys, reusing the
 * two-phase flow above, when the driver's query has a {@link QueryScope} that spills and every key
 * and state family of the aggregation has a partition codec. Such an operator is shaped as it is
 * without a scope, with the same workers, queues and thresholds, until its registry is armed: the
 * driver hands a page over as it does without a scope and then asks the scope, once a page: one
 * count read without a lock and the scope's question, with the page's rows for what waits. While the
 * generations alone are under the scope's own-state minimum it also sizes one page in sixteen, and
 * reads a word from each worker about its batch while the rest is under that minimum: a word the
 * worker keeps in a field of its own, one write a page that no other worker shares. Armed, it takes
 * the bounds of
 * {@link PartitionedHashAggregations.Armed}: fewer workers hash and fewer pages wait for them and
 * for the driver when the budget is small for the pages, and a worker splits at a share of the
 * budget. In the first phase, once the armed registry
 * holds the own-state minimum and the query crosses its budget, a split generation is written to a
 * slice run instead of being kept in memory, received partitioned blocks are admitted by the same
 * rule as they arrive, and the workers' split threshold rises to a share of the budget. In the
 * second phase, a worker claiming a partition restores its spilled slices a bounded number at a
 * time, combines them with the resident ones one generation at a time, and emits as usual; a
 * restore that has not landed parks the worker, which the landing reschedules. Only the slices of
 * the partitions being merged are in memory, so peak memory is bounded by those partitions rather
 * than by the whole aggregation.
 */
public final class ParallelHashAggregationOperator implements Operator {
    public static final int PAGE_PER_WORKER = 10;
    public static final int MAX_WORKERS = 32;

    /** The driver's context, not the workers' child contexts. Worker tasks meter their CPU time into it. */
    private final DriverContext driverContext;
    private final Executor executor;
    /** The keys a worker's hash is sized for before its first page, unless the registry is armed by then. */
    private final int preallocatedKeys;
    /** The driver's, as the two below: the configured count until the registry is armed, then its bound. */
    private int pagesPerWorker;
    /** How many of the workers take input: all of them until the registry is armed. */
    private int activeWorkers;

    private final Worker[] workers;
    private final AtomicInteger scheduledOrRunningWorkers = new AtomicInteger();

    private final ExchangeBuffer in;
    /** The buffer's own capacity until the registry is armed; then what the driver lets wait, which may be less. */
    private int inputCapacity;
    /** The driver's: whether it asks, with a page, if the registry is to be armed. False without a scope that spills. */
    private boolean askToArm;
    /** The pages the driver hands over for each one it sizes, while it sizes any: see {@link #pageBytes}. */
    static final int PAGES_PER_SIZING = 16;
    /** The driver's: the bytes a row took in the last page it sized, zero before the first; see {@link #pageBytes}. */
    private long rowBytes;
    /** The driver's: the pages handed over since it sized one, up to {@link #PAGES_PER_SIZING}. */
    private int pagesSinceSized;
    /** The driver's: the pages it sized, for tests. */
    private long pagesSized;
    /** The driver's: the bounds of the armed registry, null until then and without a scope that spills. */
    @Nullable
    private PartitionedHashAggregations.Armed armed;
    /** Set by the driver that waits for room in the input; the worker whose poll makes it signals progress. */
    private volatile boolean inputWanted;
    /** Set by a worker that found the output at its armed bound; the driver's poll that makes room reschedules. */
    private volatile boolean outputWanted;
    private int lastPendingPages = 0;
    private boolean finishCalled = false;

    private final AtomicInteger pendingSplits;
    /** Set once every worker's last split and every generation's write are done: nothing is admitted after it. */
    private final AtomicBoolean phaseTwo = new AtomicBoolean();
    private final SubscribableListener<Void> splitsDone = new SubscribableListener<>();

    private final ExchangeBuffer out;
    private IsBlockedResult blocked = NOT_BLOCKED;
    /**
     * Completed and replaced whenever a parked worker could move again, a restore landed or a task was rejected, so
     * that the driver, which then helps inline, never sleeps on output a rejected worker will not produce.
     */
    private volatile SubscribableListener<Void> progress = new SubscribableListener<>();

    private final PartitionedHashAggregations partitions;
    private final FailureCollector failureCollector = new FailureCollector();

    private volatile boolean operatorClosed = false;

    private long addInputNanos;
    private long addInputInlineCount;
    private long addInputInlineRows;
    private long addInputInlineNanos;
    private int partitionedBlocksReceived;
    private long finishNanos;
    private long inlineEmitCount;
    private long inlineEmitRows;
    private long inlineEmitNanos;
    private final AtomicReferenceArray<WorkerStatus> workerStatuses;

    public ParallelHashAggregationOperator(HashAggregationOperator.ParallelConfig config, HashAggregationOperator operator) {
        DriverContext mainDriverContext = operator.driverContext;
        QueryScope scope = mainDriverContext.queryScope();
        boolean maySpill = scope != null && scope.spillEnabled() && operator.partitionCodecs();
        // the configured shape, whatever the scope: its budget bounds an operator only once the registry is armed
        final int numWorkers = Math.clamp(config.numWorkers(), 1, MAX_WORKERS);
        this.pagesPerWorker = Math.max(1, config.pagesPerWorker());
        this.activeWorkers = numWorkers;
        this.driverContext = mainDriverContext;
        this.executor = config.executor();
        this.inputCapacity = numWorkers * pagesPerWorker;
        this.in = new ExchangeBuffer(inputCapacity);
        this.out = new ExchangeBuffer(inputCapacity);
        this.preallocatedKeys = config.partitionKeysThreshold();
        this.workers = new Worker[numWorkers];
        this.workerStatuses = new AtomicReferenceArray<>(numWorkers + 1);
        this.partitions = maySpill
            ? newSpillingRegistry(mainDriverContext, operator, operator.configured(config, numWorkers, pagesPerWorker))
            : newRegistry(mainDriverContext);
        this.askToArm = maySpill;
        this.pendingSplits = new AtomicInteger(numWorkers);
        boolean success = false;
        try {
            // TODO: this is serial, but can be done in the background thread if the hash operator has its own
            if (operator.blockHash.numKeys() > 0) {
                long startNanos = System.nanoTime();
                if (askToArm) {
                    // the promoted operator's batch is this one's own state until it is split
                    armIfDue(operator.estimatedBytesForPartitioning(), operator.blockHash.numKeys(), 0);
                }
                partitions.split(mainDriverContext.breaker(), operator);
                long endNanos = System.nanoTime();
                workerStatuses.set(
                    numWorkers,
                    new WorkerStatus((HashAggregationOperator.Status) operator.status(), 1, endNanos - startNanos, 0, 0, 0, 0)
                );
            }
            for (int w = 0; w < numWorkers; w++) {
                workers[w] = new Worker(w, operator.spawnWorker());
            }
            try {
                for (PartitionedAggregationBlock block : operator.partitionedAggregationBlocks) {
                    admitReceived(block);
                }
            } finally {
                Releasables.close(operator.partitionedAggregationBlocks);
                operator.partitionedAggregationBlocks.clear();
            }
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(this::releaseWorkers, partitions);
            }
        }
    }

    /**
     * The registry of an aggregation that keeps every generation resident: one whose query does not spill, or with a
     * time series hash or an aggregator without a partition codec.
     */
    private static PartitionedHashAggregations newRegistry(DriverContext mainDriverContext) {
        return new PartitionedHashAggregations(mainDriverContext.blockFactory().parent().breaker());
    }

    /**
     * The registry of an aggregation that spills: the query's scope does and every key and state family has a partition
     * codec.
     */
    private PartitionedHashAggregations newSpillingRegistry(
        DriverContext mainDriverContext,
        HashAggregationOperator operator,
        PartitionedHashAggregations.Configured configured
    ) {
        var globalBreaker = mainDriverContext.blockFactory().parent().breaker();
        QueryScope scope = mainDriverContext.queryScope();
        // the origin is closed by then, and builds the decoder from its configuration alone, as it builds a worker
        return new PartitionedHashAggregations(
            globalBreaker,
            scope,
            mainDriverContext,
            operator::spawnWorker,
            configured,
            this::batchBytes,
            new Events()
        );
    }

    /**
     * What the workers' batches hold between them, as each last said: the driver's to sum, when its question needs it,
     * see {@link PartitionedHashAggregations#armIfDue}.
     */
    private long batchBytes() {
        long bytes = 0;
        for (Worker worker : workers) {
            // the promoted batch is asked about before the workers are built
            if (worker != null) {
                bytes += worker.batchBytes;
            }
        }
        return bytes;
    }

    /**
     * The bounds in force once the registry is armed, null until then: the operator is then as configured.
     */
    @Nullable
    PartitionedHashAggregations.Armed armed() {
        return armed;
    }

    /**
     * The shape in force, for tests: the workers that take input and the pages that wait for each, the pages that wait
     * for the workers and for the driver, and the memory and the keys each worker splits at.
     */
    record Shape(
        int workers,
        int pagesPerWorker,
        int inputPages,
        int outputPages,
        List<Long> splitThresholds,
        List<Integer> keysThresholds
    ) {}

    Shape shape() {
        List<Long> splitThresholds = new ArrayList<>(workers.length);
        List<Integer> keysThresholds = new ArrayList<>(workers.length);
        for (Worker worker : workers) {
            splitThresholds.add(worker.op.partitioningMemoryThreshold());
            keysThresholds.add(worker.op.partitioningRowThreshold());
        }
        // the output's own capacity is the configured count, which the pages per worker still are until the arming
        int outputPages = armed == null ? workers.length * pagesPerWorker : armed.outputPages();
        return new Shape(activeWorkers, pagesPerWorker, inputCapacity, outputPages, splitThresholds, keysThresholds);
    }

    /**
     * The driver's one question with a page under a query that spills, until the answer is yes: whether the registry
     * is to be armed. The bounds hold from then on: for the driver here, and for a worker when it hears, which is here
     * for one no task holds and before its next page for the others.
     *
     * @param unsplitBytes what the operator holds that the registry does not yet, and {@code unsplitKeys} its keys
     * @param waitingBytes about what the pages that wait in the input hold
     */
    private void armIfDue(long unsplitBytes, long unsplitKeys, long waitingBytes) {
        PartitionedHashAggregations.Armed armed = partitions.armIfDue(unsplitBytes, unsplitKeys, waitingBytes);
        if (armed == null) {
            return;
        }
        askToArm = false;
        this.armed = armed;
        activeWorkers = armed.workers();
        pagesPerWorker = armed.pagesPerWorker();
        inputCapacity = activeWorkers * pagesPerWorker;
        for (Worker worker : workers) {
            // the promoted operator's split arms before the workers are built
            if (worker != null && worker.tryLock()) {
                try {
                    worker.arm();
                } finally {
                    worker.unlock();
                }
            }
        }
    }

    /**
     * What the registry's writes and restores report, from codec and I/O threads.
     */
    private final class Events implements PartitionedHashAggregations.Events {
        @Override
        public void generationPublished() {
            maybeStartPhaseTwo();
            if (phaseTwo.get() == false) {
                // a parked worker resumes with the input the write's slot held back
                for (Worker worker : workers) {
                    scheduleWorker(worker);
                }
            }
        }

        @Override
        public void restoreLanded() {
            signalProgress();
        }

        @Override
        public void failed(Exception e) {
            if (operatorClosed) {
                return;
            }
            fail(e);
        }
    }

    /**
     * A failure of a worker's task, a write or a restore: whatever the driver waits on is completed, the progress
     * signal too, which is all the driver of an armed registry waits on while the input is at its bound.
     */
    private void fail(Exception e) {
        failureCollector.unwrapAndCollect(e);
        in.finish(true);
        out.finish(true);
        splitsDone.onResponse(null);
        signalProgress();
    }

    /**
     * Admits a received partitioned block to the registry as it arrives; while its write is pending the operator takes
     * no input and the driver waits on it.
     */
    private void admitReceived(PartitionedAggregationBlock block) {
        partitionedBlocksReceived++;
        if (askToArm) {
            armIfDue(block.ramBytesUsed(), block.getPositionCount(), 0);
        }
        partitions.addPartitionedBlock(block);
        if (partitions.pendingReceivedWrites() > 0) {
            blocked = new IsBlockedResult(partitions.receivedWritesIdle(), "spilling a received partition");
        }
    }

    /**
     * The driver's question, and the driver's alone: once the registry is armed the answer has effects. It schedules
     * the workers, may drain the input on the calling thread and sets what the driver waits on.
     */
    @Override
    public boolean needsInput() {
        // a registry that is not armed bounds nothing: input is taken anytime, as without a query scope
        if (armed != null) {
            if (partitions.pendingReceivedWrites() > 0) {
                // a received partition is being written out; the driver waits on it through admitReceived's blocked result
                return false;
            }
            if (in.size() >= inputCapacity) {
                // a task rejected or a worker failing from here on signals progress, and the driver comes back
                SubscribableListener<Void> progressBefore = progress;
                IsBlockedResult backloggedWrite = backloggedWrite();
                if (backloggedWrite != null) {
                    // the workers are parked on a backlogged write and the input is full: wait for the write
                    blocked = anyOf(backloggedWrite, progressBefore);
                    return false;
                }
                // the workers are behind the source: what waits for them stays the count the budget was sized for, where
                // a registry that is not armed queues on. A task that finds its worker locked gives up, and the one
                // holding the lock looks at the input again once it lets go, so the page that filled it is not stranded
                for (int w = 0; w < activeWorkers; w++) {
                    scheduleWorker(workers[w]);
                }
                if (scheduledOrRunningWorkers.get() == 0) {
                    // the pool took none of them: this thread drains, as it does for a registry that is not armed
                    processInputPagesWithMainThread();
                }
                // the bound may be under the buffer's capacity, which the buffer's own listener is deaf to: the worker
                // whose poll makes room signals progress, and it looks for this after the poll
                inputWanted = true;
                // taken before the looks below, so that what happens after them completes it
                SubscribableListener<Void> progressNow = progress;
                if (in.size() >= inputCapacity) {
                    // A task the pool rejected signalled progress as it was rejected. With another still queued or
                    // running there is nothing for this thread to do until that one polls, ends or is rejected, each
                    // of which signals from here on: the signal as it stood before the rejection is done already and
                    // would bring the driver straight back, turn after turn. With none left the signal as it stood
                    // is the one to wait on: done, it sends the driver back to drain the input itself
                    blocked = new IsBlockedResult(
                        scheduledOrRunningWorkers.get() > 0 ? progressNow : progressBefore,
                        "waiting for the workers to take input"
                    );
                    return false;
                }
            }
        }
        return true;
    }

    @Override
    public void addInput(Page page) {
        long startNanos = System.nanoTime();
        if (failureCollector.hasFailure()) {
            page.close();
            throw ExceptionsHelper.convertToRuntime(failureCollector.getFailure());
        }
        if (page.getBlockCount() == 1 && page.getBlock(0) instanceof PartitionedAggregationBlock pb) {
            // the registry takes the block's keys and states; the page's close lets the emptied block go
            try {
                admitReceived(pb);
            } finally {
                page.close();
            }
            return;
        }
        // read while the page is this thread's: the pages that wait are taken to be as large as this one
        final long pageBytes = askToArm ? pageBytes(page) : 0;
        handOver(page);
        if (askToArm) {
            // after the page is queued: a failure while the workers take the bounds leaves it to the close. And after
            // the workers are scheduled for it: until the answer is yes the page goes to them as it does without a
            // scope, with nothing between its queueing and their tasks
            armIfDue(0, 0, in.size() * pageBytes);
            if (armed != null) {
                // the bounds hold from this page on: the workers are scheduled for it once more, by them
                schedule(in.size());
            }
        }
        addInputNanos += (System.nanoTime() - startNanos);
    }

    /**
     * About what the blocks of {@code page} hold: its rows, at the bytes a row took in the last page sized. A page is
     * sized, the bytes of its blocks summed, once in {@link #PAGES_PER_SIZING} while what waits decides something, see
     * {@link PartitionedHashAggregations#sizePages}, the first always, and the one that follows a refused decoder, see
     * {@link PartitionedHashAggregations#sizeNextPage}. Not every page: the sum reads each block,
     * vector and array of a page another thread built, and that alone has the driver later at its workers with every
     * page than one without a scope is. The scaling of {@link #schedule} then hands out more tasks that find their
     * worker taken, and where the driver hashes beside few workers the run is longer. The rows are the page's own.
     */
    private long pageBytes(Page page) {
        if (rowBytes == 0 || partitions.sizeNextPage() || (pagesSinceSized >= PAGES_PER_SIZING - 1 && partitions.sizePages())) {
            rowBytes = Math.max(1, Math.ceilDiv(SpillReplay.blockBytes(page), Math.max(1, page.getPositionCount())));
            pagesSinceSized = 0;
            pagesSized++;
        } else if (pagesSinceSized < PAGES_PER_SIZING) {
            pagesSinceSized++;
        }
        return page.getPositionCount() * rowBytes;
    }

    /** The pages the driver sized, see {@link #pageBytes}. */
    long pagesSized() {
        return pagesSized;
    }

    /**
     * Queues the page for the workers and schedules them, as an operator without a query scope does: the whole of what
     * happens to a page of one, and of one whose registry is not armed but for the question that follows.
     */
    private void handOver(Page page) {
        page.allowPassingToDifferentDriver();
        in.addPage(page);
        schedule(in.size());
    }

    private void schedule(int pendingPages) {
        // Avoid scheduling too many workers in quick succession to process only a few pages:
        // scale up when the backlog grows by half the pages-per-worker target, and reset the
        // baseline when it shrinks by a full target so scaling can resume.
        if (pendingPages - lastPendingPages >= pagesPerWorker / 2) {
            lastPendingPages = pendingPages;
            final int desiredWorkers = Math.min(Math.floorDiv(pendingPages, pagesPerWorker), activeWorkers);
            int extraWorkers = desiredWorkers - scheduledOrRunningWorkers.get();
            if (extraWorkers > 0) {
                for (int w = 0; extraWorkers > 0 && w < desiredWorkers; w++) {
                    if (scheduleWorker(workers[w])) {
                        --extraWorkers;
                    }
                }
            }
            final var blockedOnWriting = in.waitForWriting();
            if (blockedOnWriting.listener().isDone() == false) {
                blocked = blockedOnWriting;
                processInputPagesWithMainThread();
            }
        } else if (lastPendingPages - pendingPages >= pagesPerWorker) {
            // Reset after the pending-page decreases by pages-per-worker, allowing to scale up again.
            lastPendingPages = pendingPages;
        }
    }

    private void processInputPagesWithMainThread() {
        final long startNanos = System.nanoTime();
        final int startWorker = Randomness.get().nextInt(activeWorkers);
        final int halfCurrentSize = Math.ceilDiv(in.size(), 2);
        for (int i = 0; i < activeWorkers; i++) {
            final int w = (i + startWorker) % activeWorkers;
            final Worker worker = workers[w];
            if (worker.tryLock()) {
                try {
                    Page page;
                    // a backlogged write parks this thread's share too, as it parks the workers
                    while (in.size() >= halfCurrentSize && (page = worker.pollPage()) != null) {
                        addInputInlineRows += page.getPositionCount();
                        worker.processOnePage(page);
                    }
                } finally {
                    worker.unlock();
                }
                break;
            }
        }
        addInputInlineCount++;
        addInputInlineNanos += (System.nanoTime() - startNanos);
    }

    @Override
    public void finish() {
        long nanoStart = System.nanoTime();
        if (hasFailure() || finishCalled) {
            return;
        }
        finishCalled = true;
        in.finish(false);
        // no page is offered from here on: left set by a driver that found the input full, it would have the last
        // task of every round signal a driver that waits for the splits, or for output in phase two
        inputWanted = false;
        for (Worker worker : workers) {
            scheduleWorker(worker);
        }
        helpPhaseOne();
        finishNanos = System.nanoTime() - nanoStart;
    }

    /**
     * The driver thread's share of the end of phase one: drains and splits what the pool has not, unless the writes
     * are backlogged, and sets what the driver waits on: the next write when backlogged, the splits otherwise. Called
     * again from {@link #getOutput()} while phase two has not started, so that a rejecting pool does not stall it.
     */
    private void helpPhaseOne() {
        // the input has ended, and a registry is armed with a page or not at all: one that is not writes and restores
        // nothing, and the driver waits as it does without a query scope
        SubscribableListener<Void> progressBefore = armed == null ? null : progressSnapshot();
        for (Worker worker : workers) {
            if (worker.tryLock()) {
                try {
                    if (worker.splitLastInput == false && partitions.writesBacklogged() == false) {
                        Page page;
                        while ((page = worker.pollPage()) != null) {
                            worker.processOnePage(page);
                        }
                        // The input has ended and this thread found none of it left. Without an armed registry that is
                        // all a worker waits for, and it is split here, as upstream splits it, whatever the buffer says:
                        // the buffer does not say finished while another worker is half way through taking the last
                        // page, and a worker left for that would be left to a task the pool may reject, with nothing to
                        // bring this thread back. An armed registry may keep a worker from pages that wait, so its
                        // worker is asked
                        if (armed == null || (worker.lastSplitDue() && partitions.writesBacklogged() == false)) {
                            worker.splitLastInput();
                        }
                    }
                } finally {
                    worker.unlock();
                }
                // unfortunately, we have to reschedule as we might have taken over the background task turn
                scheduleWorker(worker);
            }
        }
        if (progressBefore == null) {
            // nothing is written or restored: the driver waits for the splits, and finishes in finish() what the pool
            // rejected
            blocked = new IsBlockedResult(splitsDone, "Waiting for splits");
            return;
        }
        // either way the driver also wakes on progress: a worker's task the pool rejected is for this thread to finish
        IsBlockedResult backloggedWrite = backloggedWrite();
        blocked = anyOf(backloggedWrite != null ? backloggedWrite : new IsBlockedResult(splitsDone, "Waiting for splits"), progressBefore);
    }

    /**
     * The wait of a driver that finds a generation waiting for a write slot, null when none does. The registry hands
     * the listener out with its look at the backlog: one asked for after the look could be the listener of a write
     * that never comes, when the writes in flight all ended in between, and the driver would sleep on it with its
     * workers idle and its input empty.
     */
    @Nullable
    private IsBlockedResult backloggedWrite() {
        SubscribableListener<Void> nextWrite = partitions.backloggedWriteDone();
        return nextWrite == null ? null : new IsBlockedResult(nextWrite, "waiting for a spilled generation's write");
    }

    @Override
    public boolean isFinished() {
        if (hasFailure()) {
            throw ExceptionsHelper.convertToRuntime(failureCollector.getFailure());
        }
        return out.isFinished();
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return out.isFinished() == false;
    }

    @Override
    public Page getOutput() {
        if (failureCollector.hasFailure()) {
            throw ExceptionsHelper.convertToRuntime(failureCollector.getFailure());
        }
        if (phaseTwo.get() == false) {
            if (finishCalled) {
                helpPhaseOne();
            }
            return null;
        }
        Page page = out.pollPage();
        if (page == null) {
            tryEmitOnePartitionInline();
            page = out.pollPage();
        }
        // after either poll: under a bound of a page, the page this thread emitted is the one that leaves room
        if (page != null && armed != null && outputWanted && out.size() < armed.outputPages()) {
            // room under the armed bound, which the output's own listener is deaf to, for the workers that found none
            outputWanted = false;
            for (Worker worker : workers) {
                scheduleWorker(worker);
            }
        }
        return page;
    }

    /**
     * The driver's share of phase two: every worker it can lock is moved, one that waits on a slice is left to the
     * landing and the pool, and the first partition emitted ends the pass. With nothing emitted the driver waits for
     * output or for progress signalled since the pass began, so that a slice landing or a task rejected during the
     * pass is not missed; the pool may reject a parked worker's task, and this thread is then the one to move it.
     */
    private void tryEmitOnePartitionInline() {
        final long startNanos = System.nanoTime();
        // nothing is admitted in phase two, so a registry that has not spilled by now restores nothing: no signal then
        SubscribableListener<Void> progressBefore = partitions.spilling() ? progressSnapshot() : null;
        boolean emitted = false;
        for (Worker worker : workers) {
            if (worker.tryLock() == false) {
                continue;
            }
            Worker.Step step;
            try {
                step = worker.advance();
            } finally {
                worker.unlock();
            }
            if (step == null) {
                continue;
            }
            if (step.waitFor() != null) {
                // the landing schedules the worker, as its own task has it. A task scheduled now would only find the
                // same wait, and one the pool rejects now would signal progress and bring this thread straight back
                // to a worker it cannot move, for as long as the restore takes
                step.waitFor().listener().addListener(ActionListener.running(() -> scheduleWorker(worker)));
                continue;
            }
            inlineEmitRows += step.rows();
            emitted = true;
            if (partitions.hasUncombinedPartitions()) {
                scheduleWorker(worker);
            }
            break;
        }
        if (emitted == false) {
            blocked = waitForOutputOrProgress(progressBefore);
        }
        inlineEmitCount++;
        inlineEmitNanos += (System.nanoTime() - startNanos);
    }

    /**
     * The progress signal as it stands, or null when the registry cannot spill: then no worker waits on a write or a
     * restore, and the driver waits as it does without a query scope, with no signal to take or to listen to.
     */
    @Nullable
    private SubscribableListener<Void> progressSnapshot() {
        return partitions.maySpill() ? progress : null;
    }

    private void signalProgress() {
        if (partitions.maySpill() == false) {
            return;
        }
        SubscribableListener<Void> signalled;
        synchronized (this) {
            signalled = progress;
            progress = new SubscribableListener<>();
        }
        signalled.onResponse(null);
    }

    /**
     * Output, or {@code progress} as it stood when the caller started looking: done already when something was
     * signalled meanwhile, so that the driver looks again rather than sleeping past it.
     */
    private IsBlockedResult waitForOutputOrProgress(@Nullable SubscribableListener<Void> progress) {
        return progress == null ? out.waitForReading() : anyOf(out.waitForReading(), progress);
    }

    /**
     * Whichever completes first: the result, or the signal.
     */
    private static IsBlockedResult anyOf(IsBlockedResult result, SubscribableListener<Void> signal) {
        return anyOf(result, signal, result.reason());
    }

    private static IsBlockedResult anyOf(IsBlockedResult result, SubscribableListener<Void> signal, String reason) {
        if (result.listener().isDone() || signal.isDone()) {
            return NOT_BLOCKED;
        }
        SubscribableListener<Void> either = new SubscribableListener<>();
        result.listener().addListener(ActionListener.running(() -> either.onResponse(null)));
        signal.addListener(ActionListener.running(() -> either.onResponse(null)));
        return new IsBlockedResult(either, reason);
    }

    /**
     * Phase two starts once every worker's last split is admitted and every generation's write is published; both
     * counters are checked after either reaches zero, so the last of the two starts it.
     */
    private void maybeStartPhaseTwo() {
        if (pendingSplits.get() == 0 && partitions.pendingWrites() == 0 && phaseTwo.compareAndSet(false, true)) {
            splitsDone.onResponse(null);
            for (Worker worker : workers) {
                scheduleWorker(worker);
            }
        }
    }

    @Override
    public IsBlockedResult isBlocked() {
        return blocked;
    }

    @Override
    public void close() {
        if (operatorClosed == false) {
            operatorClosed = true;
            in.finish(true);
            out.finish(true);
            Releasables.close(this::releaseWorkers, partitions);
        }
    }

    boolean hasFailure() {
        return failureCollector.hasFailure();
    }

    private void releaseWorkers() {
        Releasables.close(workers);
    }

    private boolean scheduleWorker(@Nullable Worker worker) {
        // a generation published while the constructor's initial split runs sees no workers yet
        if (worker != null && worker.scheduled.compareAndSet(false, true)) {
            scheduledOrRunningWorkers.incrementAndGet();
            executor.execute(new WorkerTask(worker));
            return true;
        } else {
            return false;
        }
    }

    final class WorkerTask extends AbstractRunnable {
        private final Worker worker;

        WorkerTask(Worker worker) {
            this.worker = worker;
            worker.runsCount.incrementAndGet();
        }

        /** The index of the task's worker, for a test's pool that treats the tasks of some workers differently. */
        int workerIndex() {
            return worker.workerIndex;
        }

        @Override
        protected void doRun() {
            worker.scheduled.set(false);
            if (phaseTwo.get() == false) {
                processInputPages();
            }
            if (phaseTwo.get()) {
                emitPartitions();
            }
        }

        private void processInputPages() {
            for (;;) {
                if (worker.tryLock() == false) {
                    return;
                }
                boolean parked;
                // whether the worker holds the bounds of an armed registry by now, and whether they retire it
                boolean heard;
                boolean retired;
                try {
                    if (worker.splitLastInput) {
                        return;
                    }
                    parked = partitions.writesBacklogged();
                    if (parked == false) {
                        driverContext.meteredCpu(() -> {
                            Page p;
                            while ((p = worker.pollPage()) != null) {
                                worker.processOnePage(p);
                            }
                            if (worker.lastSplitDue() && partitions.writesBacklogged() == false) {
                                worker.splitLastInput();
                            }
                            worker.updateStatus();
                        });
                        parked = worker.splitLastInput == false && partitions.writesBacklogged();
                    }
                    heard = worker.bounds != null;
                    retired = worker.retired;
                } finally {
                    // Outside the measurement: once the lock is released the driver thread can close the worker, which
                    // removes its async action and can let the driver publish its final status.
                    worker.unlock();
                }
                if (parked) {
                    // A backlogged write parks the worker and its completion reschedules it. A completion while this
                    // thread held the lock scheduled a task that found the worker locked and gave up, so look again.
                    if (partitions.writesBacklogged()) {
                        return;
                    }
                    continue;
                }
                if (in.noMoreInputs() == false) {
                    // the driver of an armed registry waits on a full input rather than adding to it: a page it added
                    // while this thread was on its way out must not be left to a task that found the worker locked. Nor
                    // must a worker the driver armed while this thread held it stay as it was, with a batch it is to split
                    if (partitions.stage() != PartitionedHashAggregations.NOT_ARMED
                        && (heard == false || (retired == false && in.size() > 0))) {
                        continue;
                    }
                    return;
                }
            }
        }

        private void emitPartitions() {
            while (operatorClosed == false && hasFailure() == false) {
                if (worker.tryLock() == false) {
                    return;
                }
                Worker.Step step = null;
                SubscribableListener<Void> outFull = null;
                int outBound = 0;
                try {
                    if (worker.emitter.inProgress() == false) {
                        // a partition is claimed only with room for its output; one in progress carries on
                        SubscribableListener<Void> outListener = out.waitForWriting().listener();
                        if (outListener.isDone() == false) {
                            outFull = outListener;
                        } else {
                            outBound = outputAtItsBound();
                        }
                    }
                    if (outFull == null && outBound == 0) {
                        // TODO: we should check for every page
                        step = driverContext.<Worker.Step, RuntimeException>meteredCpu(worker::advance);
                    }
                } finally {
                    // Outside the measurement, as in processInputPages.
                    worker.unlock();
                }
                if (outFull != null) {
                    // Subscribed once the lock is released: the output may have drained meanwhile, and the listener then
                    // runs here and schedules a task that must find the worker unlocked, or the wake is lost while the
                    // driver, which drained it and found the worker locked too, waits on the empty output.
                    outFull.addListener(ActionListener.running(() -> scheduleWorker(worker)));
                    return;
                }
                if (outBound > 0) {
                    // Asked for once the lock is released, for the same reason: the driver's poll that makes room
                    // schedules a task, which must find the worker unlocked.
                    outputWanted = true;
                    if (out.size() >= outBound) {
                        return;
                    }
                    continue;
                }
                if (step == null) {
                    return;
                }
                if (step.waitFor() != null) {
                    // the restore in flight reschedules this worker when it lands
                    step.waitFor().listener().addListener(ActionListener.running(() -> scheduleWorker(worker)));
                    return;
                }
            }
        }

        @Override
        public void onAfter() {
            int left = scheduledOrRunningWorkers.decrementAndGet();
            if (left == 0 && inputWanted) {
                // the driver waits for room in the input, and for the last task there was: one that ends without a
                // poll, a retired worker's, leaves the driver to look again. A task that found its worker locked is
                // not the last: the one that holds the lock is counted, and its poll or its end is what the driver
                // waits for. Woken by every such task it would schedule the next one, a turn of the pool for nothing
                signalProgress();
            }
            if (operatorClosed) {
                // Closing a worker removes its async action, which counts this measurement first.
                driverContext.meteredCpu(() -> releaseWorkers());
            }
        }

        @Override
        public void onRejection(Exception e) {
            // ignore rejection - handle by the driver thread, but we should stop schedule
            worker.scheduled.set(false);
            signalProgress();
        }

        @Override
        public void onFailure(Exception e) {
            fail(e);
        }
    }

    /**
     * The pages an armed registry lets wait for the driver when as many do, zero otherwise: the bound may be under
     * the output's own capacity, and a worker waits on it as it waits on a full output.
     */
    private int outputAtItsBound() {
        PartitionedHashAggregations.Armed bounds = partitions.armed();
        return bounds != null && out.size() >= bounds.outputPages() ? bounds.outputPages() : 0;
    }

    class Worker implements Releasable {
        private final int workerIndex;
        private final HashAggregationOperator op;
        private final PartitionedHashAggregations.Combiner emitter;
        private final ReentrantLock lock = new ReentrantLock();
        private boolean initialized = false;
        private boolean splitLastInput = false;
        /** The bounds of the armed registry once this worker has heard of them, null until then. */
        @Nullable
        private PartitionedHashAggregations.Armed bounds;
        /** Whether the armed registry lets fewer workers hash than this one's index: it then takes no more input. */
        private boolean retired;
        /**
         * What this worker's batch holds, for the driver's question: written by whoever holds the worker, once a page
         * while the registry is not armed as far as the worker knows, and zero again with its split. A word of the
         * worker's own, so that no two workers write the same one.
         */
        private volatile long batchBytes;
        private boolean closed = false;
        private final AtomicLong runsCount = new AtomicLong();
        final AtomicBoolean scheduled = new AtomicBoolean();

        long splitCount;
        long splitNanos;
        long rowsEmitted;
        long emitNanos;
        long emitCount;

        Worker(int workerIndex, HashAggregationOperator op) {
            this.workerIndex = workerIndex;
            this.op = op;
            partitions.mustIncRef();
            this.emitter = partitions.newCombiner(op);
        }

        /**
         * The next page for this worker, or null when there is none or it is to take none: asked under its lock. A
         * registry that is not armed costs the one read of its stage, as the question whether it spills did. An armed
         * one has the worker take its bounds first, parks it while a write is backlogged, and has it tell a driver
         * that waits for room in the input, right after the poll that made it.
         */
        @Nullable
        Page pollPage() {
            int stage = partitions.stage();
            if (stage == PartitionedHashAggregations.NOT_ARMED) {
                return in.pollPage();
            }
            arm();
            if (retired || (stage == PartitionedHashAggregations.SPILLING && partitions.spillingWritesBacklogged())) {
                return null;
            }
            Page page = in.pollPage();
            if (page != null && inputWanted && in.size() < bounds.workers() * bounds.pagesPerWorker()) {
                inputWanted = false;
                signalProgress();
            }
            return page;
        }

        /**
         * Takes the bounds of the armed registry, once: the batch is split at a share of the budget from here on, and
         * now if it is over it; a worker beyond those that hash splits what it has and takes no more input.
         */
        void arm() {
            if (bounds != null) {
                return;
            }
            bounds = partitions.armed();
            op.capSplitThreshold(bounds.splitThreshold());
            retired = workerIndex >= bounds.workers();
            if (op.blockHash.numKeys() > 0 && (retired || op.partitioningThresholdReached())) {
                split();
            }
        }

        /**
         * Whether the last split is due: once the input is finished, or, for a worker that takes none, will get no more.
         */
        boolean lastSplitDue() {
            return retired ? in.noMoreInputs() : in.isFinished();
        }

        void processOnePage(Page page) {
            if (initialized == false) {
                try {
                    // a batch under a bounded budget may be a few pages, far from the keys threshold
                    int keys = bounds == null ? preallocatedKeys : bounds.batchKeys();
                    if (keys > 0 && keys < Integer.MAX_VALUE) {
                        op.blockHash.ensureCapacity(keys);
                    }
                    initialized = true;
                } finally {
                    if (initialized == false) {
                        Releasables.close(page);
                    }
                }
            }
            op.addInput(page);
            // the estimate the threshold is checked with, made once: nothing is added between the check and the word
            long batchBytes = op.batchBytesOrSplitDue();
            if (batchBytes == HashAggregationOperator.SPLIT_DUE) {
                split();
            } else if (bounds == null && partitions.maySpill()) {
                // not armed as far as this worker knows: the driver's question counts what the batch holds
                tellBatch(batchBytes);
            }
        }

        /** Says what this worker's batch holds now, see {@link PartitionedHashAggregations#armIfDue}. */
        private void tellBatch(long bytes) {
            if (bytes != batchBytes) {
                batchBytes = bytes;
            }
        }

        private void split() {
            if (operatorClosed || hasFailure()) {
                return;
            }
            long startNanos = System.nanoTime();
            partitions.split(op.driverContext.breaker(), op);
            // the batch is a generation of the registry's now
            tellBatch(0);
            splitNanos += (System.nanoTime() - startNanos);
            splitCount++;
            updateStatus();
        }

        void splitLastInput() {
            assert splitLastInput == false;
            splitLastInput = true;
            split();
            if (pendingSplits.decrementAndGet() == 0) {
                maybeStartPhaseTwo();
            }
        }

        /**
         * The outcome of one {@link #advance()}: the rows emitted, or the restore the partition waits on.
         */
        record Step(long rows, @Nullable IsBlockedResult waitFor) {}

        /**
         * One step of phase two, under the worker's lock; null when no partition is left to claim, or once the operator
         * has failed. A throw is final for the worker before its lock is let go: the failure is recorded here, where a
         * task's own is only after its thread unlocked, so that whoever locks the worker next finds the failure rather
         * than a worker to move on.
         */
        @Nullable
        Step advance() {
            if (hasFailure()) {
                return null;
            }
            try {
                return step();
            } catch (RuntimeException e) {
                fail(e);
                throw e;
            }
        }

        /**
         * Claims a partition when none is in progress, combines the generations whose slices are at hand and emits the
         * partition once every generation is combined. Returns null when no partition is left to claim.
         */
        @Nullable
        private Step step() {
            if (emitter.inProgress() == false) {
                if (partitions.combines(workerIndex) == false) {
                    return null;
                }
                int p = partitions.claimPartition();
                if (p == PartitionedHashAggregations.NO_MORE_PARTITION) {
                    return null;
                }
                emitter.begin(p);
            }
            SpillCompletion<SliceRunReader.Slice> pending = emitter.advance();
            if (pending != null) {
                return new Step(0, pending.blocked("restoring a spilled partition"));
            }
            // TODO: we should respect the exchange buffer for every output page not partition level
            long rows = 0;
            long startNanos = System.nanoTime();
            op.emit();
            Page page;
            while ((page = op.getOutput()) != null) {
                rows += page.getPositionCount();
                page.allowPassingToDifferentDriver();
                out.addPage(page);
            }
            rowsEmitted += rows;
            emitNanos += (System.nanoTime() - startNanos);
            emitCount++;
            updateStatus();
            if (partitions.completePartition()) {
                out.finish(false);
            }
            return new Step(rows, null);
        }

        void updateStatus() {
            var status = new WorkerStatus(
                (HashAggregationOperator.Status) op.status(),
                splitCount,
                splitNanos,
                rowsEmitted,
                emitNanos,
                emitCount,
                runsCount.get()
            );
            workerStatuses.set(workerIndex, status);
        }

        @Override
        public void close() {
            // Intentionally keep the lock held permanently to prevent any further operations on this closed worker.
            if (lock.tryLock()) {
                if (closed == false) {
                    closed = true;
                    // Drop the worker's partition ref before op.close() removes the async action so final
                    // async-action completion cannot observe retained generation allocations on normal teardown.
                    // Include updateStatus() so a RuntimeException there cannot strand worker resources or async actions.
                    Releasables.close(this::updateStatus, emitter, partitions::decRef, op);
                }
            }
        }

        boolean tryLock() {
            if (lock.isHeldByCurrentThread()) {
                // a task run inline by its own thread, which a direct executor does, would nest inside the frame that
                // holds the lock; that frame carries on with the worker's state, so the nested task has nothing to do
                return false;
            }
            if (lock.tryLock()) {
                if (closed) {
                    lock.unlock();
                    return false;
                }
                return true;
            }
            return false;
        }

        void unlock() {
            lock.unlock();
        }
    }

    record WorkerStatus(
        HashAggregationOperator.Status opStatus,
        long splitCount,
        long splitNanos,
        long rowsEmitted,
        long emitNanos,
        long emitCount,
        long runsCount
    ) {}

    @Override
    public Status status() {
        long hashNanos = 0;
        long aggregationNanos = 0;
        int pagesProcessed = 0;
        long rowsReceived = 0;
        long rowsEmitted = 0;
        long emitNanos = 0;
        long emitCount = 0;
        long splitCount = 0;
        long splitNanos = 0;
        long workerTasks = 0;
        List<Status.ExtraStatus> extraFields = new ArrayList<>();
        for (int w = 0; w < workerStatuses.length(); w++) {
            WorkerStatus ws = workerStatuses.get(w);
            if (ws == null) {
                continue;
            }
            hashNanos += ws.opStatus.hashNanos();
            aggregationNanos += ws.opStatus.aggregationNanos();
            pagesProcessed += ws.opStatus.pagesProcessed();
            rowsReceived += ws.opStatus.rowsReceived();
            rowsEmitted += ws.rowsEmitted;
            emitNanos += ws.emitNanos;
            emitCount += ws.emitCount;
            splitCount += ws.splitCount;
            splitNanos += ws.splitNanos;
            workerTasks += ws.runsCount;
            extraFields.addAll(ws.opStatus.extraFields());
        }
        var partitioningStatus = new PartitioningStatus(
            addInputNanos,
            addInputInlineCount,
            addInputInlineRows,
            addInputInlineNanos,
            partitionedBlocksReceived,
            finishNanos,
            splitCount,
            splitNanos,
            inlineEmitCount,
            inlineEmitRows,
            inlineEmitNanos,
            workerTasks,
            partitions.spillStatus()
        );
        return new HashAggregationOperator.Status(
            hashNanos,
            aggregationNanos,
            pagesProcessed,
            rowsReceived,
            rowsEmitted,
            emitNanos,
            emitCount,
            CollectionUtils.appendToCopy(extraFields, partitioningStatus)
        );
    }

    public static class PartitioningStatus extends Status.ExtraStatus {
        private static final TransportVersion PARTITIONS_RECEIVED = TransportVersion.fromName("esql_parallel_aggs_partitions_received");

        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Status.ExtraStatus.class,
            "parallel_hashagg_extra_fields",
            PartitioningStatus::new
        );
        private static final ProfileSchema<PartitioningStatus> PARTITIONING_SCHEMA = SpillStatus.addTo(
            ProfileSchema.of(PartitioningStatus.class, (builder, status, params) -> builder)
        )
            .required("add_input_nanos", ProfileSchema.integer())
            .optional("add_input_time", ProfileSchema.string())
            .required("add_input_inline_count", ProfileSchema.integer())
            .required("add_input_inline_rows", ProfileSchema.integer())
            .required("add_input_inline_nanos", ProfileSchema.integer())
            .optional("add_input_inline_time", ProfileSchema.string())
            .required("partitioned_blocks_received", ProfileSchema.integer())
            .required("finish_nanos", ProfileSchema.integer())
            .optional("finish_time", ProfileSchema.string())
            .required("split_count", ProfileSchema.integer())
            .required("split_nanos", ProfileSchema.integer())
            .optional("split_time", ProfileSchema.string())
            .required("inline_emit_count", ProfileSchema.integer())
            .required("inline_emit_rows", ProfileSchema.integer())
            .required("inline_emit_nanos", ProfileSchema.integer())
            .optional("inline_emit_time", ProfileSchema.string())
            .required("worker_tasks", ProfileSchema.integer())
            .build();
        public static final ProfileSchema<PartitioningStatus> PROFILE_SCHEMA = ProfileSchema.fragment(
            PartitioningStatus.class,
            (builder, status, params) -> {
                status.writeProfile(builder);
                return builder;
            }
        ).required("partitioning", PARTITIONING_SCHEMA.schema()).build();

        static Map<String, Object> partitioningSchema() {
            return PARTITIONING_SCHEMA.schema();
        }

        private final long addInputNanos;
        private final long addInputInlineCount;
        private final long addInputInlineRows;
        private final long addInputInlineNanos;
        private final int partitionedBlocksReceived;
        private final long finishNanos;
        private final long splitCount;
        private final long splitNanos;
        private final long inlineEmitCount;
        private final long inlineEmitRows;
        private final long inlineEmitNanos;
        private final long workerTasks;
        /** The spill counters of the registry: generations written as runs, their bytes, slices read back. */
        private final SpillStatus spill;

        public PartitioningStatus(
            long addInputNanos,
            long addInputInlineCount,
            long addInputInlineRows,
            long addInputInlineNanos,
            int partitionedBlocksReceived,
            long finishNanos,
            long splitCount,
            long splitNanos,
            long inlineEmitCount,
            long inlineEmitRows,
            long inlineEmitNanos,
            long workerTasks,
            SpillStatus spill
        ) {
            this.addInputNanos = addInputNanos;
            this.addInputInlineCount = addInputInlineCount;
            this.addInputInlineRows = addInputInlineRows;
            this.addInputInlineNanos = addInputInlineNanos;
            this.partitionedBlocksReceived = partitionedBlocksReceived;
            this.finishNanos = finishNanos;
            this.splitCount = splitCount;
            this.splitNanos = splitNanos;
            this.inlineEmitCount = inlineEmitCount;
            this.inlineEmitRows = inlineEmitRows;
            this.inlineEmitNanos = inlineEmitNanos;
            this.workerTasks = workerTasks;
            this.spill = spill;
        }

        PartitioningStatus(StreamInput in) throws IOException {
            this(
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                in.getTransportVersion().supports(PARTITIONS_RECEIVED) ? in.readVInt() : 0,
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                in.readVLong(),
                SpillStatus.readFrom(in)
            );
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(addInputNanos);
            out.writeVLong(addInputInlineCount);
            out.writeVLong(addInputInlineRows);
            out.writeVLong(addInputInlineNanos);
            if (out.getTransportVersion().supports(PARTITIONS_RECEIVED)) {
                out.writeVInt(partitionedBlocksReceived);
            }
            out.writeVLong(finishNanos);
            out.writeVLong(splitCount);
            out.writeVLong(splitNanos);
            out.writeVLong(inlineEmitCount);
            out.writeVLong(inlineEmitRows);
            out.writeVLong(inlineEmitNanos);
            out.writeVLong(workerTasks);
            spill.writeTo(out);
        }

        public int partitionedBlocksReceived() {
            return partitionedBlocksReceived;
        }

        public SpillStatus spill() {
            return spill;
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        @Override
        protected void toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
            PROFILE_SCHEMA.write(builder, this, params);
        }

        private void writeProfile(XContentBuilder builder) throws IOException {
            builder.startObject("partitioning");
            builder.field("add_input_nanos", addInputNanos);
            if (builder.humanReadable()) {
                builder.field("add_input_time", TimeValue.timeValueNanos(addInputNanos));
            }
            builder.field("add_input_inline_count", addInputInlineCount);
            builder.field("add_input_inline_rows", addInputInlineRows);
            builder.field("add_input_inline_nanos", addInputInlineNanos);
            if (builder.humanReadable()) {
                builder.field("add_input_inline_time", TimeValue.timeValueNanos(addInputInlineNanos));
            }
            builder.field("partitioned_blocks_received", partitionedBlocksReceived);
            builder.field("finish_nanos", finishNanos);
            if (builder.humanReadable()) {
                builder.field("finish_time", TimeValue.timeValueNanos(finishNanos));
            }
            builder.field("split_count", splitCount);
            builder.field("split_nanos", splitNanos);
            if (builder.humanReadable()) {
                builder.field("split_time", TimeValue.timeValueNanos(splitNanos));
            }
            builder.field("inline_emit_count", inlineEmitCount);
            builder.field("inline_emit_rows", inlineEmitRows);
            builder.field("inline_emit_nanos", inlineEmitNanos);
            if (builder.humanReadable()) {
                builder.field("inline_emit_time", TimeValue.timeValueNanos(inlineEmitNanos));
            }
            builder.field("worker_tasks", workerTasks);
            spill.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            PartitioningStatus other = (PartitioningStatus) o;
            return addInputNanos == other.addInputNanos
                && addInputInlineCount == other.addInputInlineCount
                && addInputInlineRows == other.addInputInlineRows
                && addInputInlineNanos == other.addInputInlineNanos
                && partitionedBlocksReceived == other.partitionedBlocksReceived
                && finishNanos == other.finishNanos
                && splitCount == other.splitCount
                && splitNanos == other.splitNanos
                && inlineEmitCount == other.inlineEmitCount
                && inlineEmitRows == other.inlineEmitRows
                && inlineEmitNanos == other.inlineEmitNanos
                && workerTasks == other.workerTasks
                && spill.equals(other.spill);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                addInputNanos,
                addInputInlineCount,
                addInputInlineRows,
                addInputInlineNanos,
                partitionedBlocksReceived,
                finishNanos,
                splitCount,
                splitNanos,
                inlineEmitCount,
                inlineEmitRows,
                inlineEmitNanos,
                workerTasks,
                spill
            );
        }
    }

    @Override
    public String toString() {
        // TODO: include hash and aggregations
        return getClass().getSimpleName();
    }
}
