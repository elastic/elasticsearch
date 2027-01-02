/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.SeenGroupIds;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.DelegatingCircuitBreaker;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.compute.spill.FramedRun;
import org.elasticsearch.compute.spill.FramedRunLayout;
import org.elasticsearch.compute.spill.FramedRunMaxima;
import org.elasticsearch.compute.spill.FramedRunReader;
import org.elasticsearch.compute.spill.FramedRunWriter;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SliceRunReader;
import org.elasticsearch.compute.spill.SliceRunWriter;
import org.elasticsearch.compute.spill.SpillCompletion;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Helper class for {@link ParallelHashAggregationOperator} to hold partitioned aggregation states: the generations
 * the workers split and the partitioned blocks received from earlier operators.
 * <p>
 * Under a query scope that spills, the registry is armed by the driver, which asks the scope with every page whether
 * an operator holding what the registry does is to be; until then every generation stays resident and the operator
 * is shaped as it is without a scope, and from then on it takes the bounds of {@link Armed}. An armed registry admits
 * a generation by one rule, at the split and on arrival alike: it stays resident until the registry holds the
 * own-state minimum and the query crosses its budget, after which every generation is written to a slice run of its
 * own, one record per partition, and published once the run is finished.
 * The generations admitted before that follow, one per later admission, for as long as the query stays past its budget.
 * Phase two restores a spilled generation's slices partition by partition, through {@link Combiner}, which reads
 * ahead a bounded number of slices and combines one generation at a time; as many workers combine at once as half the
 * budget has room for, and the output waiting for the driver is bounded by a quarter of it. The metadata a spilled
 * generation keeps, its run handle, 256 key counts and record sizes and the all-values flags, is bounded by
 * {@link #MAX_SPILLED_GENERATIONS} alone, and is what the budget does not bound, see {@link #spillSplitThreshold}.
 */
final class PartitionedHashAggregations extends AbstractRefCounted implements Releasable {

    private static final Logger logger = LogManager.getLogger(PartitionedHashAggregations.class);

    /** Returned by {@link #claimPartition()} when every partition has been claimed. */
    static final int NO_MORE_PARTITION = Integer.MAX_VALUE;
    /** The most payload bytes per chunk of a slice run, and the reader's window over such a run. */
    static final int CHUNK_BYTES = 64 * 1024;
    /** The fewest payload bytes per chunk of a slice run. */
    static final int MIN_CHUNK_BYTES = 4 * 1024;
    /** Slices of one partition a worker keeps in flight ahead of its combine. */
    static final int READ_AHEAD = 2;
    /**
     * Generations written at once; the rest queue, and while any queues the workers take no input, so that what waits
     * for the store stays bounded by the workers' own batches.
     */
    static final int MAX_WRITES_IN_FLIGHT = 4;
    /**
     * The most generations one aggregation may spill; each keeps a few kilobytes of metadata. A generation under
     * spill is a share of the budget, in bytes and in keys, see {@link #spillSplitThreshold}, so this many are
     * {@code 1024 / (workers + 4)} budgets of input: 128 budgets with four workers, 51 with sixteen, 28 with
     * thirty-two.
     */
    static final int MAX_SPILLED_GENERATIONS = 4096;
    /** The split threshold under spill never exceeds this, which keeps a partition far from its paged form. */
    static final long MAX_SPILL_SPLIT_THRESHOLD = 256L * 1024 * 1024;
    /**
     * What a split's copy takes beyond its batch however small the batch: a generation is 256 partitions with blocks of
     * their own, about 23kb for the generation and 0.4kb for every partition that has a key.
     */
    static final long SPLIT_FIXED_BYTES = 128 * 1024;

    /** The stages of a registry that may spill, see {@link #stage()}. */
    static final int NOT_ARMED = 0;
    static final int ARMED = 1;
    static final int SPILLING = 2;

    /**
     * The shape of the operator as configured, which is the one it has without a query scope and keeps until its
     * registry is armed, and what the promoted operator knew of its input, which sizes the armed one.
     *
     * @param pageRows the rows of an input page, zero when the operator has seen none: an armed registry then takes an
     *                 output page's rows for them
     * @param keyBytes what a group takes, zero when the operator held none, as one promoted by a received partitioned
     *                 block does: an armed registry then takes what its generations hold for each of their keys
     */
    record Configured(
        int workers,
        int pagesPerWorker,
        long memoryThreshold,
        int keysThreshold,
        int maxPageSize,
        long pageRows,
        long keyBytes
    ) {}

    /**
     * The bounds the operator takes when its registry is armed: how many workers hash and how many pages wait for each,
     * see {@link InFlight}; how many pages of output wait for the driver, see {@link #outputPages}; the memory
     * threshold a worker splits at from then on, a share of the budget or the configured one, whichever is lower, and
     * the share alone, which it is raised to once generations spill; and the keys a batch holds, which sizes a hash.
     * <p>
     * They take hold as each thread hears of the arming, a worker before its next page. Until then the operator is as
     * configured, so what it holds in flight when it arms is what the configured shape held at that moment: the pages
     * queued and every worker's batch, each under the configured thresholds. The driver asks with every page and the
     * scope arms an operator once the query is half way to its budget, so that is within half the budget, and each
     * worker adds a page before it hears. An operator the scope does not arm then, because what it holds is under the
     * scope's own-state minimum, arms when it reaches it: what it holds is what its generations hold, what its
     * workers hash and what waits in its input, see {@link #armIfDue}, so that is within the minimum and a page a
     * worker.
     * <p>
     * Within the minimum as the registry counts it, that is. A worker's batch is counted by the estimate its split
     * threshold is checked with, see {@link #armIfDue}: the bytes of its keys and what its functions say of their
     * states. The table those keys sit in is not in it, and a worker sizes its table for the configured key count
     * with its first page: 1.6mb for 100,000 long keys, of which the estimate knows 8 bytes a key. So workers of
     * long keys hold three times what is counted when their batches are full and forty times after a page of 5,000
     * rows each: sixteen of them hold 26mb then and have told 0.6mb. Under a budget that is not several times what
     * the configured workers hold with a page each, such an operator is past its budget before it is armed, and the
     * breaker fails the query as it does without spilling: sixteen workers of long keys under 24mb, where the
     * minimum is 16mb, is the case measured.
     */
    record Armed(int workers, int pagesPerWorker, int outputPages, long splitThreshold, long spillSplitThreshold, int batchKeys) {}

    /**
     * What the operator hears from the registry's asynchronous work: a generation published, or a write or a restore
     * that failed. Both may be called from a codec or I/O thread.
     */
    interface Events {
        void generationPublished();

        /**
         * A slice landed, success or failure: a worker parked on it may make progress, and so may the driver.
         */
        void restoreLanded();

        void failed(Exception e);
    }

    private final CircuitBreaker globalBreaker;
    private final List<Generation> generations = new ArrayList<>();
    /** The generations as phase two combines them, taken once; null until then. */
    private volatile List<Generation> combined;
    @Nullable
    private final Spill spill;

    private final AtomicInteger nextPartition = new AtomicInteger();
    private final AtomicInteger completedPartitions = new AtomicInteger();

    /**
     * A registry outside any query scope, or in one that does not spill: every generation stays resident.
     */
    PartitionedHashAggregations(CircuitBreaker globalBreaker) {
        this.globalBreaker = globalBreaker;
        this.spill = null;
    }

    /**
     * A registry that may spill.
     *
     * @param scope the query's scope, which decides when a generation spills and owns the store
     * @param driverContext the operator's driver context, whose asynchronous actions the writes and restores are
     * @param decoder builds an operator of the same shape that never sees input: its block hash and aggregators decode
     *                slices. Asked for once, when the registry is armed, on the driver's thread
     * @param configured the operator's shape until the registry is armed, which the armed one is cut from
     * @param batches what the workers' batches hold between them, read by the driver's question, see {@link #armIfDue}
     */
    PartitionedHashAggregations(
        CircuitBreaker globalBreaker,
        QueryScope scope,
        DriverContext driverContext,
        Supplier<HashAggregationOperator> decoder,
        Configured configured,
        LongSupplier batches,
        Events events
    ) {
        this.globalBreaker = globalBreaker;
        this.spill = new Spill(scope, driverContext, decoder, configured, batches, events);
    }

    /**
     * Claims the next partition to emit, or returns {@link #NO_MORE_PARTITION} if every partition has been claimed.
     */
    int claimPartition() {
        int p = nextPartition.getAndIncrement();
        return p < PartitionedHashTable.NUM_PARTITIONS ? p : NO_MORE_PARTITION;
    }

    boolean hasUncombinedPartitions() {
        return nextPartition.get() < PartitionedHashTable.NUM_PARTITIONS;
    }

    /**
     * Records that one partition has been fully emitted; returns true when this was the last one.
     */
    boolean completePartition() {
        return completedPartitions.incrementAndGet() == PartitionedHashTable.NUM_PARTITIONS;
    }

    /**
     * The memory threshold a worker splits at once its registry is armed, at most {@link #MAX_SPILL_SPLIT_THRESHOLD}.
     * Up to the budget may be resident before generations spill; what is in flight beyond it must fit the breaker's
     * margin: each worker's batch, held at about twice its key bytes and copied by its split before it can go to disk,
     * and each write's copy. A quarter of the budget shared by those keeps them within about three quarters of it.
     * <p>
     * A spilled generation keeps about 7.5kb whatever its size, its metadata and its reader's directory of 256
     * partitions, so the smaller the share the more an input keeps: {@code 30kb * (workers + 4)} for every budget's
     * worth of it. The aggregation stays within twice the budget while that is within the budget, which under a
     * budget of a few megabytes is an input of a few times the budget, and past it the breaker fails the query. Nor is
     * the bound promised under a budget that the smallest shape in flight does not fit, see {@link InFlight#fits}.
     */
    static long spillSplitThreshold(long budgetBytes, int workers) {
        int w = Math.clamp(workers, 1, ParallelHashAggregationOperator.MAX_WORKERS);
        return Math.min(MAX_SPILL_SPLIT_THRESHOLD, Math.max(1, budgetBytes / (4L * (w + MAX_WRITES_IN_FLIGHT))));
    }

    /**
     * The chunk of the slice run of a generation of about {@code generationBytes}: the power of two that holds one
     * partition's slice, a 256th of the generation, within {@link #MIN_CHUNK_BYTES} and {@link #CHUNK_BYTES}. A slice
     * is read alone and in whole chunks, each verified whole, once for every partition of every generation. Under a
     * small budget the generations are small, and a chunk many times the slice would be read, copied and verified
     * for the few kilobytes it is read for; a chunk per slice costs the write as many appends as it has partitions,
     * which is what a generation of 16mb pays with the largest chunk.
     */
    static int sliceChunkBytes(long generationBytes) {
        int slice = Math.clamp(generationBytes / PartitionedHashTable.NUM_PARTITIONS, MIN_CHUNK_BYTES, CHUNK_BYTES);
        return Integer.highestOneBit(2 * slice - 1);
    }

    /**
     * The reader's window over a run of {@code chunkBytes} chunks: two of them, which a slice of about a chunk
     * straddles more often than not, and one of the largest, as large as two of the next.
     */
    static int sliceWindowBytes(int chunkBytes) {
        return chunkBytes < CHUNK_BYTES ? 2 * (chunkBytes + FramedRunLayout.CHUNK_TRAILER_BYTES) : CHUNK_BYTES;
    }

    /**
     * How many pages of output wait for the driver once the registry is armed: the configured count unless those pages
     * take more than a quarter of the budget, which pages of wide keys do under a small one. An output page is a page
     * size of groups whatever the input's pages were, so the count that bounds the input says nothing about it. The
     * bound holds from the arming on, before any spill too; an operator without a scope that may spill, or one that
     * never arms, keeps the configured count, {@code numWorkers * pagesPerWorker}.
     *
     * @param pageBytes what a page of output takes, zero when not known
     */
    static int outputPages(long budgetBytes, long pageBytes, int configured) {
        return pageBytes <= 0 ? configured : Math.clamp(budgetBytes / 4 / pageBytes, 1, configured);
    }

    /**
     * How many workers hash at once and how many input pages wait for each once the registry is armed, so that what is
     * in flight beyond the resident generations stays within three quarters of the query's budget, the margin a budget
     * at half the breaker leaves; what the configured shape held when it armed comes first, see {@link Armed}. A budget
     * large for its pages and batches leaves the configured shape, and bounds nothing; a small one first shortens the
     * input's queue, then lets fewer workers hash. One worker and one page is the smallest shape, taken also under a
     * budget it does not fit, where nothing is promised and the breaker decides.
     *
     * @param bounded whether the budget bounded the shape
     */
    record InFlight(int workers, int pagesPerWorker, boolean bounded) {
        /**
         * This shape within {@code budgetBytes}, for input pages adding {@code pageBytes} of keys each, zero when not
         * known, and workers splitting at the budget's share, see {@link #inFlightBytes}.
         */
        InFlight within(long budgetBytes, long pageBytes) {
            if (pageBytes <= 0) {
                return this;
            }
            long limit = budgetBytes / 4 * 3;
            if (inFlightBytes(budgetBytes, pageBytes, workers, pagesPerWorker) <= limit) {
                return this;
            }
            for (int pages = pagesPerWorker - 1; pages > 1; pages--) {
                if (inFlightBytes(budgetBytes, pageBytes, workers, pages) <= limit) {
                    return new InFlight(workers, pages, true);
                }
            }
            for (int w = workers; w > 1; w--) {
                if (inFlightBytes(budgetBytes, pageBytes, w, 1) <= limit) {
                    return new InFlight(w, 1, true);
                }
            }
            return new InFlight(1, 1, true);
        }

        /**
         * Whether the smallest shape, one worker with one page waiting, fits {@code budgetBytes}: the floor under
         * which the aggregation is not promised to stay within twice its budget.
         */
        static boolean fits(long budgetBytes, long pageBytes) {
            return inFlightBytes(budgetBytes, pageBytes, 1, 1) <= budgetBytes / 4 * 3;
        }

        /**
         * What {@code workers} hashing hold with {@code pages} queued for each: the queued pages and the one being hashed,
         * at about twice their keys; the hash, at about twice its batch, which is at least a page; the split's copy of
         * the batch; and a copy for every write in flight. A copy is its batch and {@link #SPLIT_FIXED_BYTES}, which
         * the generous factors above cover for a batch of megabytes and not for one of a few kilobytes.
         * <p>
         * A batch is the budget's share, {@link #spillSplitThreshold}, whatever threshold was configured: that is what
         * a worker's threshold is raised to with the first batch it has written, see
         * {@link HashAggregationOperator#raiseSplitThresholds}, so that the generations of a large budget are few. A
         * worker that has written none splits at the configured threshold where that is lower, and holds less.
         * <p>
         * Not counted: what each worker's local breaker keeps reserved beyond what the worker uses, up to its maximum
         * over-reservation, so {@code workers * maxOverReserved} comes on top. That is 512kb a worker under a 4gb heap
         * and 4mb above 8gb: little against the budgets of such heaps, and more than a budget of a few megabytes.
         */
        static long inFlightBytes(long budgetBytes, long pageBytes, int workers, int pages) {
            long batch = Math.max(pageBytes, spillSplitThreshold(budgetBytes, workers));
            long copy = batch + SPLIT_FIXED_BYTES;
            return workers * ((pages + 1) * 2 * pageBytes + 2 * batch + copy) + MAX_WRITES_IN_FLIGHT * copy;
        }
    }

    /**
     * Whether the registry may spill at all: without a spill every generation stays resident, nothing is written or
     * restored, and the operator waits as it does without a query scope.
     */
    boolean maySpill() {
        return spill != null;
    }

    /**
     * Where the registry stands: {@link #NOT_ARMED}, as it is without a scope and stays for a query far from its
     * budget; {@link #ARMED} once the driver's question before a page found the query under pressure, from when the
     * bounds of {@link Armed} hold and an admission may spill; {@link #SPILLING} once one did, from when every later
     * generation does. One volatile read, of a field written twice at most, by the driver's thread and by whichever
     * thread admits the first generation to spill: neither the driver nor a worker owns both moments, so neither can
     * keep it as a field of its own.
     */
    int stage() {
        return spill == null ? NOT_ARMED : spill.stage;
    }

    /**
     * Whether the registry has started spilling: once it has, every later generation spills too.
     */
    boolean spilling() {
        return spill != null && spill.stage == SPILLING;
    }

    /**
     * The bounds of an armed registry, null for one that is not.
     */
    @Nullable
    Armed armed() {
        return spill == null || spill.stage == NOT_ARMED ? null : spill.armed;
    }

    /**
     * The driver's question with every page, the only place a registry is armed: whether the scope arms an operator
     * holding what this one holds. That is what its admitted generations hold, one count read without a lock, what the
     * driver says waits in the input, and what its workers say the batches they hash hold. The workers are read only
     * where they decide the answer: while the rest is under the scope's own-state minimum, and once a decoder was
     * refused, as the point to ask again at counts them. An operator past the minimum without them, as one of a query
     * far from its budget is for most of its pages, pays the one read and the scope's question, and no worker writes
     * what another does. Null when the answer is no, and when the breaker refuses the decoder. A no is asked again
     * with the next page. A refusal is asked again only once the operator holds twice what it held, or an eighth of the
     * budget more if that is less, and more than it held in any case: a query refused that little is at the
     * breaker's limit, and a decoder asked for with every page would trip the breaker with every page. The eighth is
     * for a refusal that comes late: an operator refused at half the budget, on a node that has room again a moment
     * later, is armed within an eighth of the budget and not with the whole of it in batches that are not split yet.
     * That is eight trips at most for every budget the operator grows by, where an eighth of the budget is a byte or
     * more.
     * <p>
     * The registry counts a batch only once it is admitted, and the workers of an operator promoted with less than
     * the minimum may each hold nearly a batch before the first of them splits: without their word the registry would
     * not be armed until then, however far the query is past its budget. The word is the estimate a worker's split
     * threshold is checked with, which costs it nothing more to know: its keys' bytes and its functions' own count of
     * their states. It leaves out the table the keys sit in and whatever a function does not count, so it is under
     * what the breaker holds for the worker: by an eighth to a third for wide keys, by two thirds for long keys in a
     * full batch, and by far more while a batch is small in the table sized for it, see {@link Armed}.
     *
     * @param unsplitBytes what the operator holds that no generation does yet and no worker either: the promoted
     *                     operator's batch before its split, or a received block before it is admitted
     * @param unsplitKeys the keys of that batch or block
     * @param waitingBytes about what the pages that wait in the input hold
     */
    @Nullable
    Armed armIfDue(long unsplitBytes, long unsplitKeys, long waitingBytes) {
        long resident = spill.residentBytes.get();
        long minimum = spill.scope.minSpillBytes();
        boolean sizePages = resident < minimum || spill.askAgainAtBytes != 0;
        if (sizePages != spill.sizePages) {
            // written when it changes, twice in a run that is refused nothing: the workers read the field beside it with
            // every page, and a store a page would take its line from them as often
            spill.sizePages = sizePages;
        }
        long own = resident + unsplitBytes + waitingBytes;
        boolean whole = own < minimum || spill.askAgainAtBytes != 0;
        if (whole) {
            own += spill.batches.getAsLong();
        }
        if (spill.measureAfterRefusal) {
            // the first question after a refusal, with a page sized for it: what the operator holds is measured here
            spill.measureAfterRefusal = false;
            spill.askAgainAtBytes = spill.askAgainAt(own);
            return null;
        }
        if (own < spill.askAgainAtBytes || spill.scope.mayArm(own) == false) {
            return null;
        }
        // a refusal is asked again by all the operator held
        return spill.arm(whole ? own : own + spill.batches.getAsLong(), unsplitBytes, unsplitKeys);
    }

    /**
     * Whether the driver is to go on sizing pages, one in a few, for what waits in the input: while the generations
     * alone are under the scope's own-state minimum, and again once a decoder was refused, as the point to ask again
     * at is measured by all the operator holds. Past that the pages that wait decide nothing, and are taken by their
     * rows at the bytes a row took in the last one sized: the driver of an operator that is not armed then does with
     * a page what it does without a scope, and asks. The generations only grow while the registry is not armed, so
     * the answer changes once, and once more at a refusal. The driver's, as the question is; false without a spill.
     */
    boolean sizePages() {
        return spill != null && spill.sizePages;
    }

    /**
     * Whether the driver is to size the very next page it hands over: a decoder was just refused, and the point it is
     * asked for again at is taken from the question that follows, with that page. The question that was refused may
     * have come with a size many pages old, see {@link #sizePages}: a point taken from it is passed at once when the
     * pages have grown since, with nothing more held, and is far off when they have shrunk. The driver's; false
     * without a spill.
     */
    boolean sizeNextPage() {
        return spill != null && spill.measureAfterRefusal;
    }

    /**
     * Writes of generations not yet published, which phase two waits for.
     */
    int pendingWrites() {
        return spill == null ? 0 : spill.pendingWrites.get();
    }

    /**
     * Whether a generation waits for a write slot: the workers take no input until it has one. Asked before every
     * page; a registry that has not spilled writes nothing and answers from the one flag.
     */
    boolean writesBacklogged() {
        return spilling() && spill.writesBacklogged();
    }

    /**
     * The same for a caller that has read {@link #stage()} as {@link #SPILLING}.
     */
    boolean spillingWritesBacklogged() {
        return spill.writesBacklogged();
    }

    /**
     * What a driver waits on when a generation waits for a write slot, null when none does: the listener that
     * completes when the next write finishes, success or failure. It is taken with the look, under the lock a write
     * finishes under, so that the write whose end clears the backlog is the one that completes it. A listener taken
     * after the look may be one no write is left to complete, when every write in flight ended between the two.
     */
    @Nullable
    SubscribableListener<Void> backloggedWriteDone() {
        return spilling() ? spill.backloggedWriteDone() : null;
    }

    /**
     * Writes of received generations not yet published; the operator takes no input while there is one.
     */
    int pendingReceivedWrites() {
        return spilling() ? spill.pendingReceivedWrites() : 0;
    }

    /**
     * Completes when no received generation's write is pending; inline if none is.
     */
    SubscribableListener<Void> receivedWritesIdle() {
        return spill == null ? SubscribableListener.nullSuccess() : spill.receivedWritesIdle();
    }

    SpillStatus spillStatus() {
        return spill == null ? SpillStatus.NONE : spill.status();
    }

    /**
     * Splits the operator's current batch into a generation and admits it: resident, or written to a slice run when
     * the admission rule says so. The batch is cleared either way.
     */
    void split(CircuitBreaker breaker, HashAggregationOperator op) {
        if (op.blockHash.numKeys() == 0) {
            return;
        }
        long estimate = spill == null ? 0 : op.estimatedBytesForPartitioning();
        if (spill != null && spill.shouldSpill(estimate)) {
            int keys = op.blockHash.numKeys();
            // what the run will hold: the estimate counts the keys and the states that vary in size, and a state of a
            // fixed size is a word or two for each key
            long written = estimate + (long) keys * Long.BYTES * op.aggregators.size();
            // charged to the root view, so that the codec pool may release the arrays as it serializes them
            PartitionedKeyAndAggs partitioned = splitKeysAndAggs(spill.scope.breaker(), op);
            // handed over before the batch is cleared, as the resident path registers first: the replacement aggregators
            // the clear builds may trip the breaker, and a generation nobody owns by then would keep its charge for good
            spill.write(partitioned, spill.scope.breaker(), false, written);
            op.clearCurrentBatch();
            // generations grow with the budget once they go to disk, which bounds their count and metadata: whoever
            // split this one learns of it here, at its own split, rather than by asking before every page
            op.raiseSplitThresholds(spill.armed.spillSplitThreshold(), Math.ceilDiv(written, keys));
            spill.relieve(estimate, written);
            return;
        }
        if (spill == null) {
            addResident(splitKeysAndAggs(breaker, op), 0, 0);
        } else {
            // the admission rule counts what the resident generations hold
            MeteredBreaker metered = new MeteredBreaker(breaker);
            PartitionedKeyAndAggs partitioned = splitKeysAndAggs(metered, op);
            addResident(partitioned, metered.bytes(), op.blockHash.numKeys());
        }
        op.clearCurrentBatch();
    }

    private void addResident(PartitionedKeyAndAggs partitioned, long bytes, long keys) {
        synchronized (generations) {
            assert combined == null : "a generation admitted after phase two started";
            generations.add(partitioned);
        }
        if (spill != null) {
            spill.residentBytes.addAndGet(bytes);
            spill.residentKeys.addAndGet(keys);
        }
    }

    /**
     * The generations to combine: taken once, by the first partition of phase two, when no more can be admitted.
     */
    private List<Generation> combined() {
        List<Generation> all = combined;
        if (all == null) {
            synchronized (generations) {
                all = combined;
                if (all == null) {
                    all = List.copyOf(generations);
                    if (spill != null) {
                        spill.boundCombiners(all);
                    }
                    combined = all;
                }
            }
        }
        return all;
    }

    /**
     * Whether the worker of this index combines partitions. Every worker does unless generations spilled and a
     * partition is large for the budget: a combining worker holds its partition whole, so then only as many combine at
     * once as the budget has room for. Asked once per partition.
     */
    boolean combines(int workerIndex) {
        if (spill == null) {
            return true;
        }
        // the bound is set with the generations, before they are published
        combined();
        return workerIndex < spill.combiners;
    }

    /**
     * Releases the registry's hold: aborts the writes in flight, which release their generations, and drops the
     * operator's reference. Restores in flight hold their own references; the last one to complete closes it.
     */
    @Override
    public void close() {
        if (spill != null) {
            spill.abortWrites();
        }
        decRef();
    }

    @Override
    protected void closeInternal() {
        List<Generation> all;
        synchronized (generations) {
            all = new ArrayList<>(generations);
            generations.clear();
        }
        for (Generation gen : all) {
            gen.releaseAll(globalBreaker);
        }
        if (spill != null) {
            spill.close();
        }
    }

    Combiner newCombiner(HashAggregationOperator op) {
        return new Combiner(op);
    }

    static PartitionedAggregationBlock splitToPartitionedBlock(CircuitBreaker breaker, HashAggregationOperator op) {
        int numKeys = op.blockHash.numKeys();
        // the block's size only matters to a receiver that may spill, which one of a query that does not never is
        QueryScope scope = op.driverContext.queryScope();
        MeteredBreaker metered = scope != null && scope.spillEnabled() ? new MeteredBreaker(breaker) : null;
        PartitionedKeyAndAggs keysAndAggs = splitKeysAndAggs(metered == null ? breaker : metered, op);
        try {
            var block = new PartitionedAggregationBlock(
                op.driverContext.blockFactory(),
                numKeys,
                keysAndAggs.keys,
                keysAndAggs.aggs.states,
                metered == null ? 1 : metered.bytes()
            );
            keysAndAggs = null;
            return block;
        } finally {
            if (keysAndAggs != null) {
                keysAndAggs.releaseAll(breaker);
            }
        }
    }

    private static PartitionedKeyAndAggs splitKeysAndAggs(CircuitBreaker breaker, HashAggregationOperator op) {
        PartitionedHashTable.PartitionedHashKeys partitionedKeys = null;
        MultiAggsPartitionSplitter aggSplitter = new MultiAggsPartitionSplitter(breaker, op.aggregators);
        try {
            partitionedKeys = ((PartitionedHashTable) op.blockHash).splitPartition(breaker, aggSplitter);
            PartitionedKeyAndAggs result = new PartitionedKeyAndAggs(partitionedKeys, aggSplitter.finishAll(breaker));
            partitionedKeys = null;
            return result;
        } finally {
            aggSplitter.release(breaker);
            if (partitionedKeys != null) {
                partitionedKeys.releaseAll(breaker);
            }
        }
    }

    /**
     * Admits a partitioned block received from an earlier operator, on arrival: its keys and states are taken from
     * the block and either kept or, under the admission rule, written to a slice run. The caller closes the block.
     */
    void addPartitionedBlock(PartitionedAggregationBlock block) {
        boolean write = spill != null && spill.shouldSpill(block.ramBytesUsed());
        var generation = new PartitionedKeyAndAggs(block.takeKeys(), new MultiAggsPartitionedState(block.takeAggs()));
        if (write) {
            // released through the global breaker, the thread-safe account the block was charged against
            spill.write(generation, globalBreaker, true, block.ramBytesUsed());
            spill.relieve(block.ramBytesUsed(), block.ramBytesUsed());
            return;
        }
        addResident(generation, block.ramBytesUsed(), block.getPositionCount());
    }

    /**
     * Combines one partition from every generation, one generation at a time: its keys, then every aggregator's state
     * for them, with one id mapping sized to the largest generation of the partition rather than one per generation.
     * Whether an aggregator must track the groups it has seen is decided before any state is combined, from the
     * all-values flags the generations recorded when they were split.
     * <p>
     * A spilled generation's slice is read ahead, at most {@link #READ_AHEAD} at a time, and decoded on the I/O
     * thread; {@link #advance()} combines what has landed and hands back the next read to wait on.
     */
    final class Combiner implements Releasable {
        private final HashAggregationOperator op;
        private final CircuitBreaker breaker;
        private int[] ids = null;
        /** The partition in progress, or -1. */
        private int partition = -1;
        /** The generations of the partition in progress: frozen once phase two starts. */
        private List<Generation> frozen;
        /** The next generation to combine, and the next to read ahead. */
        private int next;
        private int nextRead;
        private final ArrayDeque<Restore> reads = new ArrayDeque<>(READ_AHEAD);

        Combiner(HashAggregationOperator op) {
            this.op = op;
            this.breaker = op.driverContext.breaker();
        }

        boolean inProgress() {
            return partition != -1;
        }

        /**
         * Starts a partition: clears the worker's batch and decides group tracking.
         */
        void begin(int p) {
            assert partition == -1 : "partition [" + partition + "] still in progress";
            frozen = combined();
            op.clearCurrentBatch();
            List<GroupingAggregator> aggregators = op.aggregators;
            // If some group in any generation is missing a value we need to track groupIds
            for (int i = 0; i < aggregators.size(); i++) {
                for (Generation gen : frozen) {
                    if (gen.hasAllValues(i, p) == false) {
                        aggregators.get(i).aggregatorFunction().selectedMayContainUnseenGroups(new SeenGroupIds.Empty());
                        break;
                    }
                }
            }
            partition = p;
            next = 0;
            nextRead = 0;
        }

        /**
         * Combines the generations whose slices are at hand, resident ones and restored ones in order, reading ahead
         * as it goes. Returns the restore to wait for when the next generation's slice has not landed, or null once
         * every generation of the partition is combined, which ends the partition. A throw ends the partition too: the
         * generation it stopped in is half combined and its restore off the queue, so nothing may go back into it.
         */
        @Nullable
        SpillCompletion<SliceRunReader.Slice> advance() {
            assert partition != -1 : "no partition in progress";
            try {
                return combineAtHand();
            } catch (RuntimeException e) {
                close();
                throw e;
            }
        }

        @Nullable
        private SpillCompletion<SliceRunReader.Slice> combineAtHand() {
            PartitionedBlockHash blockHash = (PartitionedBlockHash) op.blockHash;
            while (true) {
                readAhead();
                if (next == frozen.size()) {
                    partition = -1;
                    frozen = null;
                    return null;
                }
                Generation gen = frozen.get(next);
                if (gen instanceof PartitionedKeyAndAggs resident) {
                    combine(blockHash, resident.keys, resident.aggs.states, resident.keys.keysInPartition(partition));
                    next++;
                    continue;
                }
                Spilled spilled = (Spilled) gen;
                if (spilled.run.hasSlice(partition) == false) {
                    next++;
                    continue;
                }
                Restore head = reads.peekFirst();
                assert head != null && head.generation == next : "restore of generation [" + next + "] not issued";
                if (head.completion.isDone() == false) {
                    return head.completion;
                }
                reads.pollFirst();
                Exception failure = head.completion.failure();
                if (failure != null) {
                    throw failure instanceof RuntimeException runtime ? runtime : new RuntimeException(failure);
                }
                SliceRunReader.Slice slice = head.completion.result();
                try {
                    if (slice.keyCount() != spilled.run.keyCount()[partition]) {
                        throw new IllegalStateException(
                            "partition ["
                                + partition
                                + "] restored ["
                                + slice.keyCount()
                                + "] keys, expected ["
                                + spilled.run.keyCount()[partition]
                                + "]"
                        );
                    }
                    combine(blockHash, slice.keys(), slice.states(), slice.keyCount());
                } finally {
                    slice.release(breaker);
                }
                next++;
            }
        }

        private void readAhead() {
            while (reads.size() < READ_AHEAD && nextRead < frozen.size()) {
                int g = nextRead++;
                if (frozen.get(g) instanceof Spilled spilled && spilled.run.hasSlice(partition)) {
                    reads.addLast(spill.restore(spilled, g, partition));
                }
            }
        }

        private void combine(
            PartitionedBlockHash blockHash,
            PartitionedHashTable.PartitionedHashKeys keys,
            GroupingAggregatorFunction.PartitionedState[] states,
            int numKeys
        ) {
            ensureIds(numKeys);
            boolean appendOnly = blockHash.combinePartition(keys, partition, ids);
            op.rowsAddedInCurrentBatch += numKeys;
            keys.releasePartition(breaker, partition);
            List<GroupingAggregator> aggregators = op.aggregators;
            for (int i = 0; i < aggregators.size(); i++) {
                final var aggregator = aggregators.get(i).aggregatorFunction();
                aggregator.maybeEnsureCapacity(blockHash.numKeys() + 1);
                aggregator.combinePartition(states[i], partition, appendOnly, ids, numKeys);
                states[i].releasePartition(breaker, partition);
            }
        }

        private void ensureIds(int numKeys) {
            final int oldLength = ids == null ? 0 : ids.length;
            if (ids == null || oldLength < numKeys) {
                final int newLength = ArrayUtil.oversize(numKeys, Integer.BYTES);
                breaker.addEstimateBytesAndMaybeBreak((long) (newLength - oldLength) * Integer.BYTES, "PartitionedHashAggregations");
                ids = new int[newLength];
            }
        }

        @Override
        public void close() {
            if (ids != null) {
                breaker.addWithoutBreaking(-(long) ids.length * Integer.BYTES, "PartitionedHashAggregations");
                ids = null;
            }
            // a slice that landed is released through the root view, as one landing after this close is
            Restore read;
            while ((read = reads.pollFirst()) != null) {
                read.discard();
            }
            partition = -1;
            frozen = null;
        }
    }

    /**
     * One slice read in flight; a slice landing after the read was discarded goes straight back to the breaker.
     */
    private final class Restore {
        final int generation;
        final SpillCompletion<SliceRunReader.Slice> completion = new SpillCompletion<>();

        Restore(int generation) {
            this.generation = generation;
        }

        void discard() {
            completion.addListener(ActionListener.wrap(slice -> slice.release(spill.scope.breaker()), e -> {}));
        }
    }

    private sealed interface Generation permits PartitionedKeyAndAggs, Spilled {
        boolean hasAllValues(int aggregator, int partition);

        void releaseAll(CircuitBreaker breaker);
    }

    /**
     * One resident generation: its keys and states, with the all-values flag of every state for every partition read
     * once, when the generation is admitted, so that a combine decides on group tracking without touching the states.
     */
    private record PartitionedKeyAndAggs(
        PartitionedHashTable.PartitionedHashKeys keys,
        MultiAggsPartitionedState aggs,
        boolean[][] allValues
    ) implements Generation {
        PartitionedKeyAndAggs(PartitionedHashTable.PartitionedHashKeys keys, MultiAggsPartitionedState aggs) {
            this(keys, aggs, allValuesOf(aggs.states));
        }

        @Override
        public boolean hasAllValues(int aggregator, int partition) {
            return allValues[aggregator][partition];
        }

        static boolean[][] allValuesOf(GroupingAggregatorFunction.PartitionedState[] states) {
            boolean[][] allValues = new boolean[states.length][PartitionedHashTable.NUM_PARTITIONS];
            for (int i = 0; i < states.length; i++) {
                for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                    allValues[i][p] = states[i].hasAllValues(p);
                }
            }
            return allValues;
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            keys.releaseAll(breaker);
            aggs.releaseAll(breaker);
        }
    }

    /**
     * A generation being written or waiting for a write slot, with what its arrays are charged to. The arrivals count
     * the write's own completion and every queued record's release; the last to arrive releases what the generation
     * still holds, so that no thread releases a partition another is still serializing.
     */
    private record PendingWrite(
        PartitionedKeyAndAggs generation,
        CircuitBreaker breaker,
        boolean received,
        int chunkBytes,
        long startedNanos,
        AtomicInteger outstandingReleases
    ) {
        void arrive() {
            if (outstandingReleases.decrementAndGet() == 0) {
                generation.releaseAll(breaker);
            }
        }
    }

    /**
     * One spilled generation: its published run with the metadata, and the reader over it. A partition without keys
     * has no record and counts as having every value.
     */
    private record Spilled(SliceRunWriter.SliceRun run, SliceRunReader reader) implements Generation {
        @Override
        public boolean hasAllValues(int aggregator, int partition) {
            return run.hasSlice(partition) == false || run.allValues()[aggregator][partition];
        }

        /**
         * What the metadata holds: the key counts, the record sizes and the all-values flags.
         */
        static long metadataBytes(SliceRunWriter.SliceRun run) {
            return (long) PartitionedHashTable.NUM_PARTITIONS * (Integer.BYTES + Long.BYTES + run.allValues().length) + 64;
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            breaker.addWithoutBreaking(-metadataBytes(run));
            Releasables.close(reader);
            deleteQuietly(run.run());
        }
    }

    private static void deleteQuietly(FramedRun run) {
        run.object().delete(ActionListener.wrap(ignored -> {}, e -> {
            logger.debug(() -> "spill run [" + run.name() + "] could not be deleted; the scope's close removes it", e);
        }));
    }

    private record MultiAggsPartitionedState(GroupingAggregatorFunction.PartitionedState[] states) {
        void releaseAll(CircuitBreaker breaker) {
            for (var state : states) {
                state.releaseAll(breaker);
            }
        }
    }

    /**
     * The spill side of the registry: the admission rule, the write of a generation to a slice run and the restore of
     * a slice, with the counters of both. Every write and restore is an asynchronous action of the operator's driver
     * and holds a reference on the registry, so that the decoder outlives whatever decodes on an I/O thread.
     */
    private final class Spill {
        final QueryScope scope;
        final DriverContext driverContext;
        private final Supplier<HashAggregationOperator> decoder;
        private final Configured configured;
        /** What writes and reads a partition; null until the query is armed, so a query far from its budget builds none. */
        @Nullable
        private volatile Codec codec;
        /** See {@link PartitionedHashAggregations#stage()}. */
        volatile int stage;
        /** Set before {@link #stage} says armed, and read after it. */
        private Armed armed;
        private boolean closed;
        /**
         * What the registry's own state must reach before the decoder is asked for again: zero until the breaker
         * refuses it, then twice what the state was or an eighth of the budget more, whichever is less, and a byte
         * more at the least, so that an operator that has not grown is not asked for it again. The driver's, as the
         * question is.
         */
        private long askAgainAtBytes;
        /** See {@link #sizePages}; the driver's, as the question is. */
        private boolean sizePages = true;
        /** See {@link #sizeNextPage}; the driver's, as the question is. */
        private boolean measureAfterRefusal;
        /** False once {@link #relieve} found no resident generation left to send out. */
        private volatile boolean residentLeft = true;
        /** How many workers combine at once in phase two, see {@link #boundCombiners}; read after {@link #combined}. */
        int combiners = Integer.MAX_VALUE;
        final Events events;
        final AtomicLong residentBytes = new AtomicLong();
        /** What the workers say their batches hold, see {@link #armIfDue}; the driver's to read. */
        private final LongSupplier batches;
        /** The keys of what {@link #residentBytes} counts: together they say what a key takes, see {@link #arm}. */
        final AtomicLong residentKeys = new AtomicLong();
        final AtomicInteger pendingWrites = new AtomicInteger();
        private int pendingReceived;
        private SubscribableListener<Void> receivedIdle = SubscribableListener.nullSuccess();
        private int writesInFlight;
        private final ArrayDeque<PendingWrite> queued = new ArrayDeque<>();
        private SubscribableListener<Void> writeDone = new SubscribableListener<>();
        private final Set<FramedRunWriter> writersInFlight = Collections.synchronizedSet(new HashSet<>());
        private final AtomicInteger runNames = new AtomicInteger();
        private int spilledGenerations;
        private final AtomicLong spilledBytes = new AtomicLong();
        private final AtomicLong readBackBytes = new AtomicLong();
        private final AtomicInteger spillRuns = new AtomicInteger();
        private final AtomicLong spillNanos = new AtomicLong();

        Spill(
            QueryScope scope,
            DriverContext driverContext,
            Supplier<HashAggregationOperator> decoder,
            Configured configured,
            LongSupplier batches,
            Events events
        ) {
            this.scope = scope;
            this.driverContext = driverContext;
            this.decoder = decoder;
            this.configured = configured;
            this.batches = batches;
            this.events = events;
        }

        /**
         * Bounds how many workers combine at once, when phase two takes the generations. Phase one keeps what is in
         * flight within three quarters of the budget, and phase two has the same room: a quarter of the budget for
         * the output the driver has yet to take, see {@link #outputPages}, and half of it for the workers combining.
         * Each of those holds its partition in the hash, at about twice its bytes, once more as the pages it is
         * emitting, and the windows of the slices it reads ahead. A partition is as large as its slices and, at the
         * bytes a spilled key takes, its keys in what stayed resident. One worker combines whatever the sizes: a
         * partition larger than a sixth of the budget takes more than its share, and one larger than a quarter may
         * trip the breaker, which is where one level of partitions ends. Nothing bounds a registry that did not
         * spill: its generations fit, and combine as they do without a scope.
         */
        void boundCombiners(List<Generation> all) {
            if (stage != SPILLING) {
                return;
            }
            long[] bytes = new long[PartitionedHashTable.NUM_PARTITIONS];
            long[] residentKeys = new long[PartitionedHashTable.NUM_PARTITIONS];
            long spilledBytes = 0;
            long spilledKeys = 0;
            int window = 0;
            for (Generation generation : all) {
                if (generation instanceof Spilled spilled) {
                    window = Math.max(window, sliceWindowBytes(spilled.reader.reader().header().chunkSize()));
                }
                for (int p = 0; p < bytes.length; p++) {
                    switch (generation) {
                        case Spilled spilled -> {
                            bytes[p] += spilled.run.recordBytes()[p];
                            spilledBytes += spilled.run.recordBytes()[p];
                            spilledKeys += spilled.run.keyCount()[p];
                        }
                        case PartitionedKeyAndAggs resident -> residentKeys[p] += resident.keys.keysInPartition(p);
                    }
                }
            }
            if (window == 0) {
                // no generation got a writer: all of them are resident after all
                return;
            }
            long keyBytes = spilledKeys == 0 ? 0 : Math.ceilDiv(spilledBytes, spilledKeys);
            long largest = 0;
            for (int p = 0; p < bytes.length; p++) {
                largest = Math.max(largest, bytes[p] + residentKeys[p] * keyBytes);
            }
            long each = 3 * largest + READ_AHEAD * 2L * window;
            combiners = Math.clamp(scope.budgetBytes() / 2 / each, 1, Integer.MAX_VALUE);
        }

        /**
         * The admission rule: once one generation spilled, all later ones do; before that, the scope's policy over what
         * an armed registry would hold resident with the generation of {@code estimate} bytes being admitted. A
         * registry that is not armed keeps every generation: the driver arms it, before a page.
         */
        boolean shouldSpill(long estimate) {
            int stage = this.stage;
            if (stage != ARMED) {
                return stage == SPILLING;
            }
            if (scope.shouldSpill(residentBytes.get() + estimate, estimate) == false) {
                return false;
            }
            this.stage = SPILLING;
            return true;
        }

        /**
         * Where a decoder refused with {@code own} bytes held is asked for again: past what was held, whatever the
         * budget, as an eighth of a budget of a few bytes is nothing.
         */
        private long askAgainAt(long own) {
            return Math.max(own + 1, Math.min(2 * own, own + scope.budgetBytes() / 8));
        }

        /**
         * Arms the registry, once: builds the codec, whose decoder is an operator with a hash and aggregators of its
         * own, which a query that never arms does without, and cuts the bounds from the configured shape. Null when
         * the breaker refuses the decoder, which leaves the registry as it was: nothing has been written that needs
         * it. The driver asks again only past the point {@link #askAgainAt} gives, taken from what the first question
         * after the refusal measures, whose page is sized, see {@link #armIfDue}, so that the query may still spill
         * if room is made, and an operator that does not grow trips the breaker once. Null also once the registry has
         * closed: the decoder is an asynchronous action of a driver that may have finished by then.
         * <p>
         * The bounds are sized from what a group takes and from the rows of a page. An operator promoted on groups of
         * its own knows both. One promoted by a received partitioned block has no group and may have seen no page: a
         * group then takes what the generations admitted so far, and the batch or block at hand, hold for each of
         * their keys, which is a split's copy and so no less than a hash's own estimate, and an input page is taken
         * to have an output page's rows.
         */
        @Nullable
        synchronized Armed arm(long own, long unsplitBytes, long unsplitKeys) {
            if (armed != null || closed) {
                return armed;
            }
            HashAggregationOperator op;
            try {
                op = decoder.get();
            } catch (CircuitBreakingException e) {
                logger.debug("no room for the decoder of a spilling aggregation; it is not armed", e);
                // not before the next question has measured what the operator holds, see #sizeNextPage
                askAgainAtBytes = askAgainAt(own);
                measureAfterRefusal = true;
                sizePages = true;
                return null;
            }
            codec = new Codec(
                op,
                (PartitionedBlockHash) op.blockHash,
                op.aggregators.stream().map(GroupingAggregator::aggregatorFunction).toList()
            );
            long budget = scope.budgetBytes();
            long keyBytes = configured.keyBytes();
            if (keyBytes == 0) {
                long keys = residentKeys.get() + unsplitKeys;
                keyBytes = keys == 0 ? 0 : Math.max(1, (residentBytes.get() + unsplitBytes) / keys);
            }
            long pageRows = configured.pageRows() == 0 ? configured.maxPageSize() : configured.pageRows();
            InFlight inFlight = new InFlight(configured.workers(), configured.pagesPerWorker(), false).within(budget, pageRows * keyBytes);
            long share = spillSplitThreshold(budget, inFlight.workers());
            long threshold = Math.min(configured.memoryThreshold(), share);
            // a batch under a bounded budget may be a few pages, far from the keys threshold a hash would be sized for
            long batchKeys = inFlight.bounded() ? pageRows + threshold / keyBytes : Long.MAX_VALUE;
            armed = new Armed(
                inFlight.workers(),
                inFlight.pagesPerWorker(),
                outputPages(budget, configured.maxPageSize() * keyBytes, configured.workers() * configured.pagesPerWorker()),
                threshold,
                share,
                (int) Math.min(configured.keysThreshold(), batchKeys)
            );
            stage = ARMED;
            return armed;
        }

        /**
         * Sends a resident generation out when the query is still past its budget although every new generation
         * goes to disk. Those admitted before the first spill stay, up to the whole budget, while the metadata of the
         * spilled ones and what the workers hold grow on top of them: they are what is left to give back, so the
         * budget stays the line the query returns to rather than the one it started spilling at. One per admission,
         * the oldest first; a query back under its budget keeps the rest for phase two.
         *
         * @param estimate what the admission added, as the admission rule counts it
         * @param written about what the admitted generation's run holds: a resident one is a batch of the same
         *                workers, and its run gets the same chunks
         */
        void relieve(long estimate, long written) {
            if (residentLeft == false || scope.wouldCrossBudget(estimate) == false) {
                return;
            }
            PartitionedKeyAndAggs resident = null;
            synchronized (generations) {
                assert combined == null : "a generation written out after phase two started";
                for (int g = 0; g < generations.size() && resident == null; g++) {
                    if (generations.get(g) instanceof PartitionedKeyAndAggs found) {
                        resident = found;
                        generations.remove(g);
                    }
                }
            }
            if (resident == null) {
                residentLeft = false;
                return;
            }
            // released through the global breaker: the worker whose breaker charged it may be splitting elsewhere
            write(resident, globalBreaker, false, written);
        }

        synchronized int pendingReceivedWrites() {
            return pendingReceived;
        }

        synchronized SubscribableListener<Void> receivedWritesIdle() {
            return receivedIdle;
        }

        private synchronized void beginReceived() {
            if (pendingReceived++ == 0) {
                receivedIdle = new SubscribableListener<>();
            }
        }

        private void endReceived() {
            SubscribableListener<Void> idle = null;
            synchronized (this) {
                if (--pendingReceived == 0) {
                    idle = receivedIdle;
                }
            }
            if (idle != null) {
                idle.onResponse(null);
            }
        }

        /**
         * Writes a generation to a slice run of its own and publishes it, or queues it when {@link #MAX_WRITES_IN_FLIGHT}
         * are being written. The generation's arrays are released, through {@code breaker}, as the codec serializes
         * them; {@code breaker} must be safe to use from the codec pool.
         *
         * @param written about what the generation's run will hold, which sizes its chunks, see {@link #sliceChunkBytes}
         */
        void write(PartitionedKeyAndAggs generation, CircuitBreaker breaker, boolean received, long written) {
            try {
                // a driver that has finished refuses: a worker may still be splitting when the operator closes
                driverContext.addAsyncAction();
            } catch (IllegalStateException e) {
                generation.releaseAll(breaker);
                throw e;
            }
            synchronized (generations) {
                if (spilledGenerations + pendingWrites.get() >= MAX_SPILLED_GENERATIONS) {
                    driverContext.removeAsyncAction();
                    generation.releaseAll(breaker);
                    throw new ElasticsearchStatusException(
                        "aggregation spilled [{}] generations, the most it may, each a share of the query's budget; raise"
                            + " esql.spill.query_budget",
                        RestStatus.TOO_MANY_REQUESTS,
                        MAX_SPILLED_GENERATIONS
                    );
                }
                pendingWrites.incrementAndGet();
            }
            if (received) {
                beginReceived();
            }
            mustIncRef();
            PendingWrite pending = new PendingWrite(
                generation,
                breaker,
                received,
                sliceChunkBytes(written),
                System.nanoTime(),
                new AtomicInteger(1)
            );
            boolean start;
            synchronized (this) {
                start = writesInFlight < MAX_WRITES_IN_FLIGHT;
                if (start) {
                    writesInFlight++;
                } else {
                    queued.addLast(pending);
                }
            }
            if (start) {
                start(pending);
            }
        }

        synchronized boolean writesBacklogged() {
            return queued.isEmpty() == false;
        }

        synchronized SubscribableListener<Void> backloggedWriteDone() {
            // queued behind a write in flight, whose end completes this very listener
            return queued.isEmpty() ? null : writeDone;
        }

        /**
         * Writes one generation to a run of its own. The run holds a record per non-empty partition, 256 at most, so its
         * index, which the writer counts without a check, takes the breaker at most 3kb past its limit while it grows
         * and 8kb more for its copy at the finish: 11kb a run, 45kb for the {@link #MAX_WRITES_IN_FLIGHT} written at once.
         */
        private void start(PendingWrite pending) {
            String name = "aggregation-" + runNames.getAndIncrement();
            var options = new FramedRunWriter.Options(FramedRunLayout.KIND_SLICE, pending.chunkBytes(), 2, FramedRunMaxima.DEFAULT);
            // set once the run has a writer: until then the generation is whole
            AtomicBoolean created = new AtomicBoolean();
            SubscribableListener.<FramedRunWriter>newForked(
                l -> FramedRunWriter.create(scope.spillScope(), name, scope.breaker(), scope.codecExecutor(), options, l)
            ).<SliceRunWriter.SliceRun>andThen((l, writer) -> {
                created.set(true);
                appendAll(writer, pending, l);
            })
                .<Spilled>andThen((l, run) -> open(run, pending.chunkBytes(), l))
                .addListener(ActionListener.runAfter(ActionListener.wrap(spilled -> {
                    spillRuns.incrementAndGet();
                    spilledBytes.addAndGet(spilled.run().run().footer().logicalBytes());
                    spillNanos.addAndGet(System.nanoTime() - pending.startedNanos());
                    synchronized (generations) {
                        generations.add(spilled);
                        spilledGenerations++;
                        pendingWrites.decrementAndGet();
                    }
                    if (pending.received()) {
                        endReceived();
                    }
                    events.generationPublished();
                }, e -> {
                    if (created.get() == false) {
                        // refused its buffers, or failed by the store, before a record left: the generation stays
                        // resident and the query alive, and a later admission sends it out again
                        logger.debug("no writer for a generation of a spilling aggregation; it stays resident", e);
                        synchronized (generations) {
                            generations.add(pending.generation());
                            pendingWrites.decrementAndGet();
                        }
                        residentLeft = true;
                        if (pending.received()) {
                            endReceived();
                        }
                        events.generationPublished();
                        return;
                    }
                    pendingWrites.decrementAndGet();
                    if (pending.received()) {
                        endReceived();
                    }
                    // only the finish reports, and what it hears of a record that failed is the writer's note of it:
                    // the refusal, the store's limit or the rejection under the note is the query's failure
                    RuntimeException own = SpillReplay.ownFailure(e);
                    events.failed(own == null ? e : own);
                }), () -> {
                    // the partitions went as they were serialized; the generation's base arrays go once every record's
                    // release has run, which may be after this when the codec thread is still inside the last record. A
                    // generation without a writer went back whole
                    if (created.get()) {
                        pending.arrive();
                    }
                    PendingWrite next;
                    SubscribableListener<Void> done;
                    synchronized (this) {
                        next = queued.pollFirst();
                        if (next == null) {
                            writesInFlight--;
                        }
                        done = writeDone;
                        writeDone = new SubscribableListener<>();
                    }
                    done.onResponse(null);
                    if (next != null) {
                        start(next);
                    }
                    decRef();
                    driverContext.removeAsyncAction();
                }));
        }

        /**
         * Lets the queued generations go without writing them: the operator is closing.
         */
        private void dropQueued() {
            List<PendingWrite> dropped;
            SubscribableListener<Void> done;
            synchronized (this) {
                dropped = new ArrayList<>(queued);
                queued.clear();
                done = writeDone;
                writeDone = new SubscribableListener<>();
            }
            for (PendingWrite pending : dropped) {
                pending.generation().releaseAll(pending.breaker());
                pendingWrites.decrementAndGet();
                if (pending.received()) {
                    endReceived();
                }
                decRef();
                driverContext.removeAsyncAction();
            }
            done.onResponse(null);
        }

        /**
         * Queues every non-empty partition. Each record's release runs where the codec finished with it and counts
         * down on the write's arrivals, so that the generation's base arrays go only once no thread touches a partition.
         */
        private void appendAll(FramedRunWriter writer, PendingWrite pending, ActionListener<SliceRunWriter.SliceRun> listener) {
            writersInFlight.add(writer);
            boolean closedMeanwhile;
            synchronized (this) {
                closedMeanwhile = closed;
            }
            if (closedMeanwhile) {
                // created after the close aborted the writers it found, or while it looked: the close sets the flag
                // before it looks and this adds before it reads, so one of the two aborts it, and an abort may come
                // twice. The generation goes back whole with the failure, which a closed operator does not report
                writersInFlight.remove(writer);
                writer.abort(
                    ActionListener.running(
                        () -> listener.onFailure(new TaskCancelledException("the aggregation closed before its generation was written"))
                    )
                );
                return;
            }
            PartitionedKeyAndAggs generation = pending.generation();
            CircuitBreaker breaker = pending.breaker();
            GroupingAggregatorFunction.PartitionedState[] states = generation.aggs.states;
            SliceRunWriter slice = new SliceRunWriter(writer, states.length);
            try {
                for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                    final int partition = p;
                    final int count = generation.keys.keysInPartition(partition);
                    if (count == 0) {
                        releasePartition(generation, breaker, partition);
                        continue;
                    }
                    boolean[] allValues = new boolean[states.length];
                    List<CheckedConsumer<StreamOutput, IOException>> stateWriters = new ArrayList<>(states.length);
                    for (int i = 0; i < states.length; i++) {
                        allValues[i] = generation.hasAllValues(i, partition);
                        final GroupingAggregatorFunction.PartitionedState state = states[i];
                        stateWriters.add(out -> state.writePartition(partition, count, out));
                    }
                    pending.outstandingReleases().incrementAndGet();
                    boolean queued = false;
                    try {
                        slice.append(
                            partition,
                            count,
                            allValues,
                            out -> codec.hash.writePartitionKeys(generation.keys, partition, out),
                            stateWriters,
                            () -> {
                                releasePartition(generation, breaker, partition);
                                pending.arrive();
                            },
                            ActionListener.noop()
                        );
                        queued = true;
                    } finally {
                        if (queued == false) {
                            // refused before it was queued: nothing releases it but the generation's own release
                            pending.outstandingReleases().decrementAndGet();
                        }
                    }
                }
            } catch (Exception e) {
                // the queued records are released by the abort, the rest by the generation's release once it is done
                writersInFlight.remove(writer);
                writer.abort(ActionListener.running(() -> listener.onFailure(e)));
                return;
            }
            slice.finish(ActionListener.runBefore(listener, () -> writersInFlight.remove(writer)));
        }

        /**
         * Charges the generation's metadata and opens the run for reading; a failure lets the published run go.
         */
        private void open(SliceRunWriter.SliceRun run, int chunkBytes, ActionListener<Spilled> listener) {
            long metadataBytes = Spilled.metadataBytes(run);
            try {
                scope.breaker().addEstimateBytesAndMaybeBreak(metadataBytes, "spilled generation");
            } catch (CircuitBreakingException e) {
                deleteQuietly(run.run());
                listener.onFailure(e);
                return;
            }
            FramedRunReader.open(
                run.run().name(),
                run.run().object(),
                scope.breaker(),
                FramedRunMaxima.DEFAULT,
                sliceWindowBytes(chunkBytes),
                ActionListener.wrap(
                    reader -> listener.onResponse(
                        new Spilled(run, new SliceRunReader(reader, codec.hash, codec.functions, scope.breaker()))
                    ),
                    e -> {
                        scope.breaker().addWithoutBreaking(-metadataBytes);
                        deleteQuietly(run.run());
                        listener.onFailure(e);
                    }
                )
            );
        }

        private static void releasePartition(PartitionedKeyAndAggs generation, CircuitBreaker breaker, int partition) {
            generation.keys.releasePartition(breaker, partition);
            for (GroupingAggregatorFunction.PartitionedState state : generation.aggs.states) {
                state.releasePartition(breaker, partition);
            }
        }

        /**
         * Issues the read of one slice; the slice is decoded on the I/O thread and charged to the root view.
         */
        Restore restore(Spilled spilled, int generation, int partition) {
            Restore restore = new Restore(generation);
            driverContext.addAsyncAction();
            mustIncRef();
            long started = System.nanoTime();
            ActionListener<SliceRunReader.Slice> listener = ActionListener.runAfter(ActionListener.wrap(slice -> {
                readBackBytes.addAndGet(spilled.run.recordBytes()[partition]);
                spillNanos.addAndGet(System.nanoTime() - started);
                restore.completion.listener().onResponse(slice);
                events.restoreLanded();
            }, e -> {
                Exception failure = e instanceof CircuitBreakingException
                    ? e
                    : new IllegalStateException("failed to restore partition [" + partition + "] of a spilled aggregation", e);
                restore.completion.listener().onFailure(failure);
                events.failed(failure);
                events.restoreLanded();
            }), () -> {
                decRef();
                driverContext.removeAsyncAction();
            });
            try {
                spilled.reader.readSlice(partition, listener);
            } catch (Exception e) {
                if (restore.completion.isDone() == false) {
                    listener.onFailure(e);
                } else {
                    throw e;
                }
            }
            return restore;
        }

        void abortWrites() {
            synchronized (this) {
                // the driver finishes its context after this: nothing arms from here on
                closed = true;
            }
            dropQueued();
            List<FramedRunWriter> writers;
            synchronized (writersInFlight) {
                writers = new ArrayList<>(writersInFlight);
            }
            for (FramedRunWriter writer : writers) {
                writer.abort(ActionListener.noop());
            }
        }

        SpillStatus status() {
            return new SpillStatus(spilledBytes.get(), readBackBytes.get(), spillRuns.get(), spillNanos.get());
        }

        void close() {
            Codec built = codec;
            if (built != null) {
                built.decoder.close();
            }
        }
    }

    private record Codec(HashAggregationOperator decoder, PartitionedBlockHash hash, List<GroupingAggregatorFunction> functions) {}

    /**
     * Charges and releases through its parent and counts what passes, so that a generation's size is known from the
     * split that produced it, whatever account the arrays end up released against.
     */
    private static final class MeteredBreaker implements DelegatingCircuitBreaker {
        private final CircuitBreaker parent;
        private long bytes;

        MeteredBreaker(CircuitBreaker parent) {
            this.parent = parent;
        }

        long bytes() {
            return bytes;
        }

        @Override
        public CircuitBreaker parentBreaker() {
            return parent;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            parent.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            parent.addEstimateBytesAndMaybeBreak(bytes, label);
            this.bytes += bytes;
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            parent.addWithoutBreaking(bytes);
            this.bytes += bytes;
        }

        @Override
        public long getUsed() {
            return parent.getUsed();
        }

        @Override
        public long getLimit() {
            return parent.getLimit();
        }

        @Override
        public double getOverhead() {
            return parent.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return parent.getTrippedCount();
        }

        @Override
        public String getName() {
            return parent.getName();
        }

        @Override
        public Durability getDurability() {
            return parent.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            parent.setLimitAndOverhead(limit, overhead);
        }
    }

    private static class MultiAggsPartitionSplitter implements PartitionedHashTable.PartitionSplitter {
        final GroupingAggregatorFunction.PartitionSplitter[] splitters;

        MultiAggsPartitionSplitter(CircuitBreaker breaker, List<GroupingAggregator> aggregators) {
            this.splitters = new GroupingAggregatorFunction.PartitionSplitter[aggregators.size()];
            boolean success = false;
            try {
                for (int i = 0; i < splitters.length; i++) {
                    splitters[i] = aggregators.get(i).aggregatorFunction().createPartitioningSplitter(breaker);
                }
                success = true;
            } finally {
                if (success == false) {
                    release(breaker);
                }
            }
        }

        public MultiAggsPartitionedState finishAll(CircuitBreaker breaker) {
            GroupingAggregatorFunction.PartitionedState[] states = new GroupingAggregatorFunction.PartitionedState[splitters.length];
            boolean success = false;
            try {
                for (int i = 0; i < splitters.length; i++) {
                    states[i] = splitters[i].finish();
                }
                success = true;
            } finally {
                if (success == false) {
                    for (var state : states) {
                        if (state != null) {
                            state.releaseAll(breaker);
                        }
                    }
                }
            }
            return new MultiAggsPartitionedState(states);
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            for (var splitter : splitters) {
                splitter.split(firstId, shiftedIds, batchSize, batchPartitionCounts, partitionOffsets);
            }
        }

        @Override
        public void release(CircuitBreaker breaker) {
            for (int i = 0; i < splitters.length; i++) {
                var splitter = splitters[i];
                if (splitter != null) {
                    splitters[i] = null;
                    splitter.release(breaker);
                }
            }
        }
    }
}
