/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocOriginTable;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.spill.DriverSpillOperation;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executor;

/**
 * An operator that sorts "rows" of values by encoding the values to sort on, as bytes (using BytesRef). Each data type is encoded
 * in a specific way, defined by methods of a TopNEncoder. All the values used to sort a specific row (think of column/block 3
 * and column/block 6) are converted/encoded in a byte array and the concatenated bytes are all compared in bulk.
 * For now, the only values that have a special "treatment" when it comes to encoding are the text-based ones (text, keyword, ip, version).
 * For each "special" encoding there is should be new TopNEncoder implementation. See {@link TopNEncoder#UTF8} for
 * encoding regular "text" and "keyword" data types. See LocalExecutionPlanner for which data type uses which encoder.
 *
 * This Operator will not be able to sort binary values (encoded as BytesRef) because the bytes used as separator and "null"s can appear
 * as valid bytes inside a binary value.
 */
public class TopNOperator implements Operator, Accountable {
    static final byte SMALL_NULL = 0x01; // "null" representation for "nulls first"
    static final byte BIG_NULL = 0x02; // "null" representation for "nulls last"

    /** Opts the operator into parallel workers; promotion is one-way once {@code promotionThresholdRows} is crossed. */
    public record ParallelWorkerConfig(Executor executor, int workerCount, int maxInFlightPages, long promotionThresholdRows) {}

    /**
     * Configures the cross-driver global top-K merge: a {@link SharedGlobalTopK} shared across all
     * drivers, merged every {@code batchPages} pages or whenever a driver's pending-keys list reaches
     * {@code maxPendingKeys} entries, whichever comes first.
     */
    public record GlobalTopKMergeConfig(SharedGlobalTopK.Supplier globalTopK, int batchPages, int maxPendingKeys) {}

    public enum InputOrdering {
        SORTED,
        NOT_SORTED
    }

    /**
     * Fills {@link TopNRow}s from page data. Handles both sort-key encoding and value
     * extraction, and tracks pre-allocation sizes for key and value buffers.
     */
    static final class RowFiller {
        private final ValueExtractor[] valueExtractors;
        private final KeyExtractor[] keyExtractors;

        private int keyPreAllocSize = 0;
        private int valuePreAllocSize = 0;

        RowFiller(
            List<ElementType> elementTypes,
            List<TopNEncoder> encoders,
            List<SortOrder> sortOrders,
            boolean[] channelInKey,
            Page page
        ) {
            valueExtractors = new ValueExtractor[page.getBlockCount()];
            for (int b = 0; b < valueExtractors.length; b++) {
                valueExtractors[b] = ValueExtractor.extractorFor(
                    elementTypes.get(b),
                    encoders.get(b).toUnsortable(),
                    channelInKey[b],
                    page.getBlock(b)
                );
            }
            keyExtractors = new KeyExtractor[sortOrders.size()];
            for (int k = 0; k < keyExtractors.length; k++) {
                SortOrder so = sortOrders.get(k);
                keyExtractors[k] = KeyExtractor.extractorFor(
                    elementTypes.get(so.channel),
                    encoders.get(so.channel),
                    so.asc,
                    so.nul(),
                    so.nonNul(),
                    page.getBlock(so.channel)
                );
            }
        }

        int preAllocatedKeysSize() {
            return keyPreAllocSize;
        }

        int preAllocatedValueSize() {
            return valuePreAllocSize;
        }

        void writeKey(int position, TopNRow row) {
            for (KeyExtractor keyExtractor : keyExtractors) {
                keyExtractor.writeKey(row.keys, position);
            }
            keyPreAllocSize = newPreAllocSize(row.keys, keyPreAllocSize);
        }

        void writeValues(int position, TopNRow destination) {
            for (ValueExtractor e : valueExtractors) {
                var refCounted = e.getRefCountedForShard(position);
                if (refCounted != null) {
                    destination.setShardRefCounted(refCounted);
                }
                e.writeValue(destination.values, position);
            }
            valuePreAllocSize = newPreAllocSize(destination.values, valuePreAllocSize);
        }

        /**
         * Pre-allocation size heuristic: use the larger of the current builder length and half
         * the previous pre-alloc size, so the size decays after a single unusually large row.
         */
        private static int newPreAllocSize(BreakingBytesRefBuilder builder, int sparePreAllocSize) {
            return Math.max(builder.length(), sparePreAllocSize / 2);
        }
    }

    public record SortOrder(int channel, boolean asc, boolean nullsFirst) {

        private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(SortOrder.class);

        @Override
        public String toString() {
            return "SortOrder[channel=" + this.channel + ", asc=" + this.asc + ", nullsFirst=" + this.nullsFirst + "]";
        }

        byte nul() {
            return nullsFirst ? SMALL_NULL : BIG_NULL;
        }

        byte nonNul() {
            return nullsFirst ? BIG_NULL : SMALL_NULL;
        }
    }

    public record TopNOperatorFactory(
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<SortOrder> sortOrders,
        int maxPageRows,
        long jumboPageBytes,
        InputOrdering inputOrdering,
        @Nullable SharedMinCompetitive.Supplier minCompetitive,
        @Nullable GlobalTopKMergeConfig globalTopKMerge,
        @Nullable ParallelWorkerConfig parallelWorkerConfig
    ) implements OperatorFactory {
        /** Backward-compat: no global merge, no parallel workers. */
        public TopNOperatorFactory(
            int topCount,
            List<ElementType> elementTypes,
            List<TopNEncoder> encoders,
            List<SortOrder> sortOrders,
            int maxPageRows,
            long jumboPageBytes,
            InputOrdering inputOrdering,
            @Nullable SharedMinCompetitive.Supplier minCompetitive
        ) {
            this(topCount, elementTypes, encoders, sortOrders, maxPageRows, jumboPageBytes, inputOrdering, minCompetitive, null, null);
        }

        /** Backward-compat: no global merge. */
        public TopNOperatorFactory(
            int topCount,
            List<ElementType> elementTypes,
            List<TopNEncoder> encoders,
            List<SortOrder> sortOrders,
            int maxPageRows,
            long jumboPageBytes,
            InputOrdering inputOrdering,
            @Nullable SharedMinCompetitive.Supplier minCompetitive,
            @Nullable ParallelWorkerConfig parallelWorkerConfig
        ) {
            this(
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                maxPageRows,
                jumboPageBytes,
                inputOrdering,
                minCompetitive,
                null,
                parallelWorkerConfig
            );
        }

        public TopNOperatorFactory {
            for (ElementType e : elementTypes) {
                if (e == null) {
                    throw new IllegalArgumentException("ElementType not known");
                }
            }
        }

        @Override
        public TopNOperator get(DriverContext driverContext) {
            return new TopNOperator(
                driverContext.blockFactory(),
                driverContext.blockFactory().breaker(),
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                maxPageRows,
                jumboPageBytes,
                inputOrdering,
                minCompetitive,
                globalTopKMerge,
                parallelWorkerConfig,
                driverContext,
                null
            );
        }

        @Override
        public String describe() {
            return "TopNOperator[count="
                + topCount
                + ", elementTypes="
                + elementTypes
                + ", encoders="
                + encoders
                + ", sortOrders="
                + sortOrders
                + ", inputOrdering="
                + inputOrdering
                + "]";
        }
    }

    private final BlockFactory blockFactory;
    private final CircuitBreaker breaker;

    @Nullable
    private final ParallelWorkerConfig parallelWorkerConfig;

    /**
     * Maximum number of rows per output page.
     */
    private final int maxPageRows;
    /**
     * If a page has more than this many bytes we stop after the current row and
     * emit that page. Then start a new page for the next row.
     */
    private final long jumboPageBytes;

    private final List<ElementType> elementTypes;
    /**
     * The encoders of this operator, with detached {@code _doc} columns bound to {@link #originTable}.
     */
    private final List<TopNEncoder> encoders;
    /**
     * Numbers the origins of detached {@code _doc} rows, {@code null} if no column holds them.
     */
    @Nullable
    private final DocOriginTable originTable;
    private final List<SortOrder> sortOrders;
    private final boolean[] channelInKey;

    /**
     * Tracker for the minimum competitive value. If this is null no one is listening
     * for the min competitive so we don't track it.
     */
    @Nullable
    private final SharedMinCompetitive minCompetitive;

    @Nullable
    private final SharedMinCompetitive.Supplier minCompetitiveSupplier;

    @Nullable
    private final GlobalTopKMergeConfig globalTopKMergeConfig;

    @Nullable
    private SharedGlobalTopK globalTopK;

    /**
     * Reusable scratch list of uncontributed sort-key views gathered from {@link #inputQueue}
     * during {@link #flushPendingGlobalKeys()}. Walking only surviving uncontributed heap entries
     * bounds each merge to at most {@code topCount} keys rather than all rows that ever entered
     * the local heap.
     * <p>
     * {@code null} when no {@link GlobalTopKMergeConfig} is active.
     */
    @Nullable
    private final List<BytesRef> pendingGlobalKeys;

    private int uncontributedGlobalKeys;
    private int globalTopKBatchPages;
    private int globalTopKMaxPendingKeys;

    /**
     * How many times {@link #minCompetitive} was updated.
     */
    private int minCompetitiveUpdates;

    TopNQueue inputQueue;
    private TopNRow spare;

    private ReleasableIterator<Page> output;

    private long receiveNanos;
    private long emitNanos;

    /**
     * Count of pages that have been received by this operator.
     */
    private int pagesReceived;

    /**
     * Count of pages that have been emitted by this operator.
     */
    private int pagesEmitted;

    /**
     * Count of rows this operator has received.
     */
    private long rowsReceived;

    /**
     * Count of rows this operator has emitted.
     */
    private long rowsEmitted;

    private final InputOrdering inputOrdering;

    // ---- spilling: the value run, see TopNValueStore

    /**
     * Where the value store appears, present exactly when the query may spill. Null otherwise, and the operator is then
     * the one that never spills: no path below reads anything else of the value run.
     */
    @Nullable
    private final LazyValueStore valueStore;
    /** Whether {@link #valueStore} is this operator's to close, rather than the parallel operator's it is a worker of. */
    private final boolean ownsValueStore;
    /**
     * The value run and all it knows, null until the query is half way to its budget: an operator of a query that
     * stays clear of its budget makes neither a store nor a lane, and its rows are plain {@link TopNRow}s.
     */
    @Nullable
    private ValueRun run;
    /**
     * Whether every page reaches this operator after {@link #needsInput} said it may, as a driver feeds its operators:
     * the value run may then keep the rest of a page for later. Not so for the workers and the merge target of the
     * parallel operator, which take the pages of an exchange buffer as they come.
     */
    private boolean pagesFollowNeedsInput;

    public TopNOperator(
        BlockFactory blockFactory,
        CircuitBreaker breaker,
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<SortOrder> sortOrders,
        int maxPageRows,
        long jumboPageBytes,
        InputOrdering inputOrdering,
        @Nullable SharedMinCompetitive.Supplier minCompetitiveSupplier
    ) {
        this(
            blockFactory,
            breaker,
            topCount,
            elementTypes,
            encoders,
            sortOrders,
            maxPageRows,
            jumboPageBytes,
            inputOrdering,
            minCompetitiveSupplier,
            null,
            null,
            null,
            null
        );
    }

    /**
     * @param driverContext the driver's, for the value store's operations; null keeps the values in memory whatever the
     *                      query's scope
     * @param sharedStore the store of the operator this one is a worker of, under the parallel operator: sharing it, a
     *                    row keeps its pointer through the merge; null for a store of this operator's own
     */
    private TopNOperator(
        BlockFactory blockFactory,
        CircuitBreaker breaker,
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<SortOrder> sortOrders,
        int maxPageRows,
        long jumboPageBytes,
        InputOrdering inputOrdering,
        @Nullable SharedMinCompetitive.Supplier minCompetitiveSupplier,
        @Nullable GlobalTopKMergeConfig globalTopKMergeConfig,
        @Nullable ParallelWorkerConfig parallelWorkerConfig,
        @Nullable DriverContext driverContext,
        @Nullable LazyValueStore sharedStore
    ) {
        TopNQueue inputQueue = null;
        SharedMinCompetitive minCompetitive = null;
        SharedGlobalTopK globalTopK = null;
        DocOriginTable originTable = null;
        boolean success = false;
        try {
            originTable = DocVectorEncoder.originTableFor(encoders, breaker);
            inputQueue = TopNQueue.build(breaker, topCount);
            minCompetitive = minCompetitiveSupplier == null ? null : minCompetitiveSupplier.get();
            if (globalTopKMergeConfig != null) {
                globalTopK = globalTopKMergeConfig.globalTopK().get();
                globalTopKBatchPages = globalTopKMergeConfig.batchPages();
                globalTopKMaxPendingKeys = globalTopKMergeConfig.maxPendingKeys();
            }
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(inputQueue, minCompetitive, globalTopK, originTable);
            }
        }
        this.originTable = originTable;
        this.encoders = originTable == null ? encoders : DocVectorEncoder.withOrigins(encoders, originTable);
        this.inputQueue = inputQueue;
        this.minCompetitive = minCompetitive;
        this.minCompetitiveSupplier = minCompetitiveSupplier;
        this.globalTopKMergeConfig = globalTopKMergeConfig;
        this.globalTopK = globalTopK;
        this.pendingGlobalKeys = globalTopK != null ? new ArrayList<>() : null;
        this.blockFactory = blockFactory;
        this.breaker = breaker;
        this.maxPageRows = maxPageRows;
        this.jumboPageBytes = jumboPageBytes;
        this.elementTypes = elementTypes;
        this.sortOrders = sortOrders;
        this.inputOrdering = inputOrdering;
        this.channelInKey = new boolean[elementTypes.size()];
        for (SortOrder so : sortOrders) {
            channelInKey[so.channel] = true;
        }
        this.parallelWorkerConfig = parallelWorkerConfig;
        if (sharedStore != null) {
            this.valueStore = sharedStore;
            this.ownsValueStore = false;
        } else {
            QueryScope scope = driverContext == null ? null : driverContext.queryScope();
            this.valueStore = scope != null && scope.spillEnabled() ? new LazyValueStore(driverContext, scope) : null;
            this.ownsValueStore = valueStore != null;
        }
        this.pagesFollowNeedsInput = sharedStore == null;
    }

    @Override
    public boolean needsInput() {
        return run == null ? output == null : run.needsInput();
    }

    /**
     * The value store, for tests of what went to it; null until a value run was armed.
     */
    @Nullable
    TopNValueStore valueStore() {
        return valueStore == null ? null : valueStore.created();
    }

    /**
     * The records a segment of the value store takes, see {@link TopNValueStore#SEGMENT_RECORDS}, for a test that fills
     * segments with a heap it can afford. Before the first page: the store is made by the page that arms a run.
     */
    void valueSegmentRecords(int segmentRecords) {
        assert valueStore.created() == null : "the store exists";
        valueStore.segmentRecords = segmentRecords;
    }

    @Override
    public void addInput(Page page) {
        // A switch and no more: the two methods are compiled apart, and an operator that never spills runs the first.
        if (valueStore == null || addInputWithRun(page) == false) {
            addInputResident(page);
        }
    }

    /**
     * {@link #addInput} for a page that no value run takes, all of it, from the clock to the release of the page. It
     * is the method an operator has that never spills, to the letter, and stays so: what is compiled for a query
     * that does not spill is then what is compiled without the feature, with nothing of spilling to grow it.
     */
    private void addInputResident(Page page) {
        long start = System.nanoTime();
        boolean modified = false;
        /*
         * Since row tracks memory we have to be careful to close any unused rows,
         * including any rows that fail while constructing because they allocate
         * too much memory. The simplest way to manage that is this try/finally
         * block and the mutable row variable here.
         *
         * If you exit the try/finally block and row is non-null it's always unused
         * and must be closed. That happens either because it's overflow from the
         * inputQueue or because we hit an allocation failure while building it.
         */
        try {
            if (inputQueue.topCount <= 0) {
                return;
            }
            RowFiller rowFiller = new RowFiller(elementTypes, encoders, sortOrders, channelInKey, page);

            for (int i = 0; i < page.getPositionCount(); i++) {
                if (spare == null) {
                    spare = new TopNRow(breaker, rowFiller.preAllocatedKeysSize(), rowFiller.preAllocatedValueSize());
                } else {
                    spare.clear();
                }
                rowFiller.writeKey(i, spare);

                // This is `inputQueue.insertWithOverflow` followed by filling in the value only if we inserted.
                // We must write values BEFORE modifying the queue so that if writeValues throws (e.g. circuit
                // breaker), spare is not left in both the queue and the spare field (which would double-close).
                if (inputQueue.size() < inputQueue.topCount) {
                    // Heap not yet full, just add elements
                    rowFiller.writeValues(i, spare);
                    if (globalTopK != null) {
                        spare.contributed = false;
                        uncontributedGlobalKeys++;
                    }
                    inputQueue.add(spare);
                    spare = null;
                    modified = true;
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputQueue.lessThan(inputQueue.top(), spare)) {
                    // Heap full AND this node fits in it.
                    TopNRow nextSpare = inputQueue.top();
                    rowFiller.writeValues(i, spare);
                    if (globalTopK != null) {
                        boolean evictedWasUncontributed = nextSpare.contributed == false;
                        spare.contributed = false;
                        if (evictedWasUncontributed == false) {
                            uncontributedGlobalKeys++;
                        }
                    }
                    inputQueue.updateTop(spare);
                    spare = nextSpare;
                    modified = true;
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputOrdering == InputOrdering.SORTED) {
                    /*
                     The queue (min-heap) is full and we have sorted input for the input page. Any other element that comes after the one
                     we just compared will be greater or equal than any other one in the queue, so we can short circuit the execution here.

                     Note we always need to check whether the min-heap top's is greater or equal than the current element. For example: we
                     could have processed all the data from a first data node, have a full queue (a partial result), but a page from a
                     second data node could interleave with our partial result in arbitrary ways.
                     */
                    break;
                }
            }

            if (modified) {
                updateMinCompetitive();
            }

        } finally {
            page.releaseBlocks();
            pagesReceived++;
            rowsReceived += page.getPositionCount();
            try {
                maybeMergeGlobalTopK();
            } finally {
                receiveNanos += System.nanoTime() - start;
            }
        }
    }

    /**
     * {@link #addInput} for an operator whose query may spill. Returns false, the page untouched, when no value run
     * is armed for the page, which is then {@link #addInputResident}'s: an operator far from arming pays one question
     * here, {@link #mayArmRun}, and not the clock. Otherwise the page is this method's, to its release: the run's own
     * loop after the switch, and before it the loop of {@link #addInputResident} with the backstop of
     * {@link #spillAfterTrip} at the three places a row can trip the breaker before it enters the heap. The three
     * loops change together.
     */
    private boolean addInputWithRun(Page page) {
        if (inputQueue.topCount <= 0 || (run == null && mayArmRun() == false)) {
            return false;
        }
        long start = System.nanoTime();
        boolean taken = true;
        try {
            boolean toRun = startPage(page);
            if (run == null) {
                // the heap is not worth a run
                taken = false;
                return false;
            }
            RowFiller rowFiller = new RowFiller(elementTypes, encoders, sortOrders, channelInKey, page);
            if (toRun) {
                // the second regime: the rows this page adds hand their values to the lane
                if (run.addRows(page, rowFiller, 0)) {
                    updateMinCompetitive();
                }
                return true;
            }

            boolean modified = false;
            for (int i = 0; i < page.getPositionCount(); i++) {
                try {
                    if (spare == null) {
                        spare = new TopNRow(breaker, rowFiller.preAllocatedKeysSize(), rowFiller.preAllocatedValueSize());
                    } else {
                        spare.clear();
                    }
                    rowFiller.writeKey(i, spare);
                } catch (CircuitBreakingException e) {
                    modified |= spillAfterTrip(e, page, rowFiller, i);
                    break;
                }

                // As in addInputResident, the values are written before the queue is modified.
                if (inputQueue.size() < inputQueue.topCount) {
                    try {
                        rowFiller.writeValues(i, spare);
                    } catch (CircuitBreakingException e) {
                        modified |= spillAfterTrip(e, page, rowFiller, i);
                        break;
                    }
                    if (globalTopK != null) {
                        spare.contributed = false;
                        uncontributedGlobalKeys++;
                    }
                    inputQueue.add(spare);
                    spare = null;
                    modified = true;
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputQueue.lessThan(inputQueue.top(), spare)) {
                    TopNRow nextSpare = inputQueue.top();
                    try {
                        rowFiller.writeValues(i, spare);
                    } catch (CircuitBreakingException e) {
                        modified |= spillAfterTrip(e, page, rowFiller, i);
                        break;
                    }
                    if (globalTopK != null) {
                        boolean evictedWasUncontributed = nextSpare.contributed == false;
                        spare.contributed = false;
                        if (evictedWasUncontributed == false) {
                            uncontributedGlobalKeys++;
                        }
                    }
                    inputQueue.updateTop(spare);
                    spare = nextSpare;
                    modified = true;
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputOrdering == InputOrdering.SORTED) {
                    // see addInputResident: nothing after this row competes
                    break;
                }
            }

            if (modified) {
                updateMinCompetitive();
            }
            return true;
        } finally {
            if (taken) {
                page.releaseBlocks();
                pagesReceived++;
                rowsReceived += page.getPositionCount();
                try {
                    maybeMergeGlobalTopK();
                } finally {
                    receiveNanos += System.nanoTime() - start;
                }
            }
        }
    }

    private void maybeMergeGlobalTopK() {
        if (globalTopK == null || globalTopKBatchPages <= 0 || pagesReceived % globalTopKBatchPages != 0) {
            return;
        }
        flushPendingGlobalKeys();
    }

    void flushPendingGlobalKeys() {
        if (globalTopK == null || pendingGlobalKeys == null || inputQueue == null || uncontributedGlobalKeys == 0) {
            return;
        }
        pendingGlobalKeys.clear();
        inputQueue.collectUncontributedKeys(pendingGlobalKeys);
        uncontributedGlobalKeys = 0;
        if (pendingGlobalKeys.isEmpty() == false) {
            try {
                if (globalTopK.mergeKeys(pendingGlobalKeys)) {
                    minCompetitiveUpdates++;
                }
            } finally {
                pendingGlobalKeys.clear();
            }
        }
    }

    /**
     * Offer an update to {@link #minCompetitive} if it is non-null.
     * <p>
     * Also detects single-key {@code NULLS FIRST} exhaustion: {@code inputQueue.top()} is the
     * least-competitive row currently kept, so if even it is null then the whole top-K is null.
     * Under {@code NULLS FIRST} nulls are the most competitive rows, so no later non-null row can
     * compete and the source can stop entirely. This is the {@code BYTES_REF} counterpart to
     * {@link NumericTopNOperator}'s {@code markNoFurtherCandidates} on a null-saturated heap.
     */
    private void updateMinCompetitive() {
        if (minCompetitive == null || inputQueue == null || inputQueue.size() < inputQueue.topCount) {
            return;
        }
        BytesRef worstKept = inputQueue.top().keys.bytesRefView();
        // When global merge is active, the competitive bound flows through SharedGlobalTopK rather
        // than directly from each driver. Per-driver publishing is suppressed to avoid conflicting
        // with the global merge path.
        if (globalTopK == null) {
            if (minCompetitive.offer(worstKept)) {
                minCompetitiveUpdates++;
            }
        }
        if (sortOrders.size() == 1) {
            SortOrder order = sortOrders.get(0);
            if (order.nullsFirst() && worstKept.length > 0 && worstKept.bytes[worstKept.offset] == order.nul()) {
                minCompetitive.markNoFurtherCandidates();
            }
        }
    }

    @Override
    public void finish() {
        long start = System.nanoTime();
        try {
            flushPendingGlobalKeys();
            if (run != null) {
                // the result is built by getOutput, once the lane's segment is sealed and what is in flight has landed
                run.finish();
                return;
            }
            if (output == null) {
                output = buildResult();
            }
        } finally {
            emitNanos += System.nanoTime() - start;
        }
    }

    @Override
    public boolean isFinished() {
        return output != null && output.hasNext() == false;
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return (output != null && output.hasNext()) || (run != null && run.finished && output == null);
    }

    @Override
    public IsBlockedResult isBlocked() {
        return run == null ? NOT_BLOCKED : run.blocked();
    }

    @Override
    public Page getOutput() {
        if (run != null && run.outputReady() == false) {
            return null;
        }
        if (output == null || output.hasNext() == false) {
            return null;
        }
        Page ret = output.next();
        pagesEmitted++;
        rowsEmitted += ret.getPositionCount();
        return ret;
    }

    // ---- the value run

    /** Rows of the heap the policy samples to weigh it: enough for an estimate, too few for a page to notice. */
    private static final int POLICY_SAMPLE_ROWS = 16;
    /** A value run has to free one part in this many of the heap to be worth its writes and its gathers. */
    private static final int WORTHWHILE_SHARE = 3;

    /**
     * The first question of the spill policy, at every page of an operator whose query may spill and that has no value
     * run: whether the node or the query is under the pressure that arms one. Asked with all the query holds on this
     * node, which the heap is a part of, in place of the heap's own bytes: those cost a sample, which a page does not
     * pay while the query is under no pressure, nor, whatever the pressure, while the whole query is smaller than a
     * heap has to be to arm.
     */
    private boolean mayArmRun() {
        QueryScope scope = valueStore.scope;
        return inputQueue.size() > 0 && scope.mayArm(scope.usedBytes());
    }

    /**
     * The rest of the spill policy, read once per page by an operator that has a value run or, by {@link #mayArmRun},
     * may arm one. Without a run, one is armed, its headroom asked for, if the heap is worth it. With a run it is the
     * lane's housekeeping and, with the headroom in hand, the switch once the page would take the query across its
     * budget. Returns whether the page's rows go to the run.
     */
    private boolean startPage(Page page) {
        if (run == null) {
            long heapBytes = worthwhileHeapBytes();
            if (heapBytes == 0 || valueStore.scope.mayArm(heapBytes) == false) {
                return false;
            }
            run = new ValueRun(valueStore.get());
            run.lane.acquire();
        }
        return run.startPage(page);
    }

    /**
     * The bytes of the page's blocks, which is {@link Page#ramBytesUsedByBlocks}, summed without the stream that method
     * makes: an armed operator asks at every page, and one that never switches is to allocate nothing main does not.
     */
    private static long blockBytes(Page page) {
        long bytes = 0;
        for (int b = 0, count = page.getBlockCount(); b < count; b++) {
            bytes += page.<Block>getBlock(b).ramBytesUsed();
        }
        return bytes;
    }

    /** Whether a value run would pay over a heap that has to hold {@code minBytes}: see {@link #worthwhileHeapBytes}. */
    private boolean heapWorthSpilling(long minBytes) {
        long heapBytes = worthwhileHeapBytes();
        return heapBytes > 0 && heapBytes >= minBytes;
    }

    /**
     * The heap's bytes if a value run would pay, zero if not, going by a sample of the heap's rows: the heap is not
     * accounted for row by row, which every row would pay for. The run has to free a third of the heap. A run frees a
     * row's values builder and adds a pointer to the row, and the keys stay: with narrow values, such as the document
     * reference a fetch plan sorts with, that leaves the heap about as large as it was, at the price of a write per
     * row and a gather per page of output.
     */
    private long worthwhileHeapBytes() {
        int size = inputQueue.size();
        int step = Math.max(1, size / POLICY_SAMPLE_ROWS);
        long rowBytes = 0;
        long freedBytes = 0;
        int sampled = 0;
        for (int i = 1; i <= size; i += step) {
            TopNRow row = inputQueue.slot(i);
            rowBytes += row.ramBytesUsed();
            if (row.values != null) {
                freedBytes += row.values.ramBytesUsed() - SpillableTopNRow.EXTRA_SHALLOW_SIZE;
            }
            sampled++;
        }
        if (sampled == 0 || freedBytes * WORTHWHILE_SHARE < rowBytes) {
            return 0;
        }
        return rowBytes / sampled * size;
    }

    /**
     * The backstop of the policy, which is read between pages only: a row tripped the breaker before it entered the
     * heap, at its shell, its keys or its values, the shell being allocated with room for values as wide as the last.
     * With a value run armed and its headroom in hand the heap's values go to the lane now, whatever they free, and
     * the page's rows from this one on after them; without, the failure is the query's, as it is for an operator that
     * never spills. Returns whether the heap changed.
     */
    private boolean spillAfterTrip(CircuitBreakingException e, Page page, RowFiller rowFiller, int position) {
        if (run == null || run.canSwitch() == false) {
            throw e;
        }
        run.switchToValueRun();
        return run.addRows(page, rowFiller, position);
    }

    /**
     * The second regime and the way into it: the lane of the value store this operator appends to and what the operator
     * knows of the values it sent there. Made by {@link TopNOperator#startPage}, or by the parallel operator's merge for the rows
     * its workers spilled. Everything here is the operator's thread's.
     */
    private final class ValueRun implements Releasable {
        private final TopNValueStore store;
        private final TopNValueStore.Lane lane;
        /** Whether the values of every row in the heap are in the store: the second regime, entered once and for good. */
        private boolean spilling;
        /** Bytes of values in the segments that rows still reference, and that evicted rows left behind. */
        private long liveValueBytes;
        private long deadValueBytes;
        private long rowsSpilled;
        /**
         * Rows of the heap whose values are in a segment, which decides how the result is read. An upper bound once a
         * row left the heap other than by an eviction of {@link #addRows}; a result that expects some copes with none.
         */
        private int spilledRows;
        /** Whether a compaction failed: the operator then keeps its dead bytes rather than trying again. */
        private boolean compactionRefused;
        /**
         * Rows admitted resident after the switch, while the lane had no writer or too much queued: a worker's lane takes
         * pages without the operator's say, and a page may reach the parallel operator's merge target at any time. They go
         * to the lane at the next page that finds it ready.
         */
        private int residentRows;
        private boolean finished;
        /** Whether {@link #needsInput} did the housekeeping of the page to come: a worker's page comes without one. */
        private boolean housekept;
        /** Whether the parallel operator merged its workers' rows into the heap, behind the back of the counts above. */
        private boolean merged;
        /**
         * The rest of a page, from {@link #parkedFrom}, whose row tripped the breaker after the switch: kept, with a
         * reference of its own to the blocks, until what the lane has on its way has landed and returned its memory.
         */
        @Nullable
        private Page parkedPage;
        @Nullable
        private RowFiller parkedFiller;
        private int parkedFrom;
        /** The parked page while its rows are taken up again, which a second trip parks as it is. */
        @Nullable
        private Page resuming;

        ValueRun(TopNValueStore store) {
            this.store = store;
            this.lane = store.newLane();
        }

        boolean needsInput() {
            if (output != null || finished) {
                return false;
            }
            if (parkedPage != null && resumeParked() == false) {
                return false;
            }
            beforePage();
            housekept = true;
            if (lane.compacting()) {
                return false;
            }
            if (spilling == false) {
                // the headroom was asked for and the budget is crossed already: the next page waits for it rather than
                // growing the heap under pressure
                QueryScope scope = valueStore.scope;
                return lane.capable() == false || lane.ready() || scope.wouldCrossBudget(0) == false;
            }
            return lane.ready() && lane.appendsBlocked().listener().isDone();
        }

        /**
         * Before a page's rows: the lane's housekeeping, unless {@link #needsInput} just did it, and the switch once the
         * page would take the query across its budget. Returns whether the page's rows go to the lane.
         */
        boolean startPage(Page page) {
            if (parkedPage != null) {
                throw new IllegalStateException("a page was added while the rest of the last one waits for the value lane");
            }
            if (housekept == false) {
                beforePage();
            }
            housekept = false;
            if (spilling) {
                return true;
            }
            if (canSwitch() == false) {
                return false;
            }
            QueryScope scope = valueStore.scope;
            // the query's side of the policy first, as when the run was armed; the heap may have changed since then
            if (scope.wouldCrossBudget(blockBytes(page)) == false || heapWorthSpilling(scope.minSpillBytes()) == false) {
                return false;
            }
            switchToValueRun();
            return true;
        }

        /**
         * Whether the headroom is in hand. Not when it was refused: the values then stay in memory and a later trip fails
         * the query, as it does for an operator that never spills.
         */
        boolean canSwitch() {
            return lane.failure() == null && lane.capable() && lane.ready();
        }

        /**
         * Enters the second regime: the heap's values go to the lane at once, their builders released as the codec is
         * done with them.
         */
        void switchToValueRun() {
            spilling = true;
            residentRows = inputQueue.size() - spilledRows;
            spillResident();
        }

        /**
         * The row loop of the second regime, from {@code from}: {@link #addInputResident}'s, but for the rows, which are
         * {@link SpillableTopNRow}s, and for a row that is admitted, whose values go through its builder into the lane's
         * segment, the builder going to the codec and the row keeping a pointer. A row still stays resident while the
         * lane has no writer, between a seal and the next writer, has too much queued or a segment full of records,
         * and goes to the lane at the next page. A row that trips the breaker before it enters the heap {@link #park}s
         * the rest of the page. Returns whether the heap changed.
         */
        boolean addRows(Page page, RowFiller rowFiller, int from) {
            boolean modified = false;
            for (int i = from; i < page.getPositionCount(); i++) {
                SpillableTopNRow row;
                try {
                    row = spillableSpare(rowFiller);
                    rowFiller.writeKey(i, row);
                } catch (CircuitBreakingException e) {
                    park(e, page, rowFiller, i);
                    break;
                }

                // As in addInputResident, the values are written before the queue is modified.
                if (inputQueue.size() < inputQueue.topCount) {
                    try {
                        admit(rowFiller, i, row);
                    } catch (CircuitBreakingException e) {
                        park(e, page, rowFiller, i);
                        break;
                    }
                    if (globalTopK != null) {
                        row.contributed = false;
                        uncontributedGlobalKeys++;
                    }
                    inputQueue.add(row);
                    spare = null;
                    modified = true;
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputQueue.lessThan(inputQueue.top(), row)) {
                    TopNRow nextSpare = inputQueue.top();
                    try {
                        admit(rowFiller, i, row);
                    } catch (CircuitBreakingException e) {
                        park(e, page, rowFiller, i);
                        break;
                    }
                    if (globalTopK != null) {
                        boolean evictedWasUncontributed = nextSpare.contributed == false;
                        row.contributed = false;
                        if (evictedWasUncontributed == false) {
                            uncontributedGlobalKeys++;
                        }
                    }
                    inputQueue.updateTop(row);
                    evicted(nextSpare);
                    spare = nextSpare;
                    modified = true;
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputOrdering == InputOrdering.SORTED) {
                    // see addInputResident: nothing after this row competes
                    break;
                }
            }
            return modified;
        }

        /**
         * A row of the second regime tripped the breaker before it entered the heap, at its shell, its keys or its
         * values. The values of the heap are on their way out, and their memory comes back as the codec lands them, so
         * the rest of the page is kept, from {@code position}, and {@link #needsInput} takes it up again once the lane
         * has nothing in flight; the operator is blocked on that meanwhile. The rows still resident go to the lane
         * first, whatever it has queued: their bytes move, they are not charged again. Throws {@code e}, the query's
         * failure as it is for an operator that never spills, when nothing is on its way out, so that waiting would
         * free nothing, and for an operator whose pages come without {@link #needsInput} being asked, a worker or the
         * merge target of the parallel operator, which has nowhere to keep one.
         */
        private void park(CircuitBreakingException e, Page page, RowFiller rowFiller, int position) {
            if (pagesFollowNeedsInput == false || lane.failure() != null) {
                throw e;
            }
            boolean freeing = lane.quiescent() == false;
            if (residentRows > 0) {
                if (lane.compacting() || lane.pending()) {
                    // they go once the compaction or the next writer has landed
                    freeing = true;
                } else if (lane.ready()) {
                    // as many as the segment takes; it rolls for the rest when the page is taken up again
                    spillResident();
                    freeing = true;
                }
            }
            if (freeing == false) {
                throw e;
            }
            parkedPage = page == resuming ? page : page.shallowCopy();
            parkedFiller = rowFiller;
            parkedFrom = position;
        }

        /**
         * What a parked page waits for: the lane's writer or its compaction, then the appends in flight, whose memory
         * the rest of the page needs.
         */
        private IsBlockedResult parkedOn() {
            if (lane.compacting() || lane.pending()) {
                return lane.blocked();
            }
            return lane.drained();
        }

        /**
         * Takes up the parked page where it stopped, if what it waited for has landed. Returns whether the page is
         * done; it may park again, further on, when its rows outgrow what came back.
         */
        private boolean resumeParked() {
            if (parkedOn().listener().isDone() == false) {
                return false;
            }
            long start = System.nanoTime();
            beforePage();
            if (lane.compacting()) {
                return false;
            }
            Page page = parkedPage;
            RowFiller rowFiller = parkedFiller;
            parkedPage = null;
            parkedFiller = null;
            resuming = page;
            try {
                if (addRows(page, rowFiller, parkedFrom)) {
                    updateMinCompetitive();
                }
            } finally {
                resuming = null;
                if (parkedPage != page) {
                    page.releaseBlocks();
                }
                receiveNanos += System.nanoTime() - start;
            }
            return parkedPage == null;
        }

        /**
         * The spare as a row that can point into a segment, cleared and with a builder for its values: a new one, the
         * row evicted last, or the shell of a plain row left from before the switch.
         */
        private SpillableTopNRow spillableSpare(RowFiller rowFiller) {
            if (spare == null) {
                SpillableTopNRow row = new SpillableTopNRow(breaker, rowFiller.preAllocatedKeysSize(), rowFiller.preAllocatedValueSize());
                spare = row;
                return row;
            }
            spare.clear();
            if (spare instanceof SpillableTopNRow row) {
                row.ensureValues(rowFiller.preAllocatedValueSize());
                return row;
            }
            SpillableTopNRow row = new SpillableTopNRow(spare);
            spare = row;
            return row;
        }

        private void admit(RowFiller rowFiller, int position, SpillableTopNRow row) {
            rowFiller.writeValues(position, row);
            if (lane.ready() && lane.hasRoom() && lane.appendsBlocked().listener().isDone()) {
                spillValues(row);
                return;
            }
            residentRows++;
        }

        /**
         * Hands the row's values to the lane.
         */
        private void spillValues(SpillableTopNRow row) {
            lane.append(row, row.values);
            liveValueBytes += row.valueLength;
            rowsSpilled++;
            spilledRows++;
        }

        private void evicted(TopNRow row) {
            if (row instanceof SpillableTopNRow spillable && spillable.spilled()) {
                deadValueBytes += spillable.valueLength;
                liveValueBytes -= spillable.valueLength;
                spilledRows--;
            } else {
                residentRows--;
            }
        }

        /**
         * Sends the values of the rows that are resident after the switch to the lane; the heap is walked only while it
         * holds some. A plain row is replaced in its slot by a row that can point into a segment, which takes a few
         * bytes more. Neither those nor the values on their way are checked against the breaker's limit, so the walk
         * frees what the heap's values hold whatever room is left, which after a trip is none. It stops where the
         * lane's segment is full of records, short of the first whose index entry the segment's writer would charge
         * with a check: the rows it did not reach stay resident until the segment has rolled.
         */
        private void spillResident() {
            if (residentRows == 0) {
                return;
            }
            for (int i = 1, size = inputQueue.size(); i <= size; i++) {
                if (lane.hasRoom() == false) {
                    return;
                }
                TopNRow row = inputQueue.slot(i);
                SpillableTopNRow spillable;
                if (row instanceof SpillableTopNRow already) {
                    if (already.spilled()) {
                        continue;
                    }
                    spillable = already;
                } else {
                    spillable = new SpillableTopNRow(row);
                    inputQueue.replaceSlot(i, spillable);
                }
                spillValues(spillable);
                residentRows--;
            }
            assert residentRows == 0 : residentRows;
            residentRows = 0;
        }

        /**
         * The lane's housekeeping before a page, on the appender's thread: what the codec is done with goes, a landed
         * compaction is published, a full segment rolls, a sealed lane gets its next writer, the rows admitted resident go
         * to the lane once it is ready, and a compaction starts once the dead bytes outgrow the live ones.
         */
        private void beforePage() {
            landCompaction();
            if (spilling == false) {
                return;
            }
            checkLaneFailure();
            if (lane.compacting()) {
                return;
            }
            if (lane.needsRoll()) {
                lane.roll();
            } else if (lane.capable() == false) {
                // a compaction sealed the active segment: the next one starts here
                lane.acquire();
            }
            if (lane.ready() && lane.appendsBlocked().listener().isDone()) {
                spillResident();
                // not at the finish: the output would wait for every live value to be read and written once more,
                // only to read it a last time
                if (finished == false && shouldCompact()) {
                    compact();
                }
            }
        }

        private boolean shouldCompact() {
            return compactionRefused == false
                && deadValueBytes > liveValueBytes
                && deadValueBytes >= TopNValueStore.CHUNK_BYTES
                && lane.quiescent();
        }

        private void compact() {
            List<SpillableTopNRow> live = new ArrayList<>(spilledRows);
            for (TopNRow row : inputQueue) {
                if (row instanceof SpillableTopNRow spillable && spillable.spilled()) {
                    live.add(spillable);
                }
            }
            lane.compact(live);
        }

        private void landCompaction() {
            Boolean landed = lane.finishCompaction();
            if (landed == null) {
                return;
            }
            if (landed) {
                deadValueBytes = 0;
            } else {
                compactionRefused = true;
            }
        }

        private void checkLaneFailure() {
            Exception failure = lane.failure();
            if (failure != null) {
                throw ExceptionsHelper.convertToRuntime(failure);
            }
        }

        /**
         * The rows still resident go to the lane when it can take them; then the lane {@link #endLane() ends}, and
         * {@link #outputReady} builds the result once its seal and what else is in flight have landed.
         */
        void finish() {
            if (finished) {
                return;
            }
            finished = true;
            if (parkedPage != null) {
                // the rest of the page comes first: outputReady takes it up, then seals
                return;
            }
            sealAtFinish();
        }

        private void sealAtFinish() {
            if (merged) {
                // the workers' rows came in and pushed rows out without a word: count what the heap holds now
                int spilled = 0;
                for (TopNRow row : inputQueue) {
                    if (SpillableTopNRow.spilled(row)) {
                        spilled++;
                    }
                }
                spilledRows = spilled;
                residentRows = inputQueue.size() - spilled;
            }
            beforePage();
            if (spilling && lane.compacting() == false && lane.ready()) {
                spillResident();
            }
            endLane();
        }

        /**
         * The lane takes no more values: its segment is sealed if it holds any. A run that was armed and never sent a
         * value has nothing to seal, so its writer goes unused, aborted like one of an operator that is closed: the
         * output then neither waits for the store nor depends on it, and no run is reported that holds nothing.
         */
        void endLane() {
            if (rowsSpilled == 0) {
                lane.close();
            } else {
                lane.sealForGood();
            }
        }

        /**
         * Whether {@link #getOutput} may go on: not while the result waits for the lane to settle after the finish, nor
         * while the values of its next page are being gathered. Builds the result once the lane has settled.
         */
        boolean outputReady() {
            if (output == null) {
                if (finished == false) {
                    return true;
                }
                if (parkedPage != null) {
                    if (resumeParked() == false) {
                        return false;
                    }
                    sealAtFinish();
                }
                landCompaction();
                if (lane.compacting() || lane.settled() == false) {
                    return false;
                }
                if (spilling) {
                    // not for a run that never switched: its lane's failure is a headroom refused, and every value
                    // is in memory, as for an operator that never spills
                    checkLaneFailure();
                }
                long start = System.nanoTime();
                output = buildResult();
                emitNanos += System.nanoTime() - start;
            }
            if (output instanceof SpilledResult spilled) {
                return spilled.hasNext() == false || spilled.ready();
            }
            return true;
        }

        IsBlockedResult blocked() {
            if (output instanceof SpilledResult spilled) {
                return spilled.blocked();
            }
            if (parkedPage != null) {
                return parkedOn();
            }
            if (finished) {
                return output == null ? lane.blocked() : NOT_BLOCKED;
            }
            if (lane.compacting() || lane.pending()) {
                return lane.blocked();
            }
            return spilling ? lane.appendsBlocked() : NOT_BLOCKED;
        }

        @Override
        public void close() {
            if (parkedPage != null) {
                parkedPage.releaseBlocks();
                parkedPage = null;
                parkedFiller = null;
            }
            lane.close();
        }
    }

    /**
     * The value store of an operator and of the workers the parallel operator spawns from it, made by whichever of them
     * arms a value run first: a query that stays clear of its budget never makes one.
     */
    private static final class LazyValueStore implements Releasable {
        private final DriverContext driverContext;
        private final QueryScope scope;
        @Nullable
        private volatile TopNValueStore store;
        /** The records a segment of the store takes; a test sets fewer before the store is made. */
        private int segmentRecords = TopNValueStore.SEGMENT_RECORDS;
        private boolean closed;

        LazyValueStore(DriverContext driverContext, QueryScope scope) {
            this.driverContext = driverContext;
            this.scope = scope;
        }

        synchronized TopNValueStore get() {
            TopNValueStore created = store;
            if (created == null) {
                created = new TopNValueStore(driverContext, scope, "top-n-values", TopNValueStore.SEGMENT_BYTES, segmentRecords);
                if (closed) {
                    // the owner closed with a worker still running, as on a failure: what the worker writes goes as it lands
                    created.close();
                }
                store = created;
            }
            return created;
        }

        @Nullable
        TopNValueStore created() {
            return store;
        }

        @Override
        public void close() {
            TopNValueStore created;
            synchronized (this) {
                closed = true;
                created = store;
            }
            Releasables.close(created);
        }
    }

    /**
     * Notes that the rows of {@code worker}, a worker of the parallel operator whose lane has settled, were merged into
     * this heap: those whose values the worker sent to its lane keep their pointers into the shared store, and the
     * result reads them from it.
     */
    void mergedFrom(TopNOperator worker) {
        if (run == null) {
            if (worker.run == null || worker.run.rowsSpilled == 0) {
                return;
            }
            run = new ValueRun(valueStore.get());
        }
        run.merged = true;
    }

    /**
     * Seals this worker's lane for the parallel operator's merge; the rows keep their pointers into the store.
     */
    void sealForMerge() {
        if (run != null) {
            run.endLane();
        }
    }

    /**
     * Whether this worker's lane has nothing in flight, so that the merge may read its rows' values; lands what has.
     * The rows still resident stay so: the merge reads them from their builders.
     */
    boolean laneSettled() {
        if (run == null) {
            return true;
        }
        run.landCompaction();
        if (run.lane.compacting() || run.lane.settled() == false) {
            return false;
        }
        if (run.spilling) {
            // as in outputReady: a worker that never switched has nothing in its lane to have lost
            run.checkLaneFailure();
        }
        return true;
    }

    IsBlockedResult laneBlocked() {
        return run == null ? NOT_BLOCKED : run.lane.blocked();
    }

    @Override
    public Operator tryPromote(DriverContext driverContext) {
        if (parallelWorkerConfig == null) {
            return this;
        }
        if (originTable != null) {
            // Each worker numbers origins in a table of its own, so the merged queue would mix numbers from different tables
            return this;
        }
        if (run != null && run.parkedPage != null) {
            // the parallel operator feeds its merge target without asking: the rest of the page first
            return this;
        }
        if (rowsReceived > parallelWorkerConfig.promotionThresholdRows()) {
            pagesFollowNeedsInput = false;
            return new ParallelTopNOperator(parallelWorkerConfig, driverContext, this);
        }
        return this;
    }

    TopNOperator spawnWorker(BlockFactory childBlockFactory) {
        return new TopNOperator(
            childBlockFactory,
            childBlockFactory.breaker(),
            inputQueue.topCount,
            elementTypes,
            encoders,
            sortOrders,
            maxPageRows,
            jumboPageBytes,
            inputOrdering,
            minCompetitiveSupplier,
            globalTopKMergeConfig,
            null,
            null,
            valueStore
        );
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(
            /*
             * The spare is used during most collections. It's cleared when this Operator
             * is finish()ed. So it could be null here.
             */
            spare,
            /*
             * The inputQueue is a min heap of all live rows. Closing it will close all
             * the rows it contains and all decrement the breaker for the size of
             * the heap itself.
             */
            inputQueue,
            /*
             * If we're in the process of outputting pages then output will contain all
             * allocated but un-emitted rows.
             */
            output,
            minCompetitive,
            globalTopK,
            originTable,
            run,
            ownsValueStore ? valueStore : null
        );
        // Aggressively null these so they can be GCed more quickly, and so that close() is idempotent.
        spare = null;
        inputQueue = null;
        output = null;
    }

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(TopNOperator.class) + RamUsageEstimator
        .shallowSizeOfInstance(List.class) * 3;

    @Override
    public long ramBytesUsed() {
        // NOTE: this is ignoring the output iterator for now. Pages are not Accountable. Yet.
        long arrHeader = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
        long ref = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
        long size = SHALLOW_SIZE;
        // These lists may slightly under-count, but it's not likely to be by much.
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * elementTypes.size());
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * encoders.size());
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * sortOrders.size());
        size += sortOrders.size() * SortOrder.SHALLOW_SIZE;
        if (inputQueue != null) {
            size += inputQueue.ramBytesUsed();
        }
        if (originTable != null) {
            size += originTable.ramBytesUsed();
        }
        return size;
    }

    @Override
    public Status status() {
        TopNValueStore store = ownsValueStore ? valueStore.created() : null;
        return new TopNOperatorStatus(
            receiveNanos,
            emitNanos,
            inputQueue != null ? inputQueue.size() : 0,
            ramBytesUsed(),
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted,
            minCompetitiveUpdates,
            run == null ? 0 : run.rowsSpilled,
            store == null ? 0 : store.compactions(),
            store == null ? SpillStatus.NONE : store.status()
        );
    }

    @Override
    public String toString() {
        return "TopNOperator[count="
            + inputQueue
            + ", elementTypes="
            + elementTypes
            + ", encoders="
            + encoders
            + ", sortOrders="
            + sortOrders
            + ", inputOrdering="
            + inputOrdering
            + "]";
    }

    /**
     * Build the result iterator. Moves all rows from the {@link #inputQueue} and
     * {@link #close}s it.
     */
    private ReleasableIterator<Page> buildResult() {
        if (spare != null) {
            // Remove the spare, we're never going to use it again.
            spare.close();
            spare = null;
        }

        if (inputQueue.size() == 0) {
            return ReleasableIterator.empty();
        }

        List<TopNRow> rows = new ArrayList<>(inputQueue.size());
        inputQueue.popAllInto(rows);
        Collections.reverse(rows);
        inputQueue.close();
        inputQueue = null;
        long boundGeneration = pruneDominatedRows(rows, 0, 0L);
        if (rows.isEmpty()) {
            return ReleasableIterator.empty();
        }
        if (run != null && run.spilledRows > 0) {
            return new SpilledResult(rows, boundGeneration);
        }
        return new Result(rows, boundGeneration);
    }

    /**
     * Drops trailing rows at index {@code >= minKeep} whose full encoded sort key is strictly
     * worse than the published competitive bound. {@code rows} is sorted best-first in unsigned
     * bytewise key order, matching {@link SharedMinCompetitive} and {@link TopNRow#compareTo}, so
     * once a row is strictly worse every subsequent row is too. Ties ({@code compareTo == 0}) are
     * kept intact.
     */
    private long pruneDominatedRows(List<TopNRow> rows, int minKeep, long lastGeneration) {
        if (minCompetitive == null || rows.size() <= minKeep) {
            return lastGeneration;
        }
        long gen = minCompetitive.generation();
        if (gen == 0L || gen == lastGeneration) {
            return lastGeneration;
        }
        int drop = minCompetitive.countStrictlyWorseTrailing(rows, minKeep);
        for (int i = 0; i < drop; i++) {
            rows.remove(rows.size() - 1).close();
        }
        return gen;
    }

    /**
     * Read keys into the results. See {@link KeyExtractor} for the key layout.
     */
    private void readKeys(ResultBuilder[] builders, BytesRef keys) {
        for (SortOrder so : sortOrders) {
            if (keys.bytes[keys.offset] == so.nul()) {
                // Discard the null byte.
                keys.offset++;
                keys.length--;
                continue;
            }
            // Discard the non_null byte.
            keys.offset++;
            keys.length--;
            // Read the key. This will modify offset and length for the next iteration.
            builders[so.channel].decodeKey(keys, so.asc);
        }
        if (keys.length != 0) {
            throw new IllegalArgumentException("didn't read all keys");
        }
    }

    private static void readValues(ResultBuilder[] builders, BytesRef values) {
        for (ResultBuilder builder : builders) {
            builder.decodeValue(values);
        }
        if (values.length != 0) {
            throw new IllegalArgumentException("didn't read all values");
        }
    }

    private static long totalSize(ResultBuilder[] builders) {
        long total = 0;
        for (ResultBuilder b : builders) {
            total += b.estimatedBytes();
        }
        return total;
    }

    /**
     * The result of rows whose values are in the store, some or all: each page's values are gathered in physical order
     * before the page is decoded in the rows' order. A gather takes at most a page's rows and, since every value it reads
     * is held until its page is decoded, at most the jumbo bound in value bytes, or its first row alone when that is
     * wider, so the memory held is the keys plus about one page's values. A page the jumbo bound cuts short, the
     * decoded blocks outgrowing the values, leaves its gathered values for the next. The rows the competitive bound
     * has come to dominate are dropped as the resident result drops them, before their values are read.
     */
    private class SpilledResult implements ReleasableIterator<Page> {
        private final List<TopNRow> rows;
        private int r;
        private long boundGeneration;
        @Nullable
        private DriverSpillOperation<ReleasableBytesReference[]> gather;
        /** The gathered values of {@code rows[valuesFrom, valuesFrom + values.length)}, consumed as pages are decoded. */
        @Nullable
        private ReleasableBytesReference[] values;
        private int valuesFrom;

        private SpilledResult(List<TopNRow> rows, long boundGeneration) {
            this.rows = rows;
            this.boundGeneration = boundGeneration;
        }

        @Override
        public boolean hasNext() {
            if (values == null && gather == null) {
                // between gathers only: one in flight reads the rows it was given on the thread that completes it, and
                // what one has read is held by its rows' positions until their page is decoded
                boundGeneration = pruneDominatedRows(rows, r, boundGeneration);
            }
            return r < rows.size();
        }

        /**
         * Whether the next page's values are at hand; issues their gather otherwise.
         */
        boolean ready() {
            if (values != null) {
                return true;
            }
            if (gather == null) {
                gather = run.store.gather(rows, r, gatherEnd());
            }
            if (gather.isDone() == false) {
                return false;
            }
            Exception failure = gather.failure();
            if (failure != null) {
                gather = null;
                throw ExceptionsHelper.convertToRuntime(failure);
            }
            values = gather.result();
            valuesFrom = r;
            gather = null;
            return true;
        }

        /**
         * Where the next gather ends: at {@code maxPageRows} rows, or before the row whose values would take the
         * gathered bytes past {@code jumboPageBytes}, since every value gathered is held until its page is decoded; at
         * least one row, however wide.
         */
        private int gatherEnd() {
            int limit = Math.min(rows.size(), r + maxPageRows);
            long bytes = valueBytes(rows.get(r));
            int end = r + 1;
            while (end < limit) {
                long next = valueBytes(rows.get(end));
                if (bytes + next > jumboPageBytes) {
                    break;
                }
                bytes += next;
                end++;
            }
            return end;
        }

        private long valueBytes(TopNRow row) {
            return row instanceof SpillableTopNRow spillable && spillable.spilled() ? spillable.valueLength : row.values.length();
        }

        IsBlockedResult blocked() {
            return gather == null || gather.isDone() ? NOT_BLOCKED : gather.blocked();
        }

        @Override
        public Page next() {
            long start = System.nanoTime();
            if (values == null) {
                throw new IllegalStateException("the page's values are not gathered");
            }
            int size = Math.min(values.length - (r - valuesFrom), rows.size() - r);
            if (size <= 0) {
                throw new IllegalStateException("can't make empty pages. " + size + " must be > 0");
            }
            ResultBuilder[] builders = new ResultBuilder[elementTypes.size()];
            try {
                for (int b = 0; b < builders.length; b++) {
                    builders[b] = ResultBuilder.resultBuilderFor(blockFactory, elementTypes.get(b), encoders.get(b), channelInKey[b], size);
                }
                int rEnd = r + size;
                while (r < rEnd) {
                    int v = r - valuesFrom;
                    try (TopNRow row = rows.set(r++, null); ReleasableBytesReference gathered = values[v]) {
                        values[v] = null;
                        readKeys(builders, row.keys.bytesRefView());
                        readValues(builders, gathered == null ? row.values.bytesRefView() : gathered.toBytesRef());
                    }
                    if (totalSize(builders) > jumboPageBytes) {
                        break;
                    }
                }
                if (r == valuesFrom + values.length) {
                    values = null;
                }
                return new Page(ResultBuilder.buildAll(builders));
            } finally {
                Releasables.close(builders);
                emitNanos += System.nanoTime() - start;
            }
        }

        @Override
        public void close() {
            Releasables.close(rows);
            if (values != null) {
                Releasables.closeExpectNoException(values);
                values = null;
            }
            if (gather != null) {
                DriverSpillOperation<ReleasableBytesReference[]> pending = gather;
                gather = null;
                pending.completion().addListener(ActionListener.wrap(Releasables::closeExpectNoException, e -> {}));
            }
        }
    }

    private class Result implements ReleasableIterator<Page> {
        private final List<TopNRow> rows;
        private int r;
        private long boundGeneration;

        private Result(List<TopNRow> rows, long boundGeneration) {
            this.rows = rows;
            this.boundGeneration = boundGeneration;
        }

        @Override
        public boolean hasNext() {
            boundGeneration = pruneDominatedRows(rows, r, boundGeneration);
            return r < rows.size();
        }

        @Override
        public Page next() {
            long start = System.nanoTime();
            int size = Math.min(maxPageRows, rows.size() - r);
            if (size <= 0) {
                throw new IllegalStateException("can't make empty pages. " + size + " must be > 0");
            }
            ResultBuilder[] builders = new ResultBuilder[elementTypes.size()];
            try {
                for (int b = 0; b < builders.length; b++) {
                    builders[b] = ResultBuilder.resultBuilderFor(blockFactory, elementTypes.get(b), encoders.get(b), channelInKey[b], size);
                }
                int rEnd = r + size;
                while (r < rEnd) {
                    try (TopNRow row = rows.set(r++, null)) {
                        readKeys(builders, row.keys.bytesRefView());
                        readValues(builders, row.values.bytesRefView());
                    }
                    if (totalSize(builders) > jumboPageBytes) {
                        break;
                    }
                }
                return new Page(ResultBuilder.buildAll(builders));
            } finally {
                Releasables.close(builders);
                emitNanos += System.nanoTime() - start;
            }
        }

        @Override
        public void close() {
            Releasables.close(rows);
        }
    }
}
