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
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocOriginTable;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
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
                parallelWorkerConfig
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
            null
        );
    }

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
        @Nullable ParallelWorkerConfig parallelWorkerConfig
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
    }

    @Override
    public boolean needsInput() {
        return output == null;
    }

    @Override
    public void addInput(Page page) {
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
<<<<<<< HEAD
                } else if (inputQueue.top().compareTo(spare) < 0) {
=======
                    if (globalTopK != null && uncontributedGlobalKeys >= globalTopKMaxPendingKeys) {
                        flushPendingGlobalKeys();
                    }
                } else if (inputQueue.lessThan(inputQueue.top(), spare)) {
>>>>>>> 3151b543bc61882a73c3c8157ecbb69e32dd257c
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
        return output != null && output.hasNext();
    }

    @Override
    public Page getOutput() {
        if (output == null || output.hasNext() == false) {
            return null;
        }
        Page ret = output.next();
        pagesEmitted++;
        rowsEmitted += ret.getPositionCount();
        return ret;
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
        if (rowsReceived > parallelWorkerConfig.promotionThresholdRows()) {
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
            null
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
            originTable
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
        return new TopNOperatorStatus(
            receiveNanos,
            emitNanos,
            inputQueue != null ? inputQueue.size() : 0,
            ramBytesUsed(),
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted,
            minCompetitiveUpdates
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

        private long totalSize(ResultBuilder[] builders) {
            long total = 0;
            for (ResultBuilder b : builders) {
                total += b.estimatedBytes();
            }
            return total;
        }

        @Override
        public void close() {
            Releasables.close(rows);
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

        private void readValues(ResultBuilder[] builders, BytesRef values) {
            for (ResultBuilder builder : builders) {
                builder.decodeValue(values);
            }
            if (values.length != 0) {
                throw new IllegalArgumentException("didn't read all values");
            }
        }
    }
}
