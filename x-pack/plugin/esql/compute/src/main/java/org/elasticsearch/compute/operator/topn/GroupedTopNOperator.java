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
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.aggregation.blockhash.RowKeyHash;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocOriginTable;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.KeyedSpill;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.spill.DriverSpillOperation;
import org.elasticsearch.compute.spill.SortedRun;
import org.elasticsearch.compute.spill.SortedRunMerger;
import org.elasticsearch.compute.spill.SortedRunWriter;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A top-N operator for grouped (SORT + LIMIT BY) queries. Maintains per-group priority queues,
 * with the group keys hashed by a {@link RowKeyHash}.
 * <p>
 * Group keys use list semantics for multivalues: {@code [1,2]} and {@code [2,1]} are different groups.
 * <p>
 * Unlike {@link TopNOperator}, this operator does not support sorted input optimization
 * or {@link SharedMinCompetitive} tracking, as these optimizations are not applicable
 * to grouped top-N.
 * <p>
 * Spilling, when the driver's query has a scope that spills: the operator freezes its key set as {@code LIMIT BY} does
 * (see {@link KeyedSpill}), when the query would cross its budget or when the breaker trips while a page is added. From
 * the freeze on, a row of a group whose queue is full keeps competing in memory, which allocates nothing new; a row of a
 * group whose queue is not full goes to the runs and so do the rows that group holds, ahead of that row and in the
 * order of the group's heap, so that its top rows are taken once, in the replay, by the same heap seeing the same rows
 * as in memory, which breaks ties the same way; a row of any other group goes to the runs. Memory stops growing at the
 * freeze, but for a row wider than the one it replaces, and a trip on that sends the group to the runs too, and for the
 * rows gathered into the runs' records and the runs' index, see {@link KeyedSpill}. Each run is replayed through a
 * fresh operator.
 * <p>
 * With {@link OutputOrdering#NOT_SORTED} output, on the data nodes and in the node-level reduce, the held groups and
 * then each replay emit their rows as they come. With {@link OutputOrdering#SORTED} output, the coordinator's final
 * stage, the held groups' rows and each replay's rows go, sorted, to a run of their own, and the output is the merge of
 * those runs ({@link SortedRunMerger}). The operator is not told the limit after it, so the merge reads every run to its
 * end. A sorted stage whose rows hold document references detached from their node stays in memory, since its replays
 * would number their origins apart; its status says so.
 */
public class GroupedTopNOperator implements Operator, Accountable {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(GroupedTopNOperator.class) + RamUsageEstimator
        .shallowSizeOfInstance(List.class) * 3;

    private static final long SORT_ORDER_SIZE = RamUsageEstimator.shallowSizeOfInstance(TopNOperator.SortOrder.class);

    public enum OutputOrdering {
        SORTED,
        NOT_SORTED
    }

    public record GroupedTopNOperatorFactory(
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        List<Integer> groupKeys,
        int maxPageSize,
        long jumboPageBytes,
        OutputOrdering outputOrdering
    ) implements OperatorFactory {
        public GroupedTopNOperatorFactory {
            for (ElementType e : elementTypes) {
                if (e == null) {
                    throw new IllegalArgumentException("ElementType not known");
                }
            }
            if (groupKeys.isEmpty()) {
                throw new IllegalArgumentException("GroupedTopNOperator requires at least one group key");
            }
        }

        @Override
        public GroupedTopNOperator get(DriverContext driverContext) {
            return new GroupedTopNOperator(
                driverContext.blockFactory(),
                driverContext.breaker(),
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                groupKeys.stream().mapToInt(Integer::intValue).toArray(),
                maxPageSize,
                jumboPageBytes,
                outputOrdering,
                driverContext,
                0,
                0,
                null
            );
        }

        @Override
        public String describe() {
            return "GroupedTopNOperator[count="
                + topCount
                + ", elementTypes="
                + elementTypes
                + ", encoders="
                + encoders
                + ", sortOrders="
                + sortOrders
                + ", groupKeys="
                + groupKeys
                + ", outputOrdering="
                + outputOrdering
                + "]";
        }
    }

    private final BlockFactory blockFactory;
    private final CircuitBreaker breaker;
    private final int maxPageSize;
    private final long jumboPageBytes;
    private final int topCount;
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
    private final List<TopNOperator.SortOrder> sortOrders;
    private final boolean[] channelInKey;
    private final int[] groupKeys;
    private final OutputOrdering outputOrdering;

    private RowKeyHash keys;
    private GroupedQueue inputQueue;
    private TopNRow spare;

    private ReleasableIterator<Page> output;

    private long receiveNanos;
    private long emitNanos;
    private int pagesReceived;
    private int pagesEmitted;
    private long rowsReceived;
    private long rowsEmitted;

    /**
     * Everything spilling needs, present only when the driver's query has a scope that spills: without it every path is
     * the resident one.
     */
    @Nullable
    private final Spill spill;
    /**
     * Whether the query spills but this operator doesn't: its output is sorted across groups and its rows hold document
     * references detached from their node.
     */
    private final boolean sortedOutputResident;

    /**
     * An operator outside any query scope: nothing spills.
     */
    public GroupedTopNOperator(
        BlockFactory blockFactory,
        CircuitBreaker breaker,
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        int[] groupKeys,
        int maxPageSize,
        long jumboPageBytes,
        OutputOrdering outputOrdering
    ) {
        this(
            blockFactory,
            breaker,
            topCount,
            elementTypes,
            encoders,
            sortOrders,
            groupKeys,
            maxPageSize,
            jumboPageBytes,
            outputOrdering,
            null,
            0,
            0,
            null
        );
    }

    /**
     * @param driverContext the driver's context, whose query scope decides whether this operator may spill
     * @param depth how many freezes this operator's input went through already; zero for the planned operator
     * @param seed changes the partition routing at each depth, so a partition that freezes again splits differently
     * @param sink where a replay of a sorted operator hands its sorted rows, as runs the planned operator merges; null
     *             for the planned operator
     */
    @SuppressWarnings("this-escape")
    GroupedTopNOperator(
        BlockFactory blockFactory,
        CircuitBreaker breaker,
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        int[] groupKeys,
        int maxPageSize,
        long jumboPageBytes,
        OutputOrdering outputOrdering,
        @Nullable DriverContext driverContext,
        int depth,
        int seed,
        @Nullable SortedRuns sink
    ) {
        boolean spills = KeyedSpill.applies(driverContext) && topCount > 0;
        // the replays of a sorted stage would number detached document origins in tables of their own
        this.sortedOutputResident = spills && outputOrdering == OutputOrdering.SORTED && DocVectorEncoder.anyDetached(encoders);
        spills &= sortedOutputResident == false;
        List<TopNEncoder> plannedEncoders = encoders;
        RowKeyHash keys = null;
        GroupedQueue inputQueue = null;
        DocOriginTable originTable = null;
        boolean success = false;
        try {
            originTable = DocVectorEncoder.originTableFor(encoders, breaker);
            keys = new RowKeyHash(groupKeys, elementTypes, blockFactory);
            inputQueue = new GroupedQueue(breaker, blockFactory.bigArrays(), topCount);
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(keys, inputQueue, originTable);
            }
        }
        this.originTable = originTable;
        this.encoders = originTable == null ? encoders : DocVectorEncoder.withOrigins(encoders, originTable);
        this.groupKeys = groupKeys;
        this.outputOrdering = outputOrdering;
        this.keys = keys;
        this.inputQueue = inputQueue;
        this.blockFactory = blockFactory;
        this.breaker = breaker;
        this.maxPageSize = maxPageSize;
        this.jumboPageBytes = jumboPageBytes;
        this.topCount = topCount;
        this.elementTypes = elementTypes;
        this.sortOrders = sortOrders;
        this.channelInKey = new boolean[elementTypes.size()];
        for (TopNOperator.SortOrder so : sortOrders) {
            channelInKey[so.channel()] = true;
        }
        Spill spill = null;
        if (spills) {
            try {
                spill = new Spill(driverContext, plannedEncoders, depth, seed, sink);
            } catch (RuntimeException e) {
                Releasables.closeExpectNoException(keys, inputQueue, originTable);
                throw e;
            }
        }
        this.spill = spill;
    }

    @Override
    public boolean needsInput() {
        return output == null && (spill == null || spill.needsInput());
    }

    @Override
    public void addInput(Page page) {
        // A switch and no more: the two are compiled apart, and an operator that is not armed runs the second.
        if (spill == null || spill.addInput(page) == false) {
            addInputResident(page);
        }
    }

    /**
     * {@link #addInput} for a page the spill side does not take, all of it, from the clock to the release of the page.
     * It is the method of an operator outside any query scope, to the letter, and the one an operator runs whose
     * query may spill for as long as it is not armed: the rows of a query that never comes under pressure go through
     * the loop they go through without spilling, the same compiled method, with nothing of spilling to grow it.
     */
    private void addInputResident(Page page) {
        long start = System.nanoTime();
        try {
            if (this.topCount <= 0) {
                return;
            }
            TopNOperator.RowFiller rowFiller = new TopNOperator.RowFiller(elementTypes, encoders, sortOrders, channelInKey, page);
            int[] groupIds = keys.add(page);
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                processRow(rowFiller, pos, groupIds[pos]);
            }
        } finally {
            page.releaseBlocks();
            pagesReceived++;
            rowsReceived += page.getPositionCount();
            receiveNanos += System.nanoTime() - start;
        }
    }

    private void processRow(TopNOperator.RowFiller rowFiller, int position, long groupId) {
        if (spare == null) {
            spare = new TopNRow(breaker, rowFiller.preAllocatedKeysSize(), rowFiller.preAllocatedValueSize());
        } else {
            spare.clear();
        }
        rowFiller.writeKey(position, spare);

        // Write values BEFORE modifying the queue so that if writeValues throws (e.g. circuit breaker),
        // spare is not left in both the queue and the spare field (which would double-close).
        TopNQueue queue = inputQueue.getOrCreateQueue(groupId);
        if (queue.size() < queue.topCount) {
            rowFiller.writeValues(position, spare);
            queue.add(spare);
            spare = null;
        } else if (queue.lessThan(queue.top(), spare)) {
            rowFiller.writeValues(position, spare);
            TopNRow nextSpare = queue.top();
            queue.updateTop(spare);
            spare = nextSpare;
        }
    }

    @Override
    public void finish() {
        if (spill != null && spill.ownsOutput()) {
            spill.finishInput();
            return;
        }
        if (output == null) {
            long start = System.nanoTime();
            output = buildResult();
            emitNanos += System.nanoTime() - start;
        }
    }

    @Override
    public boolean isFinished() {
        if (spill != null && spill.ownsOutput()) {
            return spill.isFinished();
        }
        return output != null && output.hasNext() == false;
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        if (spill != null && spill.ownsOutput()) {
            return spill.inputFinished;
        }
        return output != null && output.hasNext();
    }

    @Override
    public IsBlockedResult isBlocked() {
        // before the freeze there is the writer to wait for, once armed, and only while pages come
        if (spill == null || output != null) {
            return NOT_BLOCKED;
        }
        return spill.ownsOutput() ? spill.outputBlocked() : spill.blocked();
    }

    @Override
    public Page getOutput() {
        if (spill != null && spill.ownsOutput()) {
            return spill.getOutput();
        }
        if (output == null || output.hasNext() == false) {
            return null;
        }
        Page ret = output.next();
        pagesEmitted++;
        rowsEmitted += ret.getPositionCount();
        return ret;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(spare, inputQueue, output, keys, originTable, spill);
        inputQueue = null;
        output = null;
    }

    @Override
    public long ramBytesUsed() {
        long arrHeader = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
        long ref = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
        long size = SHALLOW_SIZE;
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * elementTypes.size());
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * encoders.size());
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * sortOrders.size());
        size += RamUsageEstimator.sizeOf(channelInKey);
        size += sortOrders.size() * SORT_ORDER_SIZE;
        if (keys != null) {
            size += keys.ramBytesUsed();
        }
        if (inputQueue != null) {
            size += inputQueue.ramBytesUsed();
        }
        if (spare != null) {
            size += spare.ramBytesUsed();
        }
        if (originTable != null) {
            size += originTable.ramBytesUsed();
        }
        if (spill != null) {
            size += spill.ramBytesUsed();
        }
        return size;
    }

    /**
     * This operator's spill counters with those of its replay operators, gone and current.
     */
    SpillStatus spillStatus() {
        return spill == null ? SpillStatus.NONE : spill.spillStatus().plus(spill.sortedStatus());
    }

    @Override
    public Status status() {
        if (spill != null || sortedOutputResident) {
            return new GroupedTopNOperatorStatus(
                receiveNanos,
                emitNanos,
                inputQueue != null ? inputQueue.size() : 0,
                keys != null ? keys.numKeys() : 0,
                ramBytesUsed(),
                pagesReceived,
                pagesEmitted,
                rowsReceived,
                rowsEmitted,
                spill == null ? 0 : spill.rowsSpilled(),
                spill == null ? 0 : spill.partitionsReplayed(),
                spillStatus(),
                sortedOutputResident
            );
        }
        return new GroupedTopNOperatorStatus(
            receiveNanos,
            emitNanos,
            inputQueue != null ? inputQueue.size() : 0,
            keys != null ? keys.numKeys() : 0,
            ramBytesUsed(),
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted
        );
    }

    @Override
    public String toString() {
        return "GroupedTopNOperator[count="
            + inputQueue
            + ", elementTypes="
            + elementTypes
            + ", encoders="
            + encoders
            + ", sortOrders="
            + sortOrders
            + ", groupKeys="
            + Arrays.toString(groupKeys)
            + ", outputOrdering="
            + outputOrdering
            + "]";
    }

    /**
     * Build the result iterator. Moves all rows from the {@link #inputQueue} and
     * {@link #close}s it.
     */
    private ReleasableIterator<Page> buildResult() {
        if (spare != null) {
            spare.close();
            spare = null;
        }

        if (inputQueue.size() == 0) {
            return ReleasableIterator.empty();
        }

        List<TopNRow> rows = inputQueue.popAll(outputOrdering);
        inputQueue.close();
        keys.close();
        inputQueue = null;
        keys = null;
        return new Result(rows);
    }

    private class Result implements ReleasableIterator<Page> {
        private final List<TopNRow> rows;
        private int r;

        private Result(List<TopNRow> rows) {
            this.rows = rows;
        }

        @Override
        public boolean hasNext() {
            return r < rows.size();
        }

        @Override
        public Page next() {
            long start = System.nanoTime();
            int size = Math.min(maxPageSize, rows.size() - r);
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

    private static long totalSize(ResultBuilder[] builders) {
        long total = 0;
        for (ResultBuilder b : builders) {
            total += b.estimatedBytes();
        }
        return total;
    }

    private void readKeys(ResultBuilder[] builders, BytesRef keys) {
        for (TopNOperator.SortOrder so : sortOrders) {
            if (keys.bytes[keys.offset] == so.nul()) {
                keys.offset++;
                keys.length--;
                continue;
            }
            keys.offset++;
            keys.length--;
            builders[so.channel()].decodeKey(keys, so.asc());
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

    private ResultBuilder[] newBuilders(int size) {
        ResultBuilder[] builders = new ResultBuilder[elementTypes.size()];
        boolean success = false;
        try {
            for (int b = 0; b < builders.length; b++) {
                builders[b] = ResultBuilder.resultBuilderFor(blockFactory, elementTypes.get(b), encoders.get(b), channelInKey[b], size);
            }
            success = true;
            return builders;
        } finally {
            if (success == false) {
                Releasables.close(builders);
            }
        }
    }

    /**
     * The runs a sorted operator's replays hand their rows to, in the order they come, which is the order ties are
     * broken in; the planned operator owns them and merges them. Driver thread only, as every replay runs on the
     * planned operator's driver.
     */
    static final class SortedRuns {
        private final List<SortedRun> runs = new ArrayList<>();

        void add(SortedRun run) {
            runs.add(run);
        }

        /** Hands the runs over, to the merge or to their deletion. */
        List<SortedRun> take() {
            List<SortedRun> taken = List.copyOf(runs);
            runs.clear();
            return taken;
        }
    }

    /**
     * The spilling side of the operator: when to freeze, which rows stay in memory, the rows of groups that give up
     * memory, and the replay operators; the routing and the replay are {@link KeyedSpill}'s. Every field is touched by
     * the driver thread only.
     */
    private final class Spill extends KeyedSpill {
        /** The encoders the operator was planned with, before {@code _doc} columns were bound to its origin table. */
        private final List<TopNEncoder> plannedEncoders;
        /**
         * The rows of the groups that went to the runs while the page being routed was offered, although they held rows
         * in memory: a row arrived that the queue had room for, or a row too wide for the memory left. Taken out of their
         * queues at once, so the group's later rows go to the runs, and sent there at {@link #endRoute}, ahead of the
         * page's own rows, so a run has every group's rows in arrival order.
         */
        private final List<TopNRow> splitRows = new ArrayList<>();
        /** Fills rows from the page being routed, between {@link #beginRoute} and {@link #endRoute}. */
        @Nullable
        private TopNOperator.RowFiller routeFiller;
        /** Whether the run is finishing, which happens once the input ended. */
        private boolean finishing;
        /**
         * The runs the sorted rows go to: the planned operator's, created at its freeze, or the planned operator's handed
         * to a replay. Null for unsorted output.
         */
        @Nullable
        private SortedRuns sortedRuns;
        /** Whether this operator is a replay of a sorted operator: its rows go to {@link #sortedRuns}, never to pages. */
        private final boolean sink;
        /**
         * What the operator emits once frozen, or, for a sink, the hand-over of its rows; see {@link FrozenOutput}. Made at
         * the freeze, or with a sink, so that an operator that never freezes allocates none.
         */
        @Nullable
        private FrozenOutput frozenOutput;
        private boolean inputFinished;

        Spill(DriverContext driverContext, List<TopNEncoder> plannedEncoders, int depth, int seed, @Nullable SortedRuns sink) {
            super(driverContext, groupKeys, elementTypes, "grouped-topn", depth, seed);
            this.plannedEncoders = plannedEncoders;
            this.sink = sink != null;
            this.sortedRuns = sink;
            if (sink != null) {
                this.frozenOutput = newFrozenOutput();
            }
        }

        private FrozenOutput newFrozenOutput() {
            return outputOrdering == OutputOrdering.SORTED ? new SortedOutput() : new ArrivalOrder();
        }

        /**
         * Whether the output is this object's: once frozen, and always for a sink, whose rows go to runs.
         */
        boolean ownsOutput() {
            return sink || frozen();
        }

        void finishInput() {
            inputFinished = true;
            if (frozen()) {
                startFinishing();
            }
        }

        /**
         * The sorted runs this operator wrote and the merge read back; its replays report their own.
         */
        SpillStatus sortedStatus() {
            return frozenOutput instanceof SortedOutput sorted ? sorted.status() : SpillStatus.NONE;
        }

        IsBlockedResult outputBlocked() {
            if (frozen() || inputFinished == false) {
                IsBlockedResult keyed = blocked();
                if (keyed.listener().isDone() == false) {
                    return keyed;
                }
            }
            return frozenOutput.blocked();
        }

        /**
         * Takes {@code page} if the operator is frozen or armed, and returns whether it did. One that is neither has
         * nothing to do for a page that the resident path does not do, since a trip fails the query as it does
         * without spilling: it asks its one question, see {@link #acquireHeadroom}, and leaves the page untouched to
         * {@link #addInputResident}, so that no row loop of its own stands in for that one.
         */
        boolean addInput(Page page) {
            boolean takes;
            try {
                takes = frozen() || acquireHeadroom();
            } catch (RuntimeException e) {
                page.releaseBlocks();
                throw e;
            }
            if (takes == false) {
                return false;
            }
            long start = System.nanoTime();
            int positionCount = page.getPositionCount();
            // the page is the operator's from here on: a throw before it was admitted or routed releases it
            boolean handedOver = false;
            try {
                if (frozen()) {
                    // only an append fails spilling, and appends start at the freeze
                    checkSpillFailure();
                    handedOver = true;
                    route(page);
                    return true;
                }
                if (shouldSpill(page)) {
                    freeze("the query would cross its budget");
                    handedOver = true;
                    route(page);
                    return true;
                }
                handedOver = true;
                admitOrFreeze(page);
                return true;
            } catch (RuntimeException e) {
                if (handedOver == false) {
                    page.releaseBlocks();
                }
                throw e;
            } finally {
                pagesReceived++;
                rowsReceived += positionCount;
                receiveNanos += System.nanoTime() - start;
            }
        }

        /**
         * The path of an armed operator: the resident one, except that a breaker trip is the freeze, the headroom
         * being in hand. A trip while the keys are added comes before any row is offered, and the page goes through
         * the frozen path whole. A trip at a row comes before that row touched its queue, since every allocation
         * precedes the queue's change: the rows before it stay offered, as an eviction can't be undone, and the row
         * and the rest of the page go through the frozen path, so no row is offered twice or lost.
         */
        private void admitOrFreeze(Page page) {
            boolean routed = false;
            try {
                TopNOperator.RowFiller rowFiller = new TopNOperator.RowFiller(elementTypes, encoders, sortOrders, channelInKey, page);
                int[] groupIds;
                try {
                    groupIds = keys.add(page);
                } catch (CircuitBreakingException e) {
                    if (mayFreeze() == false) {
                        throw e;
                    }
                    freeze("the breaker tripped while adding the keys of a page");
                    routed = true;
                    route(page);
                    return;
                }
                int positionCount = page.getPositionCount();
                int position = 0;
                try {
                    for (; position < positionCount; position++) {
                        processRow(rowFiller, position, groupIds[position]);
                    }
                } catch (CircuitBreakingException e) {
                    if (mayFreeze() == false) {
                        throw e;
                    }
                    freeze("the breaker tripped while adding the rows of a page");
                    if (position == 0) {
                        routed = true;
                        route(page);
                    } else {
                        int[] rest = new int[positionCount - position];
                        for (int i = 0; i < rest.length; i++) {
                            rest[i] = position + i;
                        }
                        route(page.filter(false, rest, 0, rest.length));
                    }
                }
            } finally {
                if (routed == false) {
                    page.releaseBlocks();
                }
            }
        }

        private void freeze(String reason) {
            if (outputOrdering == OutputOrdering.SORTED && sortedRuns == null) {
                sortedRuns = new SortedRuns();
            }
            if (frozenOutput == null) {
                frozenOutput = newFrozenOutput();
            }
            freeze(reason, inputQueue.groupSlots());
        }

        @Override
        protected int[] lookup(Page page) {
            return keys.lookup(page);
        }

        @Override
        protected void beginRoute(Page page) {
            routeFiller = new TopNOperator.RowFiller(elementTypes, encoders, sortOrders, channelInKey, page);
        }

        /**
         * A row of a group whose queue is full competes there, replacing the top or dropped, as without spilling; that
         * allocates nothing but for a wider row. Any other row goes to the runs; a row of a group that holds rows splits
         * it, and the group's rows go to the runs at the end of the page, ahead of the page's own.
         */
        @Override
        protected boolean keep(Page page, int position, int groupId) {
            if (groupId < 0) {
                return false;
            }
            TopNQueue queue = inputQueue.queueOrNull(groupId);
            if (queue == null) {
                return false;
            }
            if (queue.size() < queue.topCount) {
                split(groupId);
                return false;
            }
            try {
                if (spare == null) {
                    spare = new TopNRow(breaker, routeFiller.preAllocatedKeysSize(), routeFiller.preAllocatedValueSize());
                } else {
                    spare.clear();
                }
                routeFiller.writeKey(position, spare);
                if (queue.lessThan(queue.top(), spare)) {
                    routeFiller.writeValues(position, spare);
                    TopNRow nextSpare = queue.top();
                    queue.updateTop(spare);
                    spare = nextSpare;
                }
                return true;
            } catch (CircuitBreakingException e) {
                // the queue is untouched: the group gives up memory, as one with room would
                split(groupId);
                return false;
            }
        }

        private void split(int groupId) {
            inputQueue.takeGroupInto(groupId, splitRows);
        }

        /**
         * The rows the groups split by this page held go to the runs now, before the page's own rows do: every one of
         * them came before the row that split its group. Taken in the order of the group's heap, they rebuild the same
         * heap in the replay, which then sees the group's later rows in the order they came, so it keeps the rows the
         * operator would have kept in memory, ties included.
         */
        @Override
        protected void endRoute(Page page) {
            routeFiller = null;
            if (splitRows.isEmpty()) {
                return;
            }
            List<TopNRow> rows = new ArrayList<>(splitRows);
            splitRows.clear();
            try (Result result = new Result(rows)) {
                while (result.hasNext()) {
                    spill(result.next());
                }
            }
        }

        boolean isFinished() {
            return inputFinished && (finishing || frozen() == false) && frozenOutput.isFinished();
        }

        /** Once the input ended, the run is finished. */
        void startFinishing() {
            if (finishing || inputFinished == false) {
                return;
            }
            finishing = true;
            maybeStartFinishing(true);
        }

        /**
         * The output once frozen: nothing before the input ended and every row routed; then the groups held to the end,
         * and then the replay.
         */
        Page getOutput() {
            checkSpillFailure();
            if (frozen()) {
                if (finishing == false) {
                    return null;
                }
            } else if (inputFinished == false) {
                return null;
            }
            Page out = frozenOutput.next();
            if (out != null) {
                pagesEmitted++;
                rowsEmitted += out.getPositionCount();
            }
            return out;
        }

        /** The page the queues were last sampled at, what the sample made of them, and how many samples were taken. */
        private int sampledAtPage = -1;
        private long sampledQueueBytes;
        private long samples;

        /**
         * The keys, which report their size without a walk, and an estimate of the queues with their rows, from a
         * sample taken once per page that asks, see {@link GroupedQueue#sampledBytes}. No row is counted and no queue
         * walked for it: an operator that holds a million rows pays what one that holds twenty does. Being an
         * estimate, it lets the operator arm, or spill, somewhat before or after it holds the own-state minimum where
         * a few groups hold much more than the rest. Nothing else follows from it: an operator that is not armed
         * fails on a trip as it does without spilling, and one armed early holds its headroom early.
         */
        @Override
        protected long ownBytes() {
            if (inputQueue == null) {
                return keys == null ? 0 : keys.ramBytesUsed();
            }
            if (sampledAtPage != pagesReceived) {
                sampledAtPage = pagesReceived;
                sampledQueueBytes = inputQueue.sampledBytes(keys.numKeys(), samples++);
            }
            return keys.ramBytesUsed() + sampledQueueBytes;
        }

        @Override
        protected Operator newReplay(int depth, int seed) {
            return new GroupedTopNOperator(
                blockFactory,
                driverContext.breaker(),
                topCount,
                elementTypes,
                plannedEncoders,
                sortOrders,
                groupKeys,
                maxPageSize,
                jumboPageBytes,
                outputOrdering,
                driverContext,
                depth,
                seed,
                sortedRuns
            );
        }

        @Override
        protected void releaseFrozenState() {
            Releasables.close(spare, inputQueue, keys);
            spare = null;
            inputQueue = null;
            keys = null;
        }

        @Override
        protected SpillStatus spillStatusOf(Operator replayOperator) {
            return ((GroupedTopNOperator) replayOperator).spillStatus();
        }

        @Override
        public void close() {
            // rows of split groups are left only by a failure while their page was routed
            Releasables.closeExpectNoException(super::close, Releasables.wrap(splitRows), frozenOutput);
            splitRows.clear();
        }

        /**
         * The one seam through which a frozen operator's output leaves it. It has two sources: the rows of the groups
         * held to the end, and what each replayed partition's operator gives, one partition after the other. A
         * {@code NOT_SORTED} stage takes them in arrival order ({@link ArrivalOrder}); a {@code SORTED} stage hands each
         * source, sorted, to a run, and reads the runs back through a merge ({@link SortedOutput}).
         */
        private interface FrozenOutput extends Releasable {
            /**
             * The next page, or {@code null} when there's none now. Called only once the input ended and every row was
             * routed.
             */
            @Nullable
            Page next();

            /** Whether every source is drained. */
            boolean isFinished();

            /** What the output waits on, past what the replay waits on. */
            IsBlockedResult blocked();
        }

        /** The sources in arrival order: the held groups' rows first, then each replayed partition's pages as emitted. */
        private final class ArrivalOrder implements FrozenOutput {
            @Nullable
            private ReleasableIterator<Page> held;

            @Override
            public Page next() {
                if (held == null) {
                    long start = System.nanoTime();
                    held = buildResult();
                    emitNanos += System.nanoTime() - start;
                }
                return held.hasNext() ? held.next() : replayOutput();
            }

            @Override
            public boolean isFinished() {
                return held != null && held.hasNext() == false && replayDone();
            }

            @Override
            public IsBlockedResult blocked() {
                return NOT_BLOCKED;
            }

            @Override
            public void close() {
                Releasables.close(held);
                held = null;
            }
        }

        /**
         * Sorted output: the held groups' rows, sorted, go to a run; each replay, a sink, does the same with its own,
         * frozen or not; the planned operator then merges every run into pages. Ties go to the run handed over first.
         */
        private final class SortedOutput implements FrozenOutput {
            /** The held groups' rows in order, each released once in the run; null before the input ended and after. */
            @Nullable
            private List<TopNRow> held;
            private int nextHeld;
            private boolean heldWritten;
            @Nullable
            private DriverSpillOperation<SortedRunWriter> creating;
            @Nullable
            private SortedRunWriter writer;
            @Nullable
            private DriverSpillOperation<SortedRun> sealing;
            @Nullable
            private SortedRunMerger merger;
            @Nullable
            private ResultBuilder[] builders;
            private int rowsInPage;
            private long sortedBytes;
            private int sortedRunCount;
            private long mergeReadBytes;

            @Override
            public Page next() {
                try {
                    return nextPage();
                } catch (RuntimeException e) {
                    // what a run writer or the merge was refused by, the breaker, the store's limit or the codec's
                    // pool, fails the driver as its own
                    throw asDriverFailure(e);
                }
            }

            private Page nextPage() {
                if (heldWritten == false && writeHeld() == false) {
                    return null;
                }
                if (frozen() && replayDone() == false) {
                    Page unexpected = replayOutput();
                    if (unexpected != null) {
                        unexpected.releaseBlocks();
                        throw new IllegalStateException("a replay of a sorted operator emitted a page instead of a run");
                    }
                    if (replayDone() == false) {
                        return null;
                    }
                }
                if (sink) {
                    return null;
                }
                if (merger == null) {
                    List<SortedRun> runs = sortedRuns.take();
                    long frames = 0;
                    for (SortedRun run : runs) {
                        frames += run.frames();
                    }
                    // the groups are written out by now: the merge takes a share of the budget, and fans in no less than two
                    SortedRunMerger.Options options = MERGE_OPTIONS.fitting(scope.budgetBytes() / MERGE_BUDGET_SHARE, frames);
                    merger = new SortedRunMerger(driverContext, scope, "grouped-topn-merge", runs, null, Long.MAX_VALUE, options);
                }
                return mergedPage();
            }

            /**
             * Writes the held groups' rows to a run, sorted; false while waiting on the writer.
             */
            private boolean writeHeld() {
                if (held == null) {
                    if (spare != null) {
                        spare.close();
                        spare = null;
                    }
                    held = inputQueue == null ? List.of() : inputQueue.popAll(OutputOrdering.SORTED);
                    if (frozen() == false) {
                        // a sink that never froze: nothing releases its state but this
                        Releasables.close(inputQueue, keys);
                        inputQueue = null;
                        keys = null;
                    }
                    if (held.isEmpty()) {
                        heldWritten = true;
                        held = null;
                        return true;
                    }
                    String name = runName() + "-sorted";
                    creating = DriverSpillOperation.issue(
                        driverContext,
                        "sorted run writer",
                        l -> SortedRunWriter.create(scope.spillScope(), name, scope.rootView(), scope.codecExecutor(), WRITER_OPTIONS, l)
                    );
                }
                if (writer == null) {
                    if (creating.isDone() == false) {
                        return false;
                    }
                    Exception failure = creating.failure();
                    if (failure != null) {
                        creating = null;
                        throw failure instanceof RuntimeException e ? e : new IllegalStateException(failure);
                    }
                    writer = creating.result();
                    creating = null;
                }
                if (sealing == null) {
                    while (nextHeld < held.size()) {
                        if (writer.mayAppend() == false) {
                            return false;
                        }
                        try (TopNRow row = held.set(nextHeld++, null)) {
                            if (row.shardRefCounter != null) {
                                writer.pin(row.shardRefCounter);
                            }
                            writer.append(row.keys.bytesRefView(), row.values.bytesRefView());
                        }
                    }
                    writer.checkFailure();
                    SortedRunWriter sealed = writer;
                    sealing = DriverSpillOperation.issue(driverContext, "sorted run seal", sealed::finish);
                }
                if (sealing.isDone() == false) {
                    return false;
                }
                Exception failure = sealing.failure();
                writer = null;
                if (failure != null) {
                    sealing = null;
                    throw failure instanceof RuntimeException e ? e : new IllegalStateException(failure);
                }
                SortedRun run = sealing.result();
                sealing = null;
                sortedBytes += run.bytes();
                sortedRunCount++;
                sortedRuns.add(run);
                held = null;
                heldWritten = true;
                return true;
            }

            /**
             * The next page of the merge: full, or the last one; null while the merge waits on a read.
             */
            @Nullable
            private Page mergedPage() {
                long start = System.nanoTime();
                try {
                    while (true) {
                        if (builders == null) {
                            builders = newBuilders(maxPageSize);
                            rowsInPage = 0;
                        }
                        int emitted = merger.emit((key, value) -> {
                            readKeys(builders, key);
                            readValues(builders, value);
                            rowsInPage++;
                            return rowsInPage < maxPageSize && totalSize(builders) <= jumboPageBytes;
                        });
                        mergeReadBytes = merger.bytesRead();
                        boolean full = rowsInPage >= maxPageSize || (rowsInPage > 0 && totalSize(builders) > jumboPageBytes);
                        if (full || (merger.isDone() && rowsInPage > 0)) {
                            try {
                                return new Page(ResultBuilder.buildAll(builders));
                            } finally {
                                Releasables.close(builders);
                                builders = null;
                            }
                        }
                        if (merger.isDone()) {
                            Releasables.close(builders);
                            builders = null;
                            return null;
                        }
                        if (emitted == 0) {
                            return null;
                        }
                    }
                } finally {
                    emitNanos += System.nanoTime() - start;
                }
            }

            @Override
            public boolean isFinished() {
                if (heldWritten == false || (frozen() && replayDone() == false)) {
                    return false;
                }
                return sink || (merger != null && builders == null && merger.isFinished());
            }

            @Override
            public IsBlockedResult blocked() {
                if (creating != null && creating.isDone() == false) {
                    return creating.blocked();
                }
                if (writer != null && writer.mayAppend() == false) {
                    return writer.blocked();
                }
                if (sealing != null && sealing.isDone() == false) {
                    return sealing.blocked();
                }
                if (merger != null) {
                    return merger.blocked();
                }
                return NOT_BLOCKED;
            }

            SpillStatus status() {
                return new SpillStatus(sortedBytes, mergeReadBytes, sortedRunCount, 0);
            }

            /**
             * Releases the rows not written, the page being built and the merge, which deletes its runs; aborts the writer;
             * and deletes a run sealed after this close, and the runs this planned operator never merged.
             */
            @Override
            public void close() {
                if (held != null) {
                    Releasables.close(held);
                    held = null;
                }
                if (builders != null) {
                    Releasables.closeExpectNoException(builders);
                }
                Releasables.closeExpectNoException(merger);
                builders = null;
                merger = null;
                if (writer != null && sealing == null) {
                    SortedRunWriter aborted = writer;
                    driverContext.addAsyncAction();
                    aborted.abort(ActionListener.running(driverContext::removeAsyncAction));
                }
                writer = null;
                if (creating != null) {
                    driverContext.addAsyncAction();
                    creating.completion()
                        .addListener(
                            ActionListener.wrap(
                                created -> created.abort(ActionListener.running(driverContext::removeAsyncAction)),
                                e -> driverContext.removeAsyncAction()
                            )
                        );
                    creating = null;
                }
                if (sealing != null) {
                    driverContext.addAsyncAction();
                    sealing.completion()
                        .addListener(
                            ActionListener.wrap(
                                sealed -> sealed.delete(ActionListener.running(driverContext::removeAsyncAction)),
                                e -> driverContext.removeAsyncAction()
                            )
                        );
                    sealing = null;
                }
                if (sink == false && sortedRuns != null) {
                    for (SortedRun run : sortedRuns.take()) {
                        driverContext.addAsyncAction();
                        run.delete(ActionListener.running(driverContext::removeAsyncAction));
                    }
                }
            }
        }
    }

    /** Frames of 64 KB in chunks of 64 KB, two frames in flight: what one run being written holds. */
    private static final SortedRunWriter.Options WRITER_OPTIONS = SortedRunWriter.Options.DEFAULT;
    private static final SortedRunMerger.Options MERGE_OPTIONS = SortedRunMerger.Options.DEFAULT;
    /** The coordinator's merge stays within the query's budget divided by this, see {@link SortedRunMerger.Options#fitting}. */
    private static final int MERGE_BUDGET_SHARE = 4;

}
