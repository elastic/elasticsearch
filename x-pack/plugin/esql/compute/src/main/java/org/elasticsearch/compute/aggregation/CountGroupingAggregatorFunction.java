/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.PriorityQueue;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.compute.operator.DriverContext;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

public class CountGroupingAggregatorFunction implements GroupingAggregatorFunction {

    private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
        new IntermediateStateDesc("count", ElementType.LONG),
        new IntermediateStateDesc("seen", ElementType.BOOLEAN)
    );

    private static final int INTS_PER_PAGE = PageCacheRecycler.PAGE_SIZE_IN_BYTES / Integer.BYTES;
    private static final int INT_PAGE_SHIFT = Integer.numberOfTrailingZeros(INTS_PER_PAGE);
    private static final int INT_PAGE_MASK = INTS_PER_PAGE - 1;

    private static final int LONGS_PER_PAGE = PageCacheRecycler.PAGE_SIZE_IN_BYTES / Long.BYTES;
    private static final int LONG_PAGE_SHIFT = Integer.numberOfTrailingZeros(LONGS_PER_PAGE);
    private static final int LONG_PAGE_MASK = LONGS_PER_PAGE - 1;

    private final CircuitBreaker breaker;
    private long usedBytes;
    private int capacity;
    private int[][] intPages;
    private long[][] longPages;

    private final List<Integer> channels;
    private final DriverContext driverContext;
    private final boolean countAll;

    private boolean maybeZeros;
    private int allOnesUpTo = 0;

    public static List<IntermediateStateDesc> intermediateStateDesc() {
        return INTERMEDIATE_STATE_DESC;
    }

    CountGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext) {
        this.channels = channels;
        this.driverContext = driverContext;
        this.countAll = channels.isEmpty();
        this.breaker = driverContext.breaker();
        final int initialLength = 256;
        reserveBytes(bytesUsedByPagesArray(1) + bytesUsedByIntArray(initialLength));
        this.intPages = new int[1][initialLength];
        this.capacity = initialLength;
    }

    private int blockIndex() {
        return countAll ? 0 : channels.get(0);
    }

    @Override
    public int intermediateBlockCount() {
        return intermediateStateDesc().size();
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        Block valuesBlock = page.getBlock(blockIndex());
        if (countAll == false) {
            if (valuesBlock.areAllValuesNull()) {
                maybeZeros = true;
                return null;
            }
            Vector valuesVector = valuesBlock.asVector();
            if (valuesVector == null) {
                maybeZeros = true;
                return new AddInput() {
                    @Override
                    public void add(int positionOffset, IntArrayBlock groupIds) {
                        addRawInput(positionOffset, groupIds, valuesBlock);
                    }

                    @Override
                    public void add(int positionOffset, IntBigArrayBlock groupIds) {
                        addRawInput(positionOffset, groupIds, valuesBlock);
                    }

                    @Override
                    public void add(int positionOffset, IntVector groupIds) {
                        addRawInput(positionOffset, groupIds, valuesBlock);
                    }

                    @Override
                    public void close() {}
                };
            }
        }
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                addRawInput(groupIds);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                addRawInput(groupIds);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                addRawInput(groupIds);
            }

            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                // Every position counts once here, so a run counts as many as it is long.
                for (int run = 0; run < runs.runCount(); run++) {
                    accumulateCount(runs.groupId(run), runs.length(run));
                }
            }

            @Override
            public void close() {}
        };
    }

    private void addRawInput(int positionOffset, IntVector groups, Block values) {
        int position = positionOffset;
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++, position++) {
            if (values.isNull(position)) {
                continue;
            }
            int groupId = groups.getInt(groupPosition);
            accumulateCount(groupId, getBlockValueCountAtPosition(values, position));
        }
    }

    /**
     * Returns the number of values at a given position in a block
     * @param values block
     * @param position position to get the number of values
     * @return
     */
    protected int getBlockValueCountAtPosition(Block values, int position) {
        return values.getValueCount(position);
    }

    private void addRawInput(int positionOffset, IntArrayBlock groups, Block values) {
        int position = positionOffset;
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++, position++) {
            if (groups.isNull(groupPosition) || values.isNull(position)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                accumulateCount(groupId, getBlockValueCountAtPosition(values, position));
            }
        }
    }

    private void addRawInput(int positionOffset, IntBigArrayBlock groups, Block values) {
        int position = positionOffset;
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++, position++) {
            if (groups.isNull(groupPosition) || values.isNull(position)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                accumulateCount(groupId, getBlockValueCountAtPosition(values, position));
            }
        }
    }

    /**
     * This method is called for count all.
     */
    private void addRawInput(IntVector groups) {
        if (groups.isConstant()) {
            accumulateCount(groups.getInt(0), groups.getPositionCount());
        } else {
            for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
                int groupId = groups.getInt(groupPosition);
                accumulateCount(groupId, 1);
            }
        }
    }

    /**
     * This method is called for count all.
     */
    private void addRawInput(IntArrayBlock groups) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                accumulateCount(groupId, 1);
            }
        }
    }

    /**
     * This method is called for count all.
     */
    private void addRawInput(IntBigArrayBlock groups) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                accumulateCount(groupId, 1);
            }
        }
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        // no need to track seen groups, as count returns 0 for groups without values.
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        maybeZeros = true;
        assert page.getBlockCount() >= blockIndex() + intermediateStateDesc().size();
        LongVector count = page.<LongBlock>getBlock(channels.get(0)).asVector();
        BooleanVector seen = page.<BooleanBlock>getBlock(channels.get(1)).asVector();
        assert count.getPositionCount() == seen.getPositionCount();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                accumulateCount(groupId, count.getLong(groupPosition + positionOffset));
            }
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        maybeZeros = true;
        assert page.getBlockCount() >= blockIndex() + intermediateStateDesc().size();
        LongVector count = page.<LongBlock>getBlock(channels.get(0)).asVector();
        BooleanVector seen = page.<BooleanBlock>getBlock(channels.get(1)).asVector();
        assert count.getPositionCount() == seen.getPositionCount();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                accumulateCount(groupId, count.getLong(groupPosition + positionOffset));
            }
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        assert page.getBlockCount() >= blockIndex() + intermediateStateDesc().size();
        maybeZeros = true;
        LongVector count = page.<LongBlock>getBlock(channels.get(0)).asVector();
        BooleanVector seen = page.<BooleanBlock>getBlock(channels.get(1)).asVector();
        assert count.getPositionCount() == seen.getPositionCount();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            accumulateCount(groups.getInt(groupPosition), count.getLong(groupPosition + positionOffset));
        }
    }

    @Override
    public GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateIntermediate(
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return this::evaluateIntermediate;
    }

    private void evaluateIntermediate(Block[] blocks, int offset, IntVector selectedInPage) {
        evaluateFinal(blocks, offset, selectedInPage);
        // Unlike other aggregations, we return 0 for groups without values instead of null.
        // Therefore, we can always return true for seen, and do not need to track seen groups.
        blocks[offset + 1] = driverContext.blockFactory().newConstantBooleanBlockWith(true, selectedInPage.getPositionCount());
    }

    @Override
    public GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateFinal(
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return this::evaluateFinal;
    }

    private void accumulateCount(int groupId, long value) {
        assert (longPages == null) != (intPages == null);
        if (longPages != null) {
            accumulateLongCount(groupId, value);
            return;
        }
        if (groupId >= capacity) {
            growIntCounts(groupId);
        }
        final int[] intPage = intPages[groupId >>> INT_PAGE_SHIFT];
        final int indexInPage = groupId & INT_PAGE_MASK;
        final long total = intPage[indexInPage] + value;
        final int intTotal = (int) total;
        if (total == intTotal) {
            intPage[indexInPage] = intTotal;
        } else {
            migrateToLongCounts();
            accumulateLongCount(groupId, value);
        }
    }

    private void accumulateLongCount(int groupId, long value) {
        if (groupId >= capacity) {
            growLongCounts(groupId);
        }
        longPages[groupId >>> LONG_PAGE_SHIFT][groupId & LONG_PAGE_MASK] += value;
    }

    private void growIntCounts(int groupId) {
        if (capacity < INTS_PER_PAGE) {
            reserveBytes(bytesUsedByIntArray(INTS_PER_PAGE));
            intPages[0] = Arrays.copyOf(intPages[0], INTS_PER_PAGE);
            releaseBytes(bytesUsedByIntArray(capacity));
            capacity = INTS_PER_PAGE;
            if (capacity > groupId) {
                return;
            }
        }
        final int pageIndex = groupId >>> INT_PAGE_SHIFT;
        int oldLength = intPages.length;
        if (pageIndex >= oldLength) {
            final int newLength = ArrayUtil.oversize(pageIndex + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            reserveBytes(bytesUsedByPagesArray(newLength));
            intPages = Arrays.copyOf(intPages, newLength);
            releaseBytes(bytesUsedByPagesArray(oldLength));
        }
        if (capacity == groupId) {
            reserveBytes(bytesUsedByIntArray(INTS_PER_PAGE));
            intPages[pageIndex] = new int[INTS_PER_PAGE];
            capacity += INTS_PER_PAGE;
            return;
        }
        int lastPage = capacity >>> INT_PAGE_SHIFT;
        for (int i = lastPage; i <= pageIndex; i++) {
            assert intPages[i] == null;
            reserveBytes(bytesUsedByIntArray(INTS_PER_PAGE));
            intPages[i] = new int[INTS_PER_PAGE];
        }
        capacity = (pageIndex + 1) << INT_PAGE_SHIFT;
    }

    private void growLongCounts(int groupId) {
        if (capacity < LONGS_PER_PAGE) {
            reserveBytes(bytesUsedByLongArray(LONGS_PER_PAGE));
            longPages[0] = Arrays.copyOf(longPages[0], LONGS_PER_PAGE);
            releaseBytes(bytesUsedByLongArray(capacity));
            capacity = LONGS_PER_PAGE;
            if (capacity > groupId) {
                return;
            }
        }
        final int pageIndex = groupId >>> LONG_PAGE_SHIFT;
        int oldLength = longPages.length;
        if (pageIndex >= oldLength) {
            final int newLength = ArrayUtil.oversize(pageIndex + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            reserveBytes(bytesUsedByPagesArray(newLength));
            longPages = Arrays.copyOf(longPages, newLength);
            releaseBytes(bytesUsedByPagesArray(oldLength));
        }
        if (capacity == groupId) {
            reserveBytes(bytesUsedByLongArray(LONGS_PER_PAGE));
            longPages[pageIndex] = new long[LONGS_PER_PAGE];
            capacity += LONGS_PER_PAGE;
            return;
        }
        int lastPage = capacity >>> LONG_PAGE_SHIFT;
        for (int i = lastPage; i <= pageIndex; i++) {
            assert longPages[i] == null;
            reserveBytes(bytesUsedByLongArray(LONGS_PER_PAGE));
            longPages[i] = new long[LONGS_PER_PAGE];
        }
        capacity = (pageIndex + 1) << LONG_PAGE_SHIFT;
    }

    private void migrateToLongCounts() {
        assert longPages == null;
        final int numPages = Math.ceilDiv(capacity, LONGS_PER_PAGE);
        final int longsPerPage = Math.min(capacity, LONGS_PER_PAGE);
        reserveBytes(bytesUsedByPagesArray(numPages) + numPages * bytesUsedByLongArray(longsPerPage));
        longPages = new long[numPages][];
        for (int p = 0; p < numPages; p++) {
            longPages[p] = new long[longsPerPage];
        }
        for (int i = 0; i < capacity; i++) {
            longPages[i >>> LONG_PAGE_SHIFT][i & LONG_PAGE_MASK] = intPages[i >>> INT_PAGE_SHIFT][i & INT_PAGE_MASK];
        }
        long bytesUsedByInts = bytesUsedByPagesArray(intPages.length) + Math.ceilDiv(capacity, INTS_PER_PAGE) * bytesUsedByIntArray(
            Math.min(capacity, INTS_PER_PAGE)
        );
        intPages = null;
        releaseBytes(bytesUsedByInts);
    }

    private void reserveBytes(long bytes) {
        breaker.addEstimateBytesAndMaybeBreak(bytes, "CountGroupingAggregatorFunction");
        usedBytes += bytes;
    }

    private void releaseBytes(long bytes) {
        breaker.addWithoutBreaking(-bytes);
        usedBytes -= bytes;
    }

    private void evaluateFinal(Block[] blocks, int offset, IntVector selectedInPage) {
        try (LongVector.Builder builder = driverContext.blockFactory().newLongVectorFixedBuilder(selectedInPage.getPositionCount())) {
            final int positionCount = selectedInPage.getPositionCount();
            final int[][] pages = intPages;
            if (pages != null) {
                final int capacity = this.capacity;
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selectedInPage.getInt(i);
                    builder.appendLong(groupId < capacity ? pages[groupId >>> INT_PAGE_SHIFT][groupId & INT_PAGE_MASK] : 0L);
                }
            } else {
                final long[][] longs = longPages;
                final int capacity = this.capacity;
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selectedInPage.getInt(i);
                    builder.appendLong(groupId < capacity ? longs[groupId >>> LONG_PAGE_SHIFT][groupId & LONG_PAGE_MASK] : 0L);
                }
            }
            blocks[offset] = builder.build().asBlock();
        }
    }

    @Override
    public IntVector selectTopN(IntVector selected, int limit, boolean asc, boolean hasTieBreaker) {
        if (limit == 0) {
            return driverContext.blockFactory().newIntArrayVector(new int[0], 0);
        }
        int positionCount = selected.getPositionCount();
        // With a tie-breaker, at least limit groups survive the boundary, so the tie-storm fallback below is guaranteed.
        if (positionCount <= limit || (hasTieBreaker && limit >= positionCount / 2)) {
            selected.incRef();
            return selected;
        }
        if (allOnesUpTo > selected.max()) {
            return selected.slice(0, limit);
        }
        record GroupIdAndCount(int groupId, long count) {

        }
        long usedBytes = ((long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * 2L + Long.BYTES + Integer.BYTES + Integer.BYTES) * limit;
        driverContext.blockFactory().adjustBreaker(usedBytes);
        try {
            final PriorityQueue<GroupIdAndCount> pq;
            if (asc) {
                pq = new PriorityQueue<>(limit) {
                    @Override
                    protected boolean lessThan(GroupIdAndCount a, GroupIdAndCount b) {
                        return a.count > b.count;
                    }
                };
            } else {
                pq = new PriorityQueue<>(limit) {
                    @Override
                    protected boolean lessThan(GroupIdAndCount a, GroupIdAndCount b) {
                        return a.count < b.count;
                    }
                };
            }
            final int[][] pages = intPages;
            final long[][] longs = longPages;
            final int capacity = this.capacity;
            if (pages != null) {
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selected.getInt(i);
                    final long count = groupId < capacity ? pages[groupId >>> INT_PAGE_SHIFT][groupId & INT_PAGE_MASK] : 0L;
                    if (pq.size() == limit && (asc ? count >= pq.top().count : count <= pq.top().count)) {
                        continue;
                    }
                    pq.insertWithOverflow(new GroupIdAndCount(groupId, count));
                }
            } else {
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selected.getInt(i);
                    final long count = groupId < capacity ? longs[groupId >>> LONG_PAGE_SHIFT][groupId & LONG_PAGE_MASK] : 0L;
                    if (pq.size() == limit && (asc ? count >= pq.top().count : count <= pq.top().count)) {
                        continue;
                    }
                    pq.insertWithOverflow(new GroupIdAndCount(groupId, count));
                }
            }
            if (hasTieBreaker == false) {
                final int[] topGroupIds = new int[pq.size()];
                int idx = 0;
                for (GroupIdAndCount groupIdAndCount : pq) {
                    topGroupIds[idx++] = groupIdAndCount.groupId;
                }
                // sort the new selected
                Arrays.sort(topGroupIds);
                IntVector vector = driverContext.blockFactory().newIntArrayVector(topGroupIds, topGroupIds.length, usedBytes);
                usedBytes = 0;
                return vector;
            }
            // Extract boundary and release the PQ reservation before allocating any tie-preserving vector.
            final long boundary = pq.top().count;
            final long pqBytes = usedBytes;
            usedBytes = 0;
            driverContext.blockFactory().adjustBreaker(-pqBytes);
            int tieCount = 0;
            if (pages != null) {
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selected.getInt(i);
                    final long count = groupId < capacity ? pages[groupId >>> INT_PAGE_SHIFT][groupId & INT_PAGE_MASK] : 0L;
                    if (asc ? count <= boundary : count >= boundary) {
                        tieCount++;
                    }
                }
            } else {
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selected.getInt(i);
                    final long count = groupId < capacity ? longs[groupId >>> LONG_PAGE_SHIFT][groupId & LONG_PAGE_MASK] : 0L;
                    if (asc ? count <= boundary : count >= boundary) {
                        tieCount++;
                    }
                }
            }
            // Tie-storm fallback: avoid copying when half or more groups survive the boundary.
            if (tieCount >= positionCount / 2) {
                selected.incRef();
                return selected;
            }
            try (IntVector.FixedBuilder builder = driverContext.blockFactory().newIntVectorFixedBuilder(tieCount)) {
                int idx = 0;
                if (pages != null) {
                    for (int i = 0; i < positionCount; i++) {
                        final int groupId = selected.getInt(i);
                        final long count = groupId < capacity ? pages[groupId >>> INT_PAGE_SHIFT][groupId & INT_PAGE_MASK] : 0L;
                        if (asc ? count <= boundary : count >= boundary) {
                            builder.appendInt(idx++, groupId);
                        }
                    }
                } else {
                    for (int i = 0; i < positionCount; i++) {
                        final int groupId = selected.getInt(i);
                        final long count = groupId < capacity ? longs[groupId >>> LONG_PAGE_SHIFT][groupId & LONG_PAGE_MASK] : 0L;
                        if (asc ? count <= boundary : count >= boundary) {
                            builder.appendInt(idx++, groupId);
                        }
                    }
                }
                assert idx == tieCount : idx + " != " + tieCount;
                return builder.build();
            }
        } finally {
            if (usedBytes > 0) {
                driverContext.blockFactory().adjustBreaker(-usedBytes);
            }
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(this.getClass().getSimpleName()).append("[");
        sb.append("channels=").append(channels);
        sb.append("]");
        return sb.toString();
    }

    @Override
    public void close() {
        intPages = null;
        longPages = null;
        releaseBytes(usedBytes);
    }

    static long bytesUsedByPagesArray(int arrayLength) {
        return RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * arrayLength
        );
    }

    static long bytesUsedByIntArray(int arrayLength) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Integer.BYTES * arrayLength);
    }

    static long bytesUsedByLongArray(int arrayLength) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Long.BYTES * arrayLength);
    }

    @Override
    public boolean supportPartitioning(AggregatorMode mode) {
        return true;
    }

    static final class AllOnes implements PartitionedState {
        static final AllOnes INSTANCE = new AllOnes();

        @Override
        public boolean hasAllValues(int partition) {
            return true;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {}

        @Override
        public void releaseAll(CircuitBreaker breaker) {}
    }

    static final class CountPartitionedState implements PartitionedState {
        static final long BASE_RAM_USAGE = RamUsageEstimator.shallowSizeOf(CountPartitionedState.class);

        @Override
        public boolean hasAllValues(int partition) {
            // count is never null
            return true;
        }

        final long baseBytes;
        final byte[][] bytes;
        final int[][] ints;
        final long[][] longs;

        CountPartitionedState(CircuitBreaker breaker, int width, int partitionSize) {
            this.baseBytes = BASE_RAM_USAGE + RamUsageEstimator.alignObjectSize(
                (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * NUM_PARTITIONS
            );
            breaker.addEstimateBytesAndMaybeBreak(
                baseBytes + NUM_PARTITIONS * bytesUsedByArray(width, partitionSize),
                "CountPartitionedState"
            );
            this.bytes = width == Byte.BYTES ? new byte[NUM_PARTITIONS][partitionSize] : null;
            this.ints = width == Integer.BYTES ? new int[NUM_PARTITIONS][partitionSize] : null;
            this.longs = width == Long.BYTES ? new long[NUM_PARTITIONS][partitionSize] : null;
        }

        static long bytesUsedByArray(int width, int arrayLength) {
            return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) width * arrayLength);
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            breaker.addWithoutBreaking(-clearPartition(partition));
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long usedBytes = this.baseBytes;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                usedBytes += clearPartition(p);
            }
            breaker.addWithoutBreaking(-usedBytes);
        }

        private long clearPartition(int partition) {
            long usedBytes = 0L;
            if (bytes != null && bytes[partition] != null) {
                usedBytes = bytesUsedByArray(Byte.BYTES, bytes[partition].length);
                bytes[partition] = null;
            }
            if (ints != null && ints[partition] != null) {
                usedBytes = bytesUsedByIntArray(ints[partition].length);
                ints[partition] = null;
            }
            if (longs != null && longs[partition] != null) {
                usedBytes = bytesUsedByLongArray(longs[partition].length);
                longs[partition] = null;
            }
            return usedBytes;
        }
    }

    final class CountPartitionSplitter implements PartitionSplitter {
        private static final String LABEL = "CountGroupingAggregatorFunction#partition";
        private final CircuitBreaker breaker;
        private final boolean allOnes;
        private CountPartitionedState state;

        CountPartitionSplitter(CircuitBreaker breaker) {
            this.breaker = breaker;
            final int perPartition = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(capacity, NUM_PARTITIONS)), Integer.BYTES);
            int bits = -1;
            if (intPages != null) {
                bits = 0;
                for (int[] page : intPages) {
                    if (page != null) {
                        for (int count : page) {
                            bits |= count;
                        }
                    }
                    if (bits >>> Byte.SIZE > 0) {
                        break;
                    }
                }
            }
            allOnes = bits == 1 && maybeZeros == false;
            if (allOnes == false) {
                final int width = intPages == null ? Long.BYTES : bits >>> Byte.SIZE == 0 ? Byte.BYTES : Integer.BYTES;
                state = new CountPartitionedState(breaker, width, perPartition);
            }
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            if (allOnes) {
                return;
            }
            ensureCapacity(firstId + batchSize);
            if (state.bytes != null) {
                splitBytes(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
            } else if (state.ints != null) {
                splitInts(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
            } else {
                splitLongs(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
            }
        }

        private void splitBytes(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
            final int[][] pages = intPages;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchPartitionCounts[p];
                if (c == 0) {
                    continue;
                }
                final int dst = partitionOffsets[p];
                final byte[] sub = state.bytes[p].length < dst + c ? growBytePartition(p, dst + c) : state.bytes[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < c; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    sub[dst + i] = (byte) pages[id >>> INT_PAGE_SHIFT][id & INT_PAGE_MASK];
                }
            }
        }

        private byte[] growBytePartition(int p, int minLength) {
            final byte[] old = state.bytes[p];
            final int newLength = ArrayUtil.oversize(minLength, Byte.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(CountPartitionedState.bytesUsedByArray(Byte.BYTES, newLength), LABEL);
            state.bytes[p] = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-CountPartitionedState.bytesUsedByArray(Byte.BYTES, old.length));
            return state.bytes[p];
        }

        private void splitInts(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
            final int[][] pages = intPages;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchPartitionCounts[p];
                if (c == 0) {
                    continue;
                }
                final int dst = partitionOffsets[p];
                final int[] sub = state.ints[p].length < dst + c ? growIntPartition(p, dst + c) : state.ints[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < c; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    sub[dst + i] = pages[id >>> INT_PAGE_SHIFT][id & INT_PAGE_MASK];
                }
            }
        }

        private int[] growIntPartition(int p, int minLength) {
            final int[] old = state.ints[p];
            final int newLength = ArrayUtil.oversize(minLength, Integer.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(bytesUsedByIntArray(newLength), LABEL);
            state.ints[p] = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-bytesUsedByIntArray(old.length));
            return state.ints[p];
        }

        private void splitLongs(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
            final long[][] pages = longPages;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchPartitionCounts[p];
                if (c == 0) {
                    continue;
                }
                final int dst = partitionOffsets[p];
                final long[] sub = state.longs[p].length < dst + c ? growLongPartition(p, dst + c) : state.longs[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < c; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    sub[dst + i] = pages[id >>> LONG_PAGE_SHIFT][id & LONG_PAGE_MASK];
                }
            }
        }

        private long[] growLongPartition(int p, int minLength) {
            final long[] old = state.longs[p];
            final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(bytesUsedByLongArray(newLength), LABEL);
            state.longs[p] = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-bytesUsedByLongArray(old.length));
            return state.longs[p];
        }

        @Override
        public PartitionedState finish() {
            if (allOnes) {
                return AllOnes.INSTANCE;
            }
            final CountPartitionedState result = state;
            state = null;
            return result;
        }

        @Override
        public void release(CircuitBreaker breaker) {
            if (state != null) {
                state.releaseAll(breaker);
                state = null;
            }
        }
    }

    @Override
    public PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
        return new CountPartitionSplitter(breaker);
    }

    @Override
    public void combinePartition(PartitionedState source, int partition, boolean appendOnly, int[] dstIds, int length) {
        if (length == 0) {
            return;
        }
        if (source instanceof AllOnes) {
            if (appendOnly && intPages != null) {
                if (allOnesUpTo != -1) {
                    allOnesUpTo = dstIds[0] + length;
                }
                appendOnes(dstIds[0], length);
                return;
            }
            allOnesUpTo = -1;
            for (int i = 0; i < length; i++) {
                accumulateCount(dstIds[i], 1);
            }
            return;
        }
        allOnesUpTo = -1;
        final CountPartitionedState state = (CountPartitionedState) source;
        if (state.bytes != null) {
            final byte[] src = state.bytes[partition];
            for (int i = 0; i < length; i++) {
                accumulateCount(dstIds[i], Byte.toUnsignedInt(src[i]));
            }
        } else if (state.ints != null) {
            final int[] src = state.ints[partition];
            if (appendOnly && intPages != null) {
                appendInts(src, dstIds[0], length);
                return;
            }
            for (int i = 0; i < length; i++) {
                accumulateCount(dstIds[i], src[i]);
            }
        } else {
            final long[] src = state.longs[partition];
            for (int i = 0; i < length; i++) {
                accumulateCount(dstIds[i], src[i]);
            }
        }
    }

    private void appendOnes(int firstId, int length) {
        final int end = firstId + length;
        ensureCapacity(end);
        for (int id = firstId; id < end;) {
            final int indexInPage = id & INT_PAGE_MASK;
            final int n = Math.min(INTS_PER_PAGE - indexInPage, end - id);
            Arrays.fill(intPages[id >>> INT_PAGE_SHIFT], indexInPage, indexInPage + n, 1);
            id += n;
        }
    }

    private void appendInts(int[] src, int firstId, int length) {
        final int end = firstId + length;
        ensureCapacity(end);
        for (int id = firstId, i = 0; id < end;) {
            final int indexInPage = id & INT_PAGE_MASK;
            final int n = Math.min(INTS_PER_PAGE - indexInPage, end - id);
            System.arraycopy(src, i, intPages[id >>> INT_PAGE_SHIFT], indexInPage, n);
            id += n;
            i += n;
        }
    }

    @Override
    public void maybeEnsureCapacity(int size) {
        ensureCapacity(size);
    }

    private void ensureCapacity(int size) {
        if (size <= capacity) {
            return;
        }
        if (intPages != null) {
            growIntCounts(Math.max(0, size - 1));
        } else {
            growLongCounts(Math.max(0, size - 1));
        }
        assert capacity >= size : capacity + " < " + size;
    }
}
