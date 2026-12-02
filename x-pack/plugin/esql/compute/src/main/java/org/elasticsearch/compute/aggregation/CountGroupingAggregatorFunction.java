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
import org.elasticsearch.compute.data.IntRangeVector;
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

    /**
     * While {@link #onesAllowed} is set, the groups {@code [0, onesEnd)} each have a count of one that is not written to the
     * pages. This is the state of a count whose groups were only ever appended as consecutive ranges, one value each.
     * The first write to the pages materializes these ones and ends this mode.
     */
    private int onesEnd;
    private boolean onesAllowed = true;

    private void beforePageWrite() {
        if (onesAllowed) {
            onesAllowed = false;
            final int end = onesEnd;
            onesEnd = 0;
            if (end > 0) {
                ensureCapacity(end);
                for (int id = 0; id < end;) {
                    final int indexInPage = id & INT_PAGE_MASK;
                    final int n = Math.min(INTS_PER_PAGE - indexInPage, end - id);
                    Arrays.fill(intPages[id >>> INT_PAGE_SHIFT], indexInPage, indexInPage + n, 1);
                    id += n;
                }
            }
        }
    }

    private boolean canExtendOnes(int firstGroupId) {
        return onesAllowed && firstGroupId == onesEnd;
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
                return null;
            }
            Vector valuesVector = valuesBlock.asVector();
            if (valuesVector == null) {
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
        } else if (groups instanceof IntRangeVector range && longPages == null && range.getPositionCount() > 0) {
            if (canExtendOnes(range.startInclusive())) {
                onesEnd += range.getPositionCount();
                return;
            }
            beforePageWrite();
            // consecutive group ids: one pass over the pages of the counts
            int groupId = range.startInclusive();
            final int end = groupId + range.getPositionCount();
            if (end - 1 >= capacity) {
                growIntCounts(end - 1);
            }
            while (groupId < end) {
                final int[] page = intPages[groupId >>> INT_PAGE_SHIFT];
                final int index = groupId & INT_PAGE_MASK;
                final int n = Math.min(end - groupId, page.length - index);
                for (int i = 0; i < n; i++) {
                    if (page[index + i] == Integer.MAX_VALUE) {
                        // about to overflow the int counts: finish with the generic path, which migrates to longs
                        for (int g = groupId + i; g < end; g++) {
                            accumulateCount(g, 1);
                        }
                        return;
                    }
                    page[index + i]++;
                }
                groupId += n;
            }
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
        beforePageWrite();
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
            if (onesEnd > 0) {
                final int onesEnd = this.onesEnd;
                for (int i = 0; i < positionCount; i++) {
                    builder.appendLong(selectedInPage.getInt(i) < onesEnd ? 1L : 0L);
                }
            } else if (pages != null) {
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
    public IntVector selectTopN(IntVector selected, int limit, boolean asc) {
        int positionCount = selected.getPositionCount();
        if (positionCount <= limit) {
            selected.incRef();
            return selected;
        }
        if (onesEnd > 0) {
            if (selected instanceof IntRangeVector range
                && range.startInclusive() == 0
                && range.startInclusive() + positionCount <= onesEnd) {
                // every group has a count of one: any of them are the top groups
                return driverContext.blockFactory().newIntRangeVector(0, limit);
            }
            beforePageWrite();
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
            if (pages != null) {
                final int capacity = this.capacity;
                // Once the queue is full, a group can only enter it by beating the current worst entry,
                // so most groups are rejected with one comparison and without touching the queue.
                boolean full = false;
                long worst = 0;
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selected.getInt(i);
                    final long count = groupId < capacity ? pages[groupId >>> INT_PAGE_SHIFT][groupId & INT_PAGE_MASK] : 0L;
                    if (full && (asc ? count >= worst : count <= worst)) {
                        continue;
                    }
                    pq.insertWithOverflow(new GroupIdAndCount(groupId, count));
                    if (pq.size() == limit) {
                        full = true;
                        worst = pq.top().count;
                    }
                }
            } else {
                final long[][] longs = longPages;
                final int capacity = this.capacity;
                for (int i = 0; i < positionCount; i++) {
                    final int groupId = selected.getInt(i);
                    final long count = groupId < capacity ? longs[groupId >>> LONG_PAGE_SHIFT][groupId & LONG_PAGE_MASK] : 0L;
                    pq.insertWithOverflow(new GroupIdAndCount(groupId, count));
                }
            }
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

    static long bytesUsedByByteArray(int arrayLength) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + arrayLength);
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

    abstract static class CountPartitionedState implements PartitionedState {
        static final String LABEL = "CountGroupingAggregatorFunction#partition";

        private final long baseBytes;

        CountPartitionedState(CircuitBreaker breaker, long bytesPerPartition) {
            this.baseBytes = RamUsageEstimator.shallowSizeOfInstance(getClass()) + bytesUsedByPagesArray(NUM_PARTITIONS);
            breaker.addEstimateBytesAndMaybeBreak(baseBytes + NUM_PARTITIONS * bytesPerPartition, "CountPartitionedState");
        }

        @Override
        public final boolean hasAllValues(int partition) {
            // count is never null
            return true;
        }

        @Override
        public final void releasePartition(CircuitBreaker breaker, int partition) {
            breaker.addWithoutBreaking(-clearPartition(partition));
        }

        @Override
        public final void releaseAll(CircuitBreaker breaker) {
            long usedBytes = baseBytes;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                usedBytes += clearPartition(p);
            }
            breaker.addWithoutBreaking(-usedBytes);
        }

        abstract long clearPartition(int partition);

        abstract void split(
            CountGroupingAggregatorFunction source,
            CircuitBreaker breaker,
            int firstId,
            short[] shiftedIds,
            int[] batchPartitionCounts,
            int[] partitionOffsets
        );

        abstract void combine(CountGroupingAggregatorFunction dst, int partition, boolean appendOnly, int[] dstIds, int length);
    }

    /** Every group has a count of one, so there is nothing to store. */
    static final class AllOnes extends CountPartitionedState {
        AllOnes(CircuitBreaker breaker) {
            super(breaker, 0);
        }

        @Override
        long clearPartition(int partition) {
            return 0;
        }

        @Override
        void split(
            CountGroupingAggregatorFunction source,
            CircuitBreaker breaker,
            int firstId,
            short[] shiftedIds,
            int[] batchPartitionCounts,
            int[] partitionOffsets
        ) {}

        @Override
        void combine(CountGroupingAggregatorFunction dst, int partition, boolean appendOnly, int[] dstIds, int length) {
            if (appendOnly && dst.canExtendOnes(dstIds[0])) {
                dst.onesEnd += length;
                return;
            }
            for (int i = 0; i < length; i++) {
                dst.accumulateCount(dstIds[i], 1);
            }
        }
    }

    static final class ByteCounts extends CountPartitionedState {
        private final byte[][] counts;

        ByteCounts(CircuitBreaker breaker, int partitionSize) {
            super(breaker, bytesUsedByByteArray(partitionSize));
            this.counts = new byte[NUM_PARTITIONS][partitionSize];
        }

        @Override
        long clearPartition(int partition) {
            final byte[] sub = counts[partition];
            if (sub == null) {
                return 0;
            }
            counts[partition] = null;
            return bytesUsedByByteArray(sub.length);
        }

        @Override
        void split(
            CountGroupingAggregatorFunction source,
            CircuitBreaker breaker,
            int firstId,
            short[] shiftedIds,
            int[] batchPartitionCounts,
            int[] partitionOffsets
        ) {
            final int[][] pages = source.intPages;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchPartitionCounts[p];
                if (c == 0) {
                    continue;
                }
                final int dst = partitionOffsets[p];
                final byte[] sub = counts[p].length < dst + c ? grow(breaker, p, dst + c) : counts[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < c; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    final int count = pages[id >>> INT_PAGE_SHIFT][id & INT_PAGE_MASK];
                    assert count >>> Byte.SIZE == 0 : "count [" + count + "] doesn't fit in an unsigned byte";
                    sub[dst + i] = (byte) count;
                }
            }
        }

        private static boolean allOnes(byte[] src, int length) {
            int diff = 0;
            for (int i = 0; i < length; i++) {
                diff |= src[i] ^ 1;
            }
            return diff == 0;
        }

        /** Marks the values already split into each partition as ones. */
        void fillOnes(CircuitBreaker breaker, int[] partitionOffsets) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int n = partitionOffsets[p];
                final byte[] sub = counts[p].length < n ? grow(breaker, p, n) : counts[p];
                Arrays.fill(sub, 0, n, (byte) 1);
            }
        }

        private byte[] grow(CircuitBreaker breaker, int p, int minLength) {
            final byte[] old = counts[p];
            final int newLength = ArrayUtil.oversize(minLength, Byte.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(bytesUsedByByteArray(newLength), LABEL);
            counts[p] = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-bytesUsedByByteArray(old.length));
            return counts[p];
        }

        @Override
        void combine(CountGroupingAggregatorFunction dst, int partition, boolean appendOnly, int[] dstIds, int length) {
            final byte[] src = counts[partition];
            if (appendOnly && dst.canExtendOnes(dstIds[0]) && allOnes(src, length)) {
                dst.onesEnd += length;
                return;
            }
            if (appendOnly && dst.intPages != null) {
                dst.appendBytes(src, dstIds[0], length);
                return;
            }
            for (int i = 0; i < length; i++) {
                dst.accumulateCount(dstIds[i], Byte.toUnsignedInt(src[i]));
            }
        }
    }

    static final class IntCounts extends CountPartitionedState {
        private final int[][] counts;

        IntCounts(CircuitBreaker breaker, int partitionSize) {
            super(breaker, bytesUsedByIntArray(partitionSize));
            this.counts = new int[NUM_PARTITIONS][partitionSize];
        }

        @Override
        long clearPartition(int partition) {
            final int[] sub = counts[partition];
            if (sub == null) {
                return 0;
            }
            counts[partition] = null;
            return bytesUsedByIntArray(sub.length);
        }

        @Override
        void split(
            CountGroupingAggregatorFunction source,
            CircuitBreaker breaker,
            int firstId,
            short[] shiftedIds,
            int[] batchPartitionCounts,
            int[] partitionOffsets
        ) {
            final int[][] pages = source.intPages;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchPartitionCounts[p];
                if (c == 0) {
                    continue;
                }
                final int dst = partitionOffsets[p];
                final int[] sub = counts[p].length < dst + c ? grow(breaker, p, dst + c) : counts[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < c; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    sub[dst + i] = pages[id >>> INT_PAGE_SHIFT][id & INT_PAGE_MASK];
                }
            }
        }

        private int[] grow(CircuitBreaker breaker, int p, int minLength) {
            final int[] old = counts[p];
            final int newLength = ArrayUtil.oversize(minLength, Integer.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(bytesUsedByIntArray(newLength), LABEL);
            counts[p] = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-bytesUsedByIntArray(old.length));
            return counts[p];
        }

        @Override
        void combine(CountGroupingAggregatorFunction dst, int partition, boolean appendOnly, int[] dstIds, int length) {
            final int[] src = counts[partition];
            if (appendOnly && dst.intPages != null) {
                dst.appendInts(src, dstIds[0], length);
                return;
            }
            for (int i = 0; i < length; i++) {
                dst.accumulateCount(dstIds[i], src[i]);
            }
        }
    }

    static final class LongCounts extends CountPartitionedState {
        private final long[][] counts;

        LongCounts(CircuitBreaker breaker, int partitionSize) {
            super(breaker, bytesUsedByLongArray(partitionSize));
            this.counts = new long[NUM_PARTITIONS][partitionSize];
        }

        @Override
        long clearPartition(int partition) {
            final long[] sub = counts[partition];
            if (sub == null) {
                return 0;
            }
            counts[partition] = null;
            return bytesUsedByLongArray(sub.length);
        }

        @Override
        void split(
            CountGroupingAggregatorFunction source,
            CircuitBreaker breaker,
            int firstId,
            short[] shiftedIds,
            int[] batchPartitionCounts,
            int[] partitionOffsets
        ) {
            final long[][] pages = source.longPages;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int c = batchPartitionCounts[p];
                if (c == 0) {
                    continue;
                }
                final int dst = partitionOffsets[p];
                final long[] sub = counts[p].length < dst + c ? grow(breaker, p, dst + c) : counts[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < c; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    sub[dst + i] = pages[id >>> LONG_PAGE_SHIFT][id & LONG_PAGE_MASK];
                }
            }
        }

        private long[] grow(CircuitBreaker breaker, int p, int minLength) {
            final long[] old = counts[p];
            final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(bytesUsedByLongArray(newLength), LABEL);
            counts[p] = Arrays.copyOf(old, newLength);
            breaker.addWithoutBreaking(-bytesUsedByLongArray(old.length));
            return counts[p];
        }

        @Override
        void combine(CountGroupingAggregatorFunction dst, int partition, boolean appendOnly, int[] dstIds, int length) {
            final long[] src = counts[partition];
            for (int i = 0; i < length; i++) {
                dst.accumulateCount(dstIds[i], src[i]);
            }
        }
    }

    private boolean countsFitInBytes() {
        final int[][] pages = intPages;
        final int numPages = Math.ceilDiv(capacity, INTS_PER_PAGE);
        int bits = 0;
        for (int p = 0; p < numPages; p++) {
            for (int count : pages[p]) {
                bits |= count;
            }
        }
        return bits >>> Byte.SIZE == 0;
    }

    final class CountPartitionSplitter implements PartitionSplitter {
        private final CircuitBreaker breaker;
        private CountPartitionedState state;

        CountPartitionSplitter(CircuitBreaker breaker) {
            this.breaker = breaker;
            final int perPartition = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(capacity, NUM_PARTITIONS)), Integer.BYTES);
            if (onesEnd > 0) {
                state = new AllOnes(breaker);
            } else if (intPages == null) {
                state = new LongCounts(breaker, perPartition);
            } else if (countsFitInBytes()) {
                state = new ByteCounts(breaker, perPartition);
            } else {
                state = new IntCounts(breaker, perPartition);
            }
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            if (state instanceof AllOnes) {
                if (firstId + batchSize <= onesEnd) {
                    return;
                }
                // some groups were never counted: fall back to stored counts, marking what was split so far as ones
                final CountPartitionedState allOnes = state;
                state = null;
                allOnes.releaseAll(breaker);
                final ByteCounts bytes = new ByteCounts(breaker, 1);
                state = bytes;
                bytes.fillOnes(breaker, partitionOffsets);
                beforePageWrite();
            }
            ensureCapacity(firstId + batchSize);
            state.split(CountGroupingAggregatorFunction.this, breaker, firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
        }

        @Override
        public CountPartitionedState finish() {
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
        ((CountPartitionedState) source).combine(this, partition, appendOnly, dstIds, length);
    }

    private void appendBytes(byte[] src, int firstId, int length) {
        beforePageWrite();
        final int end = firstId + length;
        ensureCapacity(end);
        for (int id = firstId, i = 0; id < end;) {
            final int indexInPage = id & INT_PAGE_MASK;
            final int n = Math.min(INTS_PER_PAGE - indexInPage, end - id);
            final int[] page = intPages[id >>> INT_PAGE_SHIFT];
            for (int j = 0; j < n; j++) {
                page[indexInPage + j] = Byte.toUnsignedInt(src[i + j]);
            }
            id += n;
            i += n;
        }
    }

    private void appendInts(int[] src, int firstId, int length) {
        beforePageWrite();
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
        if (onesAllowed) {
            // nothing is written to the pages while every group has a count of one
            return;
        }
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
