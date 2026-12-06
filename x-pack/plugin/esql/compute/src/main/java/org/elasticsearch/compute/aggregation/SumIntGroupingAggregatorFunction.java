/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * Sums ints per group into longs. Hand-written because int input with a long state allows two shortcuts the
 * generated code can't express: a run of one group is summed in a {@code long} and added once, and partitions
 * are stored as ints when every sum fits.
 */
public final class SumIntGroupingAggregatorFunction implements GroupingAggregatorFunction {
    private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
        new IntermediateStateDesc("sum", ElementType.LONG),
        new IntermediateStateDesc("seen", ElementType.BOOLEAN)
    );

    private final LongArrayState state;
    private final List<Integer> channels;
    private final DriverContext driverContext;

    SumIntGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext) {
        this.channels = channels;
        this.state = new LongArrayState(driverContext.bigArrays(), driverContext.breaker(), 0);
        this.driverContext = driverContext;
    }

    public static List<IntermediateStateDesc> intermediateStateDesc() {
        return INTERMEDIATE_STATE_DESC;
    }

    @Override
    public int intermediateBlockCount() {
        return INTERMEDIATE_STATE_DESC.size();
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        IntBlock vBlock = page.getBlock(channels.get(0));
        if (vBlock.areAllValuesNull()) {
            state.enableGroupIdTracking(seenGroupIds);
            return null;
        }
        IntVector vVector = vBlock.asVector();
        if (vVector == null) {
            if (vBlock.mayHaveNulls()) {
                state.enableGroupIdTracking(seenGroupIds);
            }
            return new AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    addRawInput(positionOffset, groupIds, vBlock);
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    addRawInput(positionOffset, groupIds, vBlock);
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    addRawInput(positionOffset, groupIds, vBlock);
                }

                @Override
                public void close() {}
            };
        }
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                addRawInput(positionOffset, groupIds, vVector);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                addRawInput(positionOffset, groupIds, vVector);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                addRawInput(positionOffset, groupIds, vVector);
            }

            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    // the ints of one page can't overflow a long
                    long sum = 0;
                    for (int p = positionOffset + runs.start(run), end = positionOffset + runs.end(run); p < end; p++) {
                        sum += vVector.getInt(p);
                    }
                    state.addExact(runs.groupId(run), sum);
                }
            }

            @Override
            public void appendRange(int positionOffset, IntVector groupIds) {
                if (groupIds.getPositionCount() > 0) {
                    final int firstId = groupIds.getInt(0);
                    state.appendInts(vVector, positionOffset, firstId, firstId + groupIds.getPositionCount());
                }
            }

            @Override
            public void close() {}
        };
    }

    private void addRawInput(int positionOffset, IntArrayBlock groups, IntBlock vBlock) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int valuesPosition = groupPosition + positionOffset;
            if (vBlock.isNull(valuesPosition)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                int vStart = vBlock.getFirstValueIndex(valuesPosition);
                int vEnd = vStart + vBlock.getValueCount(valuesPosition);
                for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
                    state.addExact(groupId, vBlock.getInt(vOffset));
                }
            }
        }
    }

    private void addRawInput(int positionOffset, IntArrayBlock groups, IntVector vVector) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int valuesPosition = groupPosition + positionOffset;
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                state.addExact(groups.getInt(g), vVector.getInt(valuesPosition));
            }
        }
    }

    private void addRawInput(int positionOffset, IntBigArrayBlock groups, IntBlock vBlock) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int valuesPosition = groupPosition + positionOffset;
            if (vBlock.isNull(valuesPosition)) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                int groupId = groups.getInt(g);
                int vStart = vBlock.getFirstValueIndex(valuesPosition);
                int vEnd = vStart + vBlock.getValueCount(valuesPosition);
                for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
                    state.addExact(groupId, vBlock.getInt(vOffset));
                }
            }
        }
    }

    private void addRawInput(int positionOffset, IntBigArrayBlock groups, IntVector vVector) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int valuesPosition = groupPosition + positionOffset;
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                state.addExact(groups.getInt(g), vVector.getInt(valuesPosition));
            }
        }
    }

    private void addRawInput(int positionOffset, IntVector groups, IntBlock vBlock) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            int valuesPosition = groupPosition + positionOffset;
            if (vBlock.isNull(valuesPosition)) {
                continue;
            }
            int groupId = groups.getInt(groupPosition);
            int vStart = vBlock.getFirstValueIndex(valuesPosition);
            int vEnd = vStart + vBlock.getValueCount(valuesPosition);
            for (int vOffset = vStart; vOffset < vEnd; vOffset++) {
                state.addExact(groupId, vBlock.getInt(vOffset));
            }
        }
    }

    private void addRawInput(int positionOffset, IntVector groups, IntVector vVector) {
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            state.addExact(groups.getInt(groupPosition), vVector.getInt(groupPosition + positionOffset));
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        LongVector sum = sumVector(page);
        BooleanVector seen = seenVector(page);
        if (sum == null || seen == null) {
            return;
        }
        assert sum.getPositionCount() == seen.getPositionCount();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int valuesPosition = groupPosition + positionOffset;
            if (seen.getBoolean(valuesPosition) == false) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                state.addExact(groups.getInt(g), sum.getLong(valuesPosition));
            }
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        LongVector sum = sumVector(page);
        BooleanVector seen = seenVector(page);
        if (sum == null || seen == null) {
            return;
        }
        assert sum.getPositionCount() == seen.getPositionCount();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int valuesPosition = groupPosition + positionOffset;
            if (seen.getBoolean(valuesPosition) == false) {
                continue;
            }
            int groupStart = groups.getFirstValueIndex(groupPosition);
            int groupEnd = groupStart + groups.getValueCount(groupPosition);
            for (int g = groupStart; g < groupEnd; g++) {
                state.addExact(groups.getInt(g), sum.getLong(valuesPosition));
            }
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        LongVector sum = sumVector(page);
        BooleanVector seen = seenVector(page);
        if (sum == null || seen == null) {
            return;
        }
        assert sum.getPositionCount() == seen.getPositionCount();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            int valuesPosition = groupPosition + positionOffset;
            if (seen.getBoolean(valuesPosition)) {
                state.addExact(groups.getInt(groupPosition), sum.getLong(valuesPosition));
            }
        }
    }

    private LongVector sumVector(Page page) {
        Block sum = page.getBlock(channels.get(0));
        return sum.areAllValuesNull() ? null : ((LongBlock) sum).asVector();
    }

    private BooleanVector seenVector(Page page) {
        Block seen = page.getBlock(channels.get(1));
        return seen.areAllValuesNull() ? null : ((BooleanBlock) seen).asVector();
    }

    @Override
    public AddInput prepareProcessIntermediateInputPage(SeenGroupIds seenGroupIds, Page page) {
        BooleanVector seen = ((BooleanBlock) page.getBlock(channels.get(1))).asVector();
        if (seen == null || seen.isConstant() == false || seen.getBoolean(0) == false) {
            state.enableGroupIdTracking(seenGroupIds);
        }
        return new IntermediateAddInput(this, seenGroupIds, page);
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        state.enableGroupIdTracking(seenGroupIds);
    }

    @Override
    public PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return (blocks, offset, selectedInPage) -> state.toIntermediate(blocks, offset, selectedInPage, driverContext);
    }

    @Override
    public PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return (blocks, offset, selectedInPage) -> blocks[offset] = state.toValuesBlock(selectedInPage, driverContext);
    }

    @Override
    public void maybeEnsureCapacity(int size) {
        state.ensureCapacity(size);
    }

    @Override
    public boolean supportPartitioning(AggregatorMode mode) {
        return true;
    }

    @Override
    public PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
        return sumsFitInInts() ? new IntPartitionSplitter(breaker) : state.createPartitioningSplitter(breaker);
    }

    private boolean sumsFitInInts() {
        for (int groupId = 0, capacity = state.capacity(); groupId < capacity; groupId++) {
            final long sum = state.get(groupId);
            if (sum != (int) sum) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void combinePartition(PartitionedState source, int partition, boolean appendOnly, int[] dstIds, int length) {
        if (length == 0) {
            return;
        }
        if (source instanceof IntPartitionedState ints) {
            combineInts(ints.values[partition], ints.seen == null ? null : ints.seen[partition], appendOnly, dstIds, length);
        } else {
            combineLongs(state.partitionValues(source, partition), state.partitionSeen(source, partition), appendOnly, dstIds, length);
        }
    }

    private void combineInts(int[] values, boolean[] seen, boolean appendOnly, int[] dstIds, int length) {
        if (seen == null) {
            if (appendOnly) {
                state.appendPartition(values, dstIds[0], length);
            } else {
                for (int i = 0; i < length; i++) {
                    state.addExact(dstIds[i], values[i]);
                }
            }
            return;
        }
        for (int i = 0; i < length; i++) {
            if (seen[i]) {
                state.addExact(dstIds[i], values[i]);
            }
        }
    }

    private void combineLongs(long[] values, boolean[] seen, boolean appendOnly, int[] dstIds, int length) {
        if (seen == null) {
            if (appendOnly) {
                state.appendPartition(values, dstIds[0], length);
            } else {
                for (int i = 0; i < length; i++) {
                    state.addExact(dstIds[i], values[i]);
                }
            }
            return;
        }
        for (int i = 0; i < length; i++) {
            if (seen[i]) {
                state.addExact(dstIds[i], values[i]);
            }
        }
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[channels=" + channels + "]";
    }

    @Override
    public void close() {
        state.close();
    }

    private static long bytesUsedByPagesArray(int length) {
        return RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * length
        );
    }

    private static long bytesUsedByValuesPage(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Integer.BYTES * length);
    }

    private static long bytesUsedBySeenPage(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    static final class IntPartitionedState implements PartitionedState {
        private static final long BASE_RAM_USAGE = RamUsageEstimator.shallowSizeOf(IntPartitionedState.class);
        private static final String LABEL = "SumIntGroupingAggregatorFunction#partition";

        private final long baseBytes;
        private final int[][] values;
        private final boolean[][] seen;

        private IntPartitionedState(CircuitBreaker breaker, int partitionSize, boolean trackSeen) {
            baseBytes = BASE_RAM_USAGE + bytesUsedByPagesArray(NUM_PARTITIONS) + (trackSeen ? bytesUsedByPagesArray(NUM_PARTITIONS) : 0);
            long pageBytes = bytesUsedByValuesPage(partitionSize) + (trackSeen ? bytesUsedBySeenPage(partitionSize) : 0);
            breaker.addEstimateBytesAndMaybeBreak(baseBytes + NUM_PARTITIONS * pageBytes, LABEL);
            values = new int[NUM_PARTITIONS][partitionSize];
            seen = trackSeen ? new boolean[NUM_PARTITIONS][partitionSize] : null;
        }

        @Override
        public boolean hasAllValues(int partition) {
            return seen == null;
        }

        private void ensureCapacity(CircuitBreaker breaker, int partition, int minSize) {
            final int[] oldValues = values[partition];
            if (oldValues.length >= minSize) {
                return;
            }
            final int newSize = ArrayUtil.oversize(minSize, Integer.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(bytesUsedByValuesPage(newSize), LABEL);
            values[partition] = Arrays.copyOf(oldValues, newSize);
            breaker.addWithoutBreaking(-bytesUsedByValuesPage(oldValues.length));

            if (seen != null) {
                final boolean[] oldSeen = seen[partition];
                breaker.addEstimateBytesAndMaybeBreak(bytesUsedBySeenPage(newSize), LABEL);
                seen[partition] = Arrays.copyOf(oldSeen, newSize);
                breaker.addWithoutBreaking(-bytesUsedBySeenPage(oldSeen.length));
            }
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            long usedBytes = 0;
            if (values[partition] != null) {
                usedBytes += bytesUsedByValuesPage(values[partition].length);
                values[partition] = null;
            }
            if (seen != null && seen[partition] != null) {
                usedBytes += bytesUsedBySeenPage(seen[partition].length);
                seen[partition] = null;
            }
            breaker.addWithoutBreaking(-usedBytes);
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long usedBytes = baseBytes;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                if (values[p] != null) {
                    usedBytes += bytesUsedByValuesPage(values[p].length);
                    values[p] = null;
                }
                if (seen != null && seen[p] != null) {
                    usedBytes += bytesUsedBySeenPage(seen[p].length);
                    seen[p] = null;
                }
            }
            breaker.addWithoutBreaking(-usedBytes);
        }
    }

    /** Copies sums into int partitions; only created once every sum is known to fit. */
    private final class IntPartitionSplitter implements PartitionSplitter {
        private final CircuitBreaker partitionBreaker;
        private IntPartitionedState partitionedState;

        private IntPartitionSplitter(CircuitBreaker partitionBreaker) {
            this.partitionBreaker = partitionBreaker;
            int partitionSize = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(state.capacity(), NUM_PARTITIONS)), Integer.BYTES);
            partitionedState = new IntPartitionedState(partitionBreaker, partitionSize, state.trackingGroupIds());
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            if (partitionedState.seen == null) {
                splitWithAllValues(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
                return;
            }
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final int offset = partitionOffsets[p];
                partitionedState.ensureCapacity(partitionBreaker, p, offset + count);
                final int[] values = partitionedState.values[p];
                final boolean[] seen = partitionedState.seen[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    if (state.hasValue(id)) {
                        values[offset + i] = (int) state.get(id);
                        seen[offset + i] = true;
                    }
                }
            }
        }

        private void splitWithAllValues(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final int offset = partitionOffsets[p];
                partitionedState.ensureCapacity(partitionBreaker, p, offset + count);
                final int[] values = partitionedState.values[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    values[offset + i] = (int) state.get(firstId + shiftedIds[base + i]);
                }
            }
        }

        @Override
        public IntPartitionedState finish() {
            final IntPartitionedState result = partitionedState;
            partitionedState = null;
            return result;
        }

        @Override
        public void release(CircuitBreaker breaker) {
            if (partitionedState != null) {
                partitionedState.releaseAll(breaker);
                partitionedState = null;
            }
        }
    }
}
