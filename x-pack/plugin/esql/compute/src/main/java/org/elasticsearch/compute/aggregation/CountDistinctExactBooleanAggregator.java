/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

/**
 * Counts exact distinct boolean values using 2 bits per group.
 * Intermediate state uses an {@code INT} bitmask ({@code 0b01} = false, {@code 0b10} = true,
 * {@code null} = unseen) instead of {@code BOOLEAN} columns so {@code LocalPropagateEmptyRelation}
 * does not substitute {@code true} on empty shards.
 */
@Aggregator({ @IntermediateState(name = "bits", type = "INT_BLOCK") })
@GroupingAggregator(supportsPartitioning = true)
class CountDistinctExactBooleanAggregator {
    private static final int BIT_FALSE = 0b01;
    private static final int BIT_TRUE = 0b10;

    public static SingleState initSingle() {
        return new SingleState();
    }

    public static void combine(SingleState state, boolean v) {
        state.bits |= v ? BIT_TRUE : BIT_FALSE;
    }

    public static void combineIntermediate(SingleState state, IntBlock bits) {
        int start = bits.getFirstValueIndex(0);
        int end = start + bits.getValueCount(0);
        for (int i = start; i < end; i++) {
            state.bits |= bits.getInt(i) & (BIT_FALSE | BIT_TRUE);
        }
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        long result = ((state.bits & BIT_TRUE) >>> 1) + (state.bits & BIT_FALSE);
        return driverContext.blockFactory().newConstantLongBlockWith(result, 1);
    }

    public static GroupingState initGrouping(BigArrays bigArrays) {
        return new GroupingState(bigArrays);
    }

    public static void combine(GroupingState state, int groupId, boolean v) {
        long index = ((long) groupId) << 1 | (v ? 1 : 0);
        state.values.set(index);
    }

    public static void combineIntermediate(GroupingState state, int groupId, IntBlock bits, int valuesPosition) {
        int start = bits.getFirstValueIndex(valuesPosition);
        int end = start + bits.getValueCount(valuesPosition);
        long index = ((long) groupId) << 1;
        for (int i = start; i < end; i++) {
            int mask = bits.getInt(i);
            if ((mask & BIT_FALSE) != 0) {
                state.values.set(index);
            }
            if ((mask & BIT_TRUE) != 0) {
                state.values.set(index | 1);
            }
        }
    }

    public static Block evaluateFinal(GroupingState state, IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        long bitSize = state.values.size();
        try (LongBlock.Builder builder = ctx.blockFactory().newLongBlockBuilder(selected.getPositionCount())) {
            for (int s = 0; s < selected.getPositionCount(); s++) {
                int group = selected.getInt(s);
                long index = ((long) group) << 1;
                long count = 0L;
                if (index < bitSize && state.values.get(index)) {
                    count++;
                }
                if ((index | 1) < bitSize && state.values.get(index | 1)) {
                    count++;
                }
                builder.appendLong(count);
            }
            return builder.build();
        }
    }

    public static long estimatedStateBytesForPartitioning(GroupingState state) {
        return state.values.ramBytesUsed();
    }

    public static void combinePartition(
        GroupingState state,
        GroupingAggregatorFunction.PartitionedState source,
        int partition,
        boolean appendOnly,
        int[] dstIds,
        int length
    ) {
        if (length == 0) {
            return;
        }
        ValuesBooleanAggregator.PartitionedBooleanState partitioned = (ValuesBooleanAggregator.PartitionedBooleanState) source;
        byte[] bits = partitioned.bits[partition];
        if (bits == null) {
            return;
        }
        for (int i = 0; i < length; i++) {
            byte mask = bits[i];
            if (mask == 0) {
                continue;
            }
            long index = ((long) dstIds[i]) << 1;
            if ((mask & BIT_FALSE) != 0) {
                state.values.set(index);
            }
            if ((mask & BIT_TRUE) != 0) {
                state.values.set(index | 1);
            }
        }
    }

    public static class SingleState implements AggregatorState {
        private int bits;

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = toBlock(driverContext.blockFactory());
        }

        Block toBlock(BlockFactory blockFactory) {
            if (bits == 0) {
                return blockFactory.newConstantNullBlock(1);
            }
            return blockFactory.newConstantIntBlockWith(bits, 1);
        }

        @Override
        public void close() {}
    }

    public static class GroupingState implements GroupingAggregatorState {
        private final BitArray values;

        private GroupingState(BigArrays bigArrays) {
            values = new BitArray(1, bigArrays);
        }

        public void toIntermediate(Block[] blocks, int offset, IntVector selected, DriverContext driverContext) {
            blocks[offset] = toBlock(driverContext.blockFactory(), selected);
        }

        Block toBlock(BlockFactory blockFactory, IntVector selected) {
            long bitSize = values.size();
            if (bitSize == 0) {
                return blockFactory.newConstantNullBlock(selected.getPositionCount());
            }
            try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(selected.getPositionCount())) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    int selectedGroup = selected.getInt(s);
                    long index = ((long) selectedGroup) << 1;
                    int mask = 0;
                    if (index < bitSize && values.get(index)) {
                        mask |= BIT_FALSE;
                    }
                    if ((index | 1) < bitSize && values.get(index | 1)) {
                        mask |= BIT_TRUE;
                    }
                    if (mask == 0) {
                        builder.appendNull();
                    } else {
                        builder.appendInt(mask);
                    }
                }
                return builder.build();
            }
        }

        void ensureCapacity(int size) {
            // BitArray grows on demand in set()
        }

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            return ValuesBooleanAggregator.newBooleanSplitter(breaker, values);
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // unset bits represent unseen groups
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(values);
        }
    }
}
