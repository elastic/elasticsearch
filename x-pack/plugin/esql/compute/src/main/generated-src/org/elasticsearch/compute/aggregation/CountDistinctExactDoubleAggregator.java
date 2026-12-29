/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

// begin generated imports
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BytesRefHashTable;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.common.util.DoubleArray;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.HashImplFactory;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
// end generated imports

/**
 * Counts exact distinct field values for double in a single pass without
 * materializing per-group multivalue blocks on final evaluation.
 * This class is generated. Edit {@code X-CountDistinctExactAggregator.java.st} instead
 * of this file.
 */
@Aggregator({ @IntermediateState(name = "values", type = "DOUBLE_BLOCK") })
@GroupingAggregator(supportsPartitioning = true)
class CountDistinctExactDoubleAggregator {
    public static SingleState initSingle(DriverContext driverContext) {
        return new SingleState(driverContext.blockFactory());
    }

    public static void combine(SingleState state, double v) {
        state.values.add(Double.doubleToLongBits(v));
    }

    public static void combineIntermediate(SingleState state, DoubleBlock values) {
        int start = values.getFirstValueIndex(0);
        int end = start + values.getValueCount(0);
        for (int i = start; i < end; i++) {
            combine(state, values.getDouble(i));
        }
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        return driverContext.blockFactory().newConstantLongBlockWith(state.values.size(), 1);
    }

    public static GroupingState initGrouping(DriverContext driverContext) {
        return new GroupingState(driverContext);
    }

    public static void combine(GroupingState state, int groupId, double v) {
        state.addValue(groupId, v);
    }

    public static void combineIntermediate(GroupingState state, int groupId, DoubleBlock values, int valuesPosition) {
        int start = values.getFirstValueIndex(valuesPosition);
        int end = start + values.getValueCount(valuesPosition);
        for (int i = start; i < end; i++) {
            state.addValue(groupId, values.getDouble(i));
        }
    }

    public static GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateIntermediate(
        GroupingState state,
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return state.prepareForEmitting(ctx.blockFactory(), selected);
    }

    public static Block evaluateFinal(GroupingState state, IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        int positionCount = selected.getPositionCount();
        long countsSize = state.counts.size();
        try (LongBlock.Builder builder = ctx.blockFactory().newLongBlockBuilder(positionCount)) {
            for (int s = 0; s < positionCount; s++) {
                int group = selected.getInt(s);
                builder.appendLong(group >= countsSize ? 0L : state.counts.get(group));
            }
            return builder.build();
        }
    }

    public static long estimatedStateBytesForPartitioning(GroupingState state) {
        return state.estimatedStateBytesForPartitioning();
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
        ValuesPartitionedState.LongState partitioned = (ValuesPartitionedState.LongState) source;
        int[] offsets = partitioned.offsets[partition];
        long[] vals = partitioned.values[partition];
        if (offsets == null || vals == null) {
            return;
        }
        for (int i = 0; i < length; i++) {
            int start = offsets[i];
            int end = offsets[i + 1];
            if (start == end) {
                continue;
            }
            int dstId = dstIds[i];
            for (int v = start; v < end; v++) {
                state.addValue(dstId, Double.longBitsToDouble(vals[v]));
            }
        }
    }

    public static class SingleState implements AggregatorState {
        private final LongHashTable values;

        private SingleState(BlockFactory blockFactory) {
            this.values = HashImplFactory.newLongHash(blockFactory);
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = toBlock(driverContext.blockFactory());
        }

        Block toBlock(BlockFactory blockFactory) {
            if (values.size() == 0) {
                return blockFactory.newConstantNullBlock(1);
            }
            if (values.size() == 1) {
                return blockFactory.newConstantDoubleBlockWith(Double.longBitsToDouble(values.get(0)), 1);
            }
            try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder((int) values.size())) {
                builder.beginPositionEntry();
                for (int id = 0; id < values.size(); id++) {
                    builder.appendDouble(Double.longBitsToDouble(values.get(id)));
                }
                builder.endPositionEntry();
                return builder.build();
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(values);
        }
    }

    /**
     * State for a grouped {@code COUNT_DISTINCT_EXACT} aggregation.
     * The first value per group is stored in {@code firstValues}, subsequent
     * distinct values are deduplicated in {@code nextValues}, and the exact
     * per-group distinct count is maintained in {@code counts} (0 indicates
     * an unseen group).
     */
    public static class GroupingState implements GroupingAggregatorState {
        private final BlockFactory blockFactory;
        private DoubleArray firstValues;
        private LongArray counts;
        private final ValuesNextLongLong nextValues;
        private int maxGroupId = -1;

        private GroupingState(DriverContext driverContext) {
            this.blockFactory = driverContext.blockFactory();
            boolean success = false;
            try {
                this.firstValues = blockFactory.bigArrays().newDoubleArray(1, false);
                this.counts = blockFactory.bigArrays().newLongArray(1, true);
                this.nextValues = new ValuesNextLongLong(blockFactory);
                success = true;
            } finally {
                if (success == false) {
                    this.close();
                }
            }
        }

        void addValue(int groupId, double v) {
            if (groupId >= counts.size()) {
                long newSize = groupId + 1L;
                if (newSize > firstValues.size()) {
                    firstValues = blockFactory.bigArrays().grow(firstValues, newSize);
                }
                counts = blockFactory.bigArrays().grow(counts, newSize);
                firstValues.set(groupId, v);
                counts.set(groupId, 1L);
                if (groupId > maxGroupId) {
                    maxGroupId = groupId;
                }
            } else {
                long count = counts.get(groupId);
                if (count == 0L) {
                    if (groupId >= firstValues.size()) {
                        firstValues = blockFactory.bigArrays().grow(firstValues, groupId + 1L);
                    }
                    firstValues.set(groupId, v);
                    counts.set(groupId, 1L);
                    if (groupId > maxGroupId) {
                        maxGroupId = groupId;
                    }
                } else if (Double.doubleToLongBits(firstValues.get(groupId)) != Double.doubleToLongBits(v)) {
                    if (nextValues.add(groupId, v)) {
                        counts.set(groupId, count + 1L);
                    }
                }
            }
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // counts[groupId] == 0 tracks unseen groups without a separate bitset
        }

        GroupingAggregatorFunction.PreparedForEvaluation prepareForEmitting(BlockFactory blockFactory, IntVector selected) {
            return new PreparedForEmitting(selected, blockFactory);
        }

        private class PreparedForEmitting implements GroupingAggregatorFunction.PreparedForEvaluation {
            private final BlockFactory blockFactory;
            private final ValuesNextPreparedForEmitting next;

            PreparedForEmitting(IntVector selected, BlockFactory blockFactory) {
                this.blockFactory = blockFactory;
                this.next = nextValues.prepareForEmitting(blockFactory, selected);
            }

            @Override
            public void evaluate(Block[] blocks, int offset, IntVector selectedInPage) {
                blocks[offset] = buildOutputBlock(blockFactory, selectedInPage, next);
            }

            @Override
            public void close() {
                next.close();
            }
        }

        Block buildOutputBlock(BlockFactory blockFactory, IntVector selected, ValuesNextPreparedForEmitting next) {
            long countsSize = counts.size();
            try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(selected.getPositionCount())) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    int group = selected.getInt(s);
                    if (group >= countsSize || counts.get(group) == 0L) {
                        builder.appendNull();
                        continue;
                    }
                    double firstValue = firstValues.get(group);
                    final int nextValuesStart = next.nextValuesStart(group);
                    final int nextValuesEnd = next.nextValuesEnd(group);
                    if (nextValuesEnd == nextValuesStart) {
                        builder.appendDouble(firstValue);
                    } else {
                        builder.beginPositionEntry();
                        builder.appendDouble(firstValue);
                        for (int i = nextValuesStart; i < nextValuesEnd; i++) {
                            builder.appendDouble(nextValues.getDouble(next, i));
                        }
                        builder.endPositionEntry();
                    }
                }
                return builder.build();
            }
        }

        void ensureCapacity(int size) {
            if (size > firstValues.size()) {
                firstValues = blockFactory.bigArrays().grow(firstValues, size);
            }
            if (size > counts.size()) {
                counts = blockFactory.bigArrays().grow(counts, size);
            }
        }

        long estimatedStateBytesForPartitioning() {
            long total = firstValues != null ? firstValues.ramBytesUsed() : 0L;
            if (counts != null) {
                total += counts.ramBytesUsed();
            }
            if (nextValues != null) {
                total += nextValues.ramBytesUsed();
            }
            return total;
        }

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            return ValuesPartitionedState.newLongSplitter(
                breaker,
                nextValues,
                maxGroupId,
                g -> g < counts.size() && counts.get(g) > 0L,
                g -> Double.doubleToLongBits(firstValues.get(g))
            );
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(firstValues, counts, nextValues);
        }
    }
}
