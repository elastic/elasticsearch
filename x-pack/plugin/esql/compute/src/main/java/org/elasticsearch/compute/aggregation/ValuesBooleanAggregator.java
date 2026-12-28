/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * Aggregates field values for booleans.
 */
@Aggregator({ @IntermediateState(name = "values", type = "BOOLEAN_BLOCK") })
@GroupingAggregator(supportsPartitioning = true)
class ValuesBooleanAggregator {
    public static SingleState initSingle() {
        return new SingleState();
    }

    public static void combine(SingleState state, boolean v) {
        if (v) {
            state.seenTrue = true;
        } else {
            state.seenFalse = true;
        }
    }

    public static void combineIntermediate(SingleState state, BooleanBlock values) {
        int start = values.getFirstValueIndex(0);
        int end = start + values.getValueCount(0);
        for (int i = start; i < end; i++) {
            combine(state, values.getBoolean(i));
        }
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        return state.toBlock(driverContext.blockFactory());
    }

    public static GroupingState initGrouping(BigArrays bigArrays) {
        return new GroupingState(bigArrays);
    }

    public static void combine(GroupingState state, int groupId, boolean v) {
        long index = ((long) groupId) << 1 | (v ? 1 : 0);
        state.values.set(index);
    }

    public static void combineIntermediate(GroupingState state, int groupId, BooleanBlock values, int valuesPosition) {
        int start = values.getFirstValueIndex(valuesPosition);
        int end = start + values.getValueCount(valuesPosition);
        for (int i = start; i < end; i++) {
            combine(state, groupId, values.getBoolean(i));
        }
    }

    public static Block evaluateFinal(GroupingState state, IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return state.toBlock(ctx.blockFactory(), selected);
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
        PartitionedBooleanState partitioned = (PartitionedBooleanState) source;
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
            if ((mask & 1) != 0) {
                state.values.set(index);
            }
            if ((mask & 2) != 0) {
                state.values.set(index | 1);
            }
        }
    }

    public static class SingleState implements AggregatorState {
        private boolean seenFalse;
        private boolean seenTrue;

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = toBlock(driverContext.blockFactory());
        }

        Block toBlock(BlockFactory blockFactory) {
            if (seenFalse == false && seenTrue == false) {
                return blockFactory.newConstantNullBlock(1);
            }
            try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(2)) {
                builder.beginPositionEntry();
                if (seenFalse) {
                    builder.appendBoolean(false);
                }
                if (seenTrue) {
                    builder.appendBoolean(true);
                }
                builder.endPositionEntry();
                return builder.build();
            }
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
            if (values.size() == 0) {
                return blockFactory.newConstantNullBlock(selected.getPositionCount());
            }
            try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(selected.getPositionCount())) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    int selectedGroup = selected.getInt(s);
                    long index = ((long) selectedGroup) << 1;
                    boolean seenFalse = values.get(index);
                    boolean seenTrue = values.get(index | 1);
                    if (seenFalse) {
                        if (seenTrue) {
                            builder.beginPositionEntry();
                            builder.appendBoolean(false);
                            builder.appendBoolean(true);
                            builder.endPositionEntry();
                        } else {
                            builder.appendBoolean(false);
                        }
                    } else {
                        if (seenTrue) {
                            builder.appendBoolean(true);
                        } else {
                            builder.appendNull();
                        }
                    }
                }
                return builder.build();
            }
        }

        void ensureCapacity(int size) {
            // BitArray grows on demand in set()
        }

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            PartitionedBooleanState state = new PartitionedBooleanState(breaker);
            return new GroupingAggregatorFunction.PartitionSplitter() {
                private PartitionedBooleanState out = state;

                @Override
                public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
                    long bitSize = values.size();
                    for (int p = 0; p < NUM_PARTITIONS; p++) {
                        int count = batchPartitionCounts[p];
                        if (count == 0) {
                            continue;
                        }
                        int keyBase = partitionOffsets[p];
                        out.ensureCapacity(breaker, p, keyBase + count);
                        byte[] dst = out.bits[p];
                        int base = p * PARTITION_WRITE_BATCH;
                        for (int i = 0; i < count; i++) {
                            int groupId = firstId + shiftedIds[base + i];
                            long idx = ((long) groupId) << 1;
                            byte mask = 0;
                            if (idx < bitSize && values.get(idx)) {
                                mask |= 1;
                            }
                            if ((idx | 1) < bitSize && values.get(idx | 1)) {
                                mask |= 2;
                            }
                            if (mask == 0) {
                                out.hasEmpty[p] = true;
                            }
                            dst[keyBase + i] = mask;
                        }
                    }
                }

                @Override
                public GroupingAggregatorFunction.PartitionedState finish() {
                    PartitionedBooleanState result = out;
                    out = null;
                    return result;
                }

                @Override
                public void release(CircuitBreaker b) {
                    if (out != null) {
                        out.releaseAll(b);
                        out = null;
                    }
                }
            };
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // we don't need to track which values have been seen because we don't do anything special for groups without values
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(values);
        }
    }

    private static final class PartitionedBooleanState implements GroupingAggregatorFunction.PartitionedState {
        private static final long BASE_RAM = RamUsageEstimator.shallowSizeOfInstance(PartitionedBooleanState.class);

        final byte[][] bits;
        final boolean[] hasEmpty;
        private long baseBytes;

        PartitionedBooleanState(CircuitBreaker breaker) {
            long bytes = BASE_RAM + ValuesPartitionedState.bytesUsedByRefArray(NUM_PARTITIONS) + ValuesPartitionedState
                .bytesUsedByBooleanArray(NUM_PARTITIONS);
            breaker.addEstimateBytesAndMaybeBreak(bytes, ValuesPartitionedState.LABEL);
            try {
                this.bits = new byte[NUM_PARTITIONS][];
                this.hasEmpty = new boolean[NUM_PARTITIONS];
            } catch (Throwable t) {
                breaker.addWithoutBreaking(-bytes, ValuesPartitionedState.LABEL);
                throw t;
            }
            this.baseBytes = bytes;
        }

        void ensureCapacity(CircuitBreaker breaker, int p, int minCount) {
            byte[] current = bits[p];
            if (current != null && current.length >= minCount) {
                return;
            }
            bits[p] = ValuesPartitionedState.growByteArray(breaker, current, minCount);
        }

        @Override
        public boolean hasAllValues(int partition) {
            return hasEmpty[partition] == false;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            if (bits[partition] != null) {
                breaker.addWithoutBreaking(
                    -ValuesPartitionedState.bytesUsedByByteArray(bits[partition].length),
                    ValuesPartitionedState.LABEL
                );
                bits[partition] = null;
            }
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long released = baseBytes;
            baseBytes = 0;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                if (bits[p] != null) {
                    released += ValuesPartitionedState.bytesUsedByByteArray(bits[p].length);
                    bits[p] = null;
                }
            }
            if (released != 0) {
                breaker.addWithoutBreaking(-released, ValuesPartitionedState.LABEL);
            }
        }
    }
}
