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
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;

import java.util.Arrays;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

@Aggregator({ @IntermediateState(name = "sum", type = "LONG"), @IntermediateState(name = "count", type = "LONG") })
@GroupingAggregator(supportsPartitioning = true)
class AvgIntAggregator {

    public static SingleState initSingle() {
        return new SingleState();
    }

    public static void combine(SingleState state, int v) {
        state.sum += v;
        state.count++;
    }

    public static void combineIntermediate(SingleState state, long sum, long count) {
        state.sum += sum;
        state.count += count;
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        if (state.count == 0) {
            return driverContext.blockFactory().newConstantNullBlock(1);
        }
        return driverContext.blockFactory().newConstantDoubleBlockWith((double) state.sum / state.count, 1);
    }

    public static GroupingState initGrouping(DriverContext driverContext) {
        return new GroupingState(driverContext.breaker());
    }

    public static void combine(GroupingState state, int groupId, int v) {
        state.add(groupId, v, 1);
    }

    public static void combineIntermediate(GroupingState state, int groupId, long sum, long count) {
        state.add(groupId, sum, count);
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
        state.combinePartition((GroupingState.PartitionedAvg) source, partition, appendOnly, dstIds, length);
    }

    public static Block evaluateFinal(GroupingState state, IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return state.evaluateFinal(selected, ctx.blockFactory());
    }

    static final class SingleState implements AggregatorState {
        long sum;
        long count;

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = driverContext.blockFactory().newConstantLongBlockWith(sum, 1);
            blocks[offset + 1] = driverContext.blockFactory().newConstantLongBlockWith(count, 1);
        }

        @Override
        public void close() {}
    }

    static final class GroupingState implements GroupingAggregatorState {
        private static final String LABEL = "AvgIntAggregator";
        private static final int LONGS_PER_GROUP = 2;
        private static final int GROUPS_PER_PAGE = PageCacheRecycler.PAGE_SIZE_IN_BYTES / (LONGS_PER_GROUP * Long.BYTES);
        private static final int PAGE_SHIFT = Integer.numberOfTrailingZeros(GROUPS_PER_PAGE);
        private static final int PAGE_MASK = GROUPS_PER_PAGE - 1;
        private static final long PAGE_BYTES = arrayBytes(GROUPS_PER_PAGE * LONGS_PER_GROUP, Long.BYTES);
        static final int PACKED_COUNT_BITS = 16;
        private static final long PACKED_COUNT_MASK = (1L << PACKED_COUNT_BITS) - 1;

        private final CircuitBreaker breaker;
        private long[][] pages;
        private int capacity;
        private long usedBytes;

        GroupingState(CircuitBreaker breaker) {
            this.breaker = breaker;
            reserve(arrayBytes(0, RamUsageEstimator.NUM_BYTES_OBJECT_REF));
            this.pages = new long[0][];
        }

        void add(int groupId, long sum, long count) {
            if (groupId >= capacity) {
                grow(groupId + 1);
            }
            final long[] page = pages[groupId >>> PAGE_SHIFT];
            final int index = (groupId & PAGE_MASK) << 1;
            page[index] += sum;
            page[index + 1] += count;
        }

        void ensureCapacity(int size) {
            if (size > capacity) {
                grow(size);
            }
        }

        private void grow(int size) {
            final int numPages = Math.ceilDiv(size, GROUPS_PER_PAGE);
            final int oldLength = pages.length;
            if (numPages > oldLength) {
                final int newLength = ArrayUtil.oversize(numPages, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
                reserve(arrayBytes(newLength, RamUsageEstimator.NUM_BYTES_OBJECT_REF));
                pages = Arrays.copyOf(pages, newLength);
                release(arrayBytes(oldLength, RamUsageEstimator.NUM_BYTES_OBJECT_REF));
            }
            for (int p = capacity >>> PAGE_SHIFT; p < numPages; p++) {
                reserve(PAGE_BYTES);
                pages[p] = new long[GROUPS_PER_PAGE * LONGS_PER_GROUP];
                capacity += GROUPS_PER_PAGE;
            }
        }

        private void reserve(long bytes) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            usedBytes += bytes;
        }

        private void release(long bytes) {
            breaker.addWithoutBreaking(-bytes);
            usedBytes -= bytes;
        }

        private static long arrayBytes(int length, int elementSize) {
            return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * elementSize);
        }

        Block evaluateFinal(IntVector selected, BlockFactory blockFactory) {
            final int positions = selected.getPositionCount();
            try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(positions)) {
                for (int i = 0; i < positions; i++) {
                    final int groupId = selected.getInt(i);
                    if (groupId < capacity) {
                        final long[] page = pages[groupId >>> PAGE_SHIFT];
                        final int index = (groupId & PAGE_MASK) << 1;
                        final long count = page[index + 1];
                        if (count != 0) {
                            builder.appendDouble((double) page[index] / count);
                            continue;
                        }
                    }
                    builder.appendNull();
                }
                return builder.build();
            }
        }

        public void toIntermediate(Block[] blocks, int offset, IntVector selected, DriverContext driverContext) {
            final int positions = selected.getPositionCount();
            try (
                var sums = driverContext.blockFactory().newLongVectorFixedBuilder(positions);
                var counts = driverContext.blockFactory().newLongVectorFixedBuilder(positions)
            ) {
                for (int i = 0; i < positions; i++) {
                    final int groupId = selected.getInt(i);
                    if (groupId < capacity) {
                        final long[] page = pages[groupId >>> PAGE_SHIFT];
                        final int index = (groupId & PAGE_MASK) << 1;
                        sums.appendLong(i, page[index]);
                        counts.appendLong(i, page[index + 1]);
                    } else {
                        sums.appendLong(i, 0);
                        counts.appendLong(i, 0);
                    }
                }
                blocks[offset] = sums.build().asBlock();
                blocks[offset + 1] = counts.build().asBlock();
            }
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seenGroupIds) {}

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            return new Splitter(breaker);
        }

        private boolean fitsPacked() {
            final int numPages = capacity >>> PAGE_SHIFT;
            long overflow = 0;
            for (int p = 0; p < numPages; p++) {
                final long[] page = pages[p];
                for (int i = 0; i < page.length; i += LONGS_PER_GROUP) {
                    final long sum = page[i];
                    overflow |= (sum << PACKED_COUNT_BITS >> PACKED_COUNT_BITS) ^ sum;
                    overflow |= page[i + 1] >>> PACKED_COUNT_BITS;
                }
            }
            return overflow == 0;
        }

        void combinePartition(PartitionedAvg source, int partition, boolean appendOnly, int[] dstIds, int length) {
            if (appendOnly) {
                ensureCapacity(dstIds[0] + length);
            }
            final long[] src = source.data[partition];
            if (source.packed) {
                for (int i = 0; i < length; i++) {
                    final long packed = src[i];
                    add(dstIds[i], packed >> PACKED_COUNT_BITS, packed & PACKED_COUNT_MASK);
                }
            } else {
                for (int i = 0; i < length; i++) {
                    add(dstIds[i], src[LONGS_PER_GROUP * i], src[LONGS_PER_GROUP * i + 1]);
                }
            }
        }

        @Override
        public void close() {
            pages = null;
            release(usedBytes);
        }

        static final class PartitionedAvg implements GroupingAggregatorFunction.PartitionedState {
            private final long[][] data;
            private final boolean packed;
            private final long baseBytes;

            PartitionedAvg(CircuitBreaker breaker, int partitionSize, boolean packed) {
                this.packed = packed;
                this.baseBytes = RamUsageEstimator.shallowSizeOfInstance(PartitionedAvg.class) + arrayBytes(
                    NUM_PARTITIONS,
                    RamUsageEstimator.NUM_BYTES_OBJECT_REF
                );
                final int length = packed ? partitionSize : Math.multiplyExact(partitionSize, LONGS_PER_GROUP);
                breaker.addEstimateBytesAndMaybeBreak(baseBytes + NUM_PARTITIONS * arrayBytes(length, Long.BYTES), LABEL);
                this.data = new long[NUM_PARTITIONS][length];
            }

            @Override
            public boolean hasAllValues(int partition) {
                return true;
            }

            private long clearPartition(int partition) {
                final long[] sub = data[partition];
                if (sub == null) {
                    return 0;
                }
                data[partition] = null;
                return arrayBytes(sub.length, Long.BYTES);
            }

            @Override
            public void releasePartition(CircuitBreaker breaker, int partition) {
                breaker.addWithoutBreaking(-clearPartition(partition));
            }

            @Override
            public void releaseAll(CircuitBreaker breaker) {
                long bytes = baseBytes;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    bytes += clearPartition(p);
                }
                breaker.addWithoutBreaking(-bytes);
            }
        }

        private final class Splitter implements GroupingAggregatorFunction.PartitionSplitter {
            private final CircuitBreaker breaker;
            private PartitionedAvg partitioned;

            Splitter(CircuitBreaker breaker) {
                this.breaker = breaker;
                final int partitionSize = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(capacity, NUM_PARTITIONS)), Long.BYTES);
                this.partitioned = new PartitionedAvg(breaker, partitionSize, fitsPacked());
            }

            @Override
            public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
                ensureCapacity(firstId + batchSize);
                if (partitioned.packed) {
                    splitPacked(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
                } else {
                    splitWide(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
                }
            }

            private void splitPacked(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
                final long[][] pages = GroupingState.this.pages;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int c = batchPartitionCounts[p];
                    if (c == 0) {
                        continue;
                    }
                    final int dst = partitionOffsets[p];
                    final long[] sub = partition(p, dst + c);
                    final int base = p * PARTITION_WRITE_BATCH;
                    for (int i = 0; i < c; i++) {
                        final int id = firstId + shiftedIds[base + i];
                        final long[] page = pages[id >>> PAGE_SHIFT];
                        final int index = (id & PAGE_MASK) << 1;
                        sub[dst + i] = page[index] << PACKED_COUNT_BITS | page[index + 1];
                    }
                }
            }

            private void splitWide(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
                final long[][] pages = GroupingState.this.pages;
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int c = batchPartitionCounts[p];
                    if (c == 0) {
                        continue;
                    }
                    final int dst = LONGS_PER_GROUP * partitionOffsets[p];
                    final long[] sub = partition(p, dst + LONGS_PER_GROUP * c);
                    final int base = p * PARTITION_WRITE_BATCH;
                    for (int i = 0; i < c; i++) {
                        final int id = firstId + shiftedIds[base + i];
                        final long[] page = pages[id >>> PAGE_SHIFT];
                        final int index = (id & PAGE_MASK) << 1;
                        sub[dst + LONGS_PER_GROUP * i] = page[index];
                        sub[dst + LONGS_PER_GROUP * i + 1] = page[index + 1];
                    }
                }
            }

            private long[] partition(int p, int minLength) {
                final long[] old = partitioned.data[p];
                if (old.length >= minLength) {
                    return old;
                }
                final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
                breaker.addEstimateBytesAndMaybeBreak(arrayBytes(newLength, Long.BYTES), LABEL);
                partitioned.data[p] = Arrays.copyOf(old, newLength);
                breaker.addWithoutBreaking(-arrayBytes(old.length, Long.BYTES));
                return partitioned.data[p];
            }

            @Override
            public PartitionedAvg finish() {
                final PartitionedAvg result = partitioned;
                partitioned = null;
                return result;
            }

            @Override
            public void release(CircuitBreaker ignored) {
                if (partitioned != null) {
                    partitioned.releaseAll(breaker);
                    partitioned = null;
                }
            }
        }
    }
}
