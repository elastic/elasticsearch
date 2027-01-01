/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

// begin generated imports
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.BytesRefHashTable;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.HashImplFactory;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import java.util.BitSet;
// end generated imports

/**
 * Counts exact distinct field values for BytesRef in a single pass without
 * materializing per-group multivalue blocks on final evaluation.
 * This class is generated. Edit {@code X-CountDistinctExactAggregator.java.st} instead
 * of this file.
 */
@Aggregator({ @IntermediateState(name = "values", type = "BYTES_REF_BLOCK") })
@GroupingAggregator(supportsPartitioning = true)
class CountDistinctExactBytesRefAggregator {
    public static SingleState initSingle(DriverContext driverContext) {
        return new SingleState(driverContext.blockFactory());
    }

    public static void combine(SingleState state, BytesRef v) {
        state.values.add(v);
    }

    public static void combineIntermediate(SingleState state, BytesRefBlock values) {
        BytesRef scratch = new BytesRef();
        int start = values.getFirstValueIndex(0);
        int end = start + values.getValueCount(0);
        for (int i = start; i < end; i++) {
            combine(state, values.getBytesRef(i, scratch));
        }
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        return driverContext.blockFactory().newConstantLongBlockWith(state.values.size(), 1);
    }

    public static GroupingState initGrouping(DriverContext driverContext) {
        return new GroupingState(driverContext);
    }

    public static void combine(GroupingState state, int groupId, BytesRef v) {
        state.addValue(groupId, v);
    }

    public static void combineIntermediate(GroupingState state, int groupId, BytesRefBlock values, int valuesPosition) {
        BytesRef scratch = new BytesRef();
        int start = values.getFirstValueIndex(valuesPosition);
        int end = start + values.getValueCount(valuesPosition);
        for (int i = start; i < end; i++) {
            state.addValue(groupId, values.getBytesRef(i, scratch));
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
        state.flushBatch();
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
        state.flushBatch();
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
        state.flushBatch();
        if (length == 0) {
            return;
        }
        ValuesPartitionedState.IntState partitioned = (ValuesPartitionedState.IntState) source;
        int[] offsets = partitioned.offsets[partition];
        int[] vals = partitioned.values[partition];
        if (offsets == null || vals == null) {
            return;
        }
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < length; i++) {
            int start = offsets[i];
            int end = offsets[i + 1];
            if (start == end) {
                continue;
            }
            int dstId = dstIds[i];
            for (int v = start; v < end; v++) {
                state.addValue(dstId, partitioned.sharedDict.get(vals[v], scratch));
            }
        }
    }

    public static class SingleState implements AggregatorState {
        private final BytesRefHashTable values;

        private SingleState(BlockFactory blockFactory) {
            this.values = HashImplFactory.newBytesRefHash(blockFactory);
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = toBlock(driverContext.blockFactory());
        }

        Block toBlock(BlockFactory blockFactory) {
            if (values.size() == 0) {
                return blockFactory.newConstantNullBlock(1);
            }
            BytesRef scratch = new BytesRef();
            if (values.size() == 1) {
                return blockFactory.newConstantBytesRefBlockWith(BytesRef.deepCopyOf(values.get(0, scratch)), 1);
            }
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder((int) values.size())) {
                builder.beginPositionEntry();
                for (int id = 0; id < values.size(); id++) {
                    builder.appendBytesRef(values.get(id, scratch));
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
        private static final int BATCH_SIZE = 512;
        private static final long BATCH_BYTES = RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) BATCH_SIZE * Long.BYTES
        ) + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) BATCH_SIZE * Integer.BYTES);
        private long[] batchKeys;
        private int[] batchRawIds;
        private int batchLen;
        private long batchTrackedBytes;
        private final BlockFactory blockFactory;
        private final BytesRefHashTable bytes;
        private IntArray firstValues;
        private LongArray counts;
        private final ValuesNextLong nextValues;
        private int maxGroupId = -1;

        private GroupingState(DriverContext driverContext) {
            this.blockFactory = driverContext.blockFactory();
            boolean success = false;
            try {
                this.bytes = HashImplFactory.newBytesRefHash(blockFactory);
                this.firstValues = blockFactory.bigArrays().newIntArray(1, true);
                this.counts = blockFactory.bigArrays().newLongArray(1, true);
                this.nextValues = new ValuesNextLong(blockFactory);
                blockFactory.adjustBreaker(BATCH_BYTES);
                batchTrackedBytes = BATCH_BYTES;
                this.batchKeys = new long[BATCH_SIZE];
                this.batchRawIds = new int[BATCH_SIZE];
                success = true;
            } finally {
                if (success == false) {
                    this.close();
                }
            }
        }

        void flushBatch() {
            final int len = batchLen;
            if (len == 0) {
                return;
            }
            batchLen = 0;
            nextValues.bulkAddRaw(batchKeys, batchRawIds, len);
            for (int i = 0; i < len; i++) {
                if (batchRawIds[i] >= 0) {
                    int g = (int) (batchKeys[i] >>> Integer.SIZE);
                    counts.set(g, counts.get(g) + 1L);
                }
            }
        }

        private void bufferNextValue(int groupId, int value) {
            int idx = batchLen;
            batchKeys[idx] = (((long) groupId) << Integer.SIZE) | (value & 0xFFFFFFFFL);
            idx++;
            batchLen = idx;
            if (idx == BATCH_SIZE) {
                flushBatch();
            }
        }

        void addValueOrdinal(int groupId, int valueOrdinal) {
            if (groupId >= counts.size()) {
                long newSize = groupId + 1L;
                if (newSize > firstValues.size()) {
                    firstValues = blockFactory.bigArrays().grow(firstValues, newSize);
                }
                counts = blockFactory.bigArrays().grow(counts, newSize);
                firstValues.set(groupId, valueOrdinal + 1);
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
                    firstValues.set(groupId, valueOrdinal + 1);
                    counts.set(groupId, 1L);
                    if (groupId > maxGroupId) {
                        maxGroupId = groupId;
                    }
                } else if (firstValues.get(groupId) - 1 != valueOrdinal) {
                    bufferNextValue(groupId, valueOrdinal);
                }
            }
        }

        void addValue(int groupId, BytesRef v) {
            int valueOrdinal = Math.toIntExact(BlockHash.hashOrdToGroup(bytes.add(v)));
            addValueOrdinal(groupId, valueOrdinal);
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // counts[groupId] == 0 tracks unseen groups without a separate bitset
        }

        GroupingAggregatorFunction.PreparedForEvaluation prepareForEmitting(BlockFactory blockFactory, IntVector selected) {
            flushBatch();
            return new PreparedForEmitting(selected, blockFactory);
        }

        private class PreparedForEmitting implements GroupingAggregatorFunction.PreparedForEvaluation {
            private final IntVector selected;
            private final BlockFactory blockFactory;
            private final ValuesNextPreparedForEmitting next;

            PreparedForEmitting(IntVector selected, BlockFactory blockFactory) {
                this.selected = selected;
                this.blockFactory = blockFactory;
                this.next = nextValues.prepareForEmitting(blockFactory, selected);
            }

            @Override
            public void evaluate(Block[] blocks, int offset, IntVector selectedInPage) {
                if (selected == selectedInPage && OrdinalBytesRefBlock.isDense(firstValues.size() + nextValues.size(), bytes.size())) {
                    blocks[offset] = buildOrdinalOutputBlock(blockFactory, selectedInPage, next);
                } else {
                    blocks[offset] = buildOutputBlock(blockFactory, selectedInPage, next);
                }
            }

            @Override
            public void close() {
                next.close();
            }
        }

        Block buildOutputBlock(BlockFactory blockFactory, IntVector selected, ValuesNextPreparedForEmitting next) {
            BytesRef scratch = new BytesRef();
            long countsSize = counts.size();
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(selected.getPositionCount())) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    int group = selected.getInt(s);
                    if (group >= countsSize || counts.get(group) == 0L) {
                        builder.appendNull();
                        continue;
                    }
                    int firstValue = firstValues.get(group) - 1;
                    final int nextValuesStart = next.nextValuesStart(group);
                    final int nextValuesEnd = next.nextValuesEnd(group);
                    if (nextValuesEnd == nextValuesStart) {
                        builder.appendBytesRef(bytes.get(firstValue, scratch));
                    } else {
                        builder.beginPositionEntry();
                        builder.appendBytesRef(bytes.get(firstValue, scratch));
                        for (int i = nextValuesStart; i < nextValuesEnd; i++) {
                            var nextValue = nextValues.getInt(next, i);
                            builder.appendBytesRef(bytes.get(nextValue, scratch));
                        }
                        builder.endPositionEntry();
                    }
                }
                return builder.build();
            }
        }

        BytesRefArray dictArray() {
            return bytes.getBytesRefs();
        }

        // Intermediate emission mirrors X-ValuesAggregator.java.st; keep changes in sync until shared.
        Block buildOrdinalOutputBlock(BlockFactory blockFactory, IntVector selected, ValuesNextPreparedForEmitting next) {
            return buildOrdinalOutputBlock(blockFactory, selected, next, firstValues.size(), nextValues.size());
        }

        Block buildOrdinalOutputBlock(
            BlockFactory blockFactory,
            IntVector selected,
            ValuesNextPreparedForEmitting next,
            long firstValuesSize,
            long nextValuesSize
        ) {
            // Compute the checked size before acquiring dictArray so an overflow cannot leak the ref.
            Math.toIntExact(Math.addExact(firstValuesSize, nextValuesSize));
            final int positionCount = selected.getPositionCount();
            final long countsSize = counts.size();
            int totalValues = 0;
            boolean hasNull = false;
            boolean hasMv = false;
            for (int s = 0; s < positionCount; s++) {
                int group = selected.getInt(s);
                if (group >= countsSize || counts.get(group) == 0L) {
                    hasNull = true;
                    totalValues++;
                } else {
                    int nextCount = next.nextValuesEnd(group) - next.nextValuesStart(group);
                    if (nextCount > 0) {
                        hasMv = true;
                    }
                    totalValues += 1 + nextCount;
                }
            }
            long valuesBytes = RamUsageEstimator.alignObjectSize(
                RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) totalValues * Integer.BYTES
            );
            long fviBytes = hasMv
                ? RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) (positionCount + 1) * Integer.BYTES)
                : 0L;
            long preAdjusted = valuesBytes + fviBytes;
            blockFactory.adjustBreaker(preAdjusted);
            boolean adjusted = true;
            BytesRefVector dict = null;
            IntBlock ordinals = null;
            BytesRefBlock result = null;
            var dictArray = bytes.getBytesRefs();
            dictArray.incRef();
            try {
                int[] ordValues = new int[totalValues];
                int[] fvi = hasMv ? new int[positionCount + 1] : null;
                BitSet nulls = hasNull ? new BitSet(positionCount) : null;
                int pos = 0;
                for (int s = 0; s < positionCount; s++) {
                    final int group = selected.getInt(s);
                    if (fvi != null) {
                        fvi[s] = pos;
                    }
                    if (group >= countsSize || counts.get(group) == 0L) {
                        nulls.set(s);
                        ordValues[pos++] = 0;
                        continue;
                    }
                    ordValues[pos++] = firstValues.get(group) - 1;
                    final int nextValuesStart = next.nextValuesStart(group);
                    final int nextValuesEnd = next.nextValuesEnd(group);
                    for (int i = nextValuesStart; i < nextValuesEnd; i++) {
                        ordValues[pos++] = nextValues.getInt(next, i);
                    }
                }
                if (fvi != null) {
                    fvi[positionCount] = pos;
                }
                if (hasMv || hasNull) {
                    ordinals = blockFactory.newIntArrayBlock(ordValues, positionCount, fvi, nulls, Block.MvOrdering.UNORDERED, preAdjusted);
                } else {
                    ordinals = blockFactory.newIntArrayVector(ordValues, positionCount, preAdjusted).asBlock();
                }
                adjusted = false;
                dict = blockFactory.newBytesRefArrayVector(dictArray, Math.toIntExact(dictArray.size()));
                dictArray = null;
                result = new OrdinalBytesRefBlock(ordinals, dict);
                return result;
            } finally {
                if (adjusted) {
                    blockFactory.adjustBreaker(-preAdjusted);
                }
                if (result == null) {
                    Releasables.close(dictArray, dict, ordinals);
                }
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
            total += batchTrackedBytes;
            if (counts != null) {
                total += counts.ramBytesUsed();
            }
            if (nextValues != null) {
                total += nextValues.ramBytesUsed();
            }
            if (bytes != null) {
                total += bytes.ramBytesUsed();
            }
            return total;
        }

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            flushBatch();
            return ValuesPartitionedState.newIntSplitter(
                breaker,
                nextValues,
                maxGroupId,
                bytes.getBytesRefs(),
                g -> g < counts.size() && counts.get(g) > 0L,
                g -> firstValues.get(g) - 1
            );
        }

        @Override
        public void close() {
            batchLen = 0;
            if (batchTrackedBytes != 0L) {
                blockFactory.adjustBreaker(-batchTrackedBytes);
                batchTrackedBytes = 0L;
            }
            Releasables.closeExpectNoException(bytes, firstValues, counts, nextValues);
        }
    }
}
