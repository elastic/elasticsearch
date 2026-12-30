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
$if(BytesRef)$
import org.elasticsearch.common.util.BytesRefArray;
$endif$
import org.elasticsearch.common.util.BytesRefHashTable;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.common.util.$if(BytesRef)$Int$else$$Type$$endif$Array;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.HashImplFactory;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.$Type$Block;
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
 * Counts exact distinct field values for $type$ in a single pass without
 * materializing per-group multivalue blocks on final evaluation.
 * This class is generated. Edit {@code X-CountDistinctExactAggregator.java.st} instead
 * of this file.
 */
@Aggregator({ @IntermediateState(name = "values", type = "$TYPE$_BLOCK") })
@GroupingAggregator(supportsPartitioning = true)
class CountDistinctExact$Type$Aggregator {
    public static SingleState initSingle(DriverContext driverContext) {
        return new SingleState(driverContext.blockFactory());
    }

    public static void combine(SingleState state, $type$ v) {
$if(double)$
        state.values.add(Double.doubleToLongBits(v));
$else$
        state.values.add(v);
$endif$
    }

    public static void combineIntermediate(SingleState state, $Type$Block values) {
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        int start = values.getFirstValueIndex(0);
        int end = start + values.getValueCount(0);
        for (int i = start; i < end; i++) {
$if(BytesRef)$
            combine(state, values.getBytesRef(i, scratch));
$else$
            combine(state, values.get$Type$(i));
$endif$
        }
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        return driverContext.blockFactory().newConstantLongBlockWith(state.values.size(), 1);
    }

    public static GroupingState initGrouping(DriverContext driverContext) {
        return new GroupingState(driverContext);
    }

    public static void combine(GroupingState state, int groupId, $type$ v) {
        state.addValue(groupId, v);
    }

    public static void combineIntermediate(GroupingState state, int groupId, $Type$Block values, int valuesPosition) {
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        int start = values.getFirstValueIndex(valuesPosition);
        int end = start + values.getValueCount(valuesPosition);
        for (int i = start; i < end; i++) {
$if(BytesRef)$
            state.addValue(groupId, values.getBytesRef(i, scratch));
$else$
            state.addValue(groupId, values.get$Type$(i));
$endif$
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
$if(long||double)$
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
                state.addValue(dstId, $if(double)$Double.longBitsToDouble(vals[v])$else$vals[v]$endif$);
            }
        }
$else$
        ValuesPartitionedState.IntState partitioned = (ValuesPartitionedState.IntState) source;
        int[] offsets = partitioned.offsets[partition];
        int[] vals = partitioned.values[partition];
        if (offsets == null || vals == null) {
            return;
        }
$if(BytesRef)$
        BytesRef scratch = new BytesRef();
$endif$
        for (int i = 0; i < length; i++) {
            int start = offsets[i];
            int end = offsets[i + 1];
            if (start == end) {
                continue;
            }
            int dstId = dstIds[i];
            for (int v = start; v < end; v++) {
$if(BytesRef)$
                state.addValue(dstId, partitioned.sharedDict.get(vals[v], scratch));
$else$
                state.addValue(dstId, vals[v]);
$endif$
            }
        }
$endif$
    }

    public static class SingleState implements AggregatorState {
$if(BytesRef)$
        private final BytesRefHashTable values;

$else$
        private final LongHashTable values;
$endif$

        private SingleState(BlockFactory blockFactory) {
$if(BytesRef)$
            this.values = HashImplFactory.newBytesRefHash(blockFactory);
$else$
            this.values = HashImplFactory.newLongHash(blockFactory);
$endif$
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = toBlock(driverContext.blockFactory());
        }

        Block toBlock(BlockFactory blockFactory) {
            if (values.size() == 0) {
                return blockFactory.newConstantNullBlock(1);
            }
$if(BytesRef)$
            BytesRef scratch = new BytesRef();
$endif$
            if (values.size() == 1) {
$if(long)$
                return blockFactory.newConstantLongBlockWith(values.get(0), 1);
$elseif(double)$
                return blockFactory.newConstantDoubleBlockWith(Double.longBitsToDouble(values.get(0)), 1);
$elseif(int)$
                return blockFactory.newConstantIntBlockWith((int) values.get(0), 1);
$elseif(BytesRef)$
                return blockFactory.newConstantBytesRefBlockWith(BytesRef.deepCopyOf(values.get(0, scratch)), 1);
$endif$
            }
            try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder((int) values.size())) {
                builder.beginPositionEntry();
                for (int id = 0; id < values.size(); id++) {
$if(long)$
                    builder.appendLong(values.get(id));
$elseif(double)$
                    builder.appendDouble(Double.longBitsToDouble(values.get(id)));
$elseif(int)$
                    builder.appendInt((int) values.get(id));
$elseif(BytesRef)$
                    builder.appendBytesRef(values.get(id, scratch));
$endif$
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
$if(long||double)$
        private static final long BATCH_BYTES = RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) BATCH_SIZE * Long.BYTES
        ) * 2 + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) BATCH_SIZE * Integer.BYTES);
        private long[] batchKey1;
        private long[] batchKey2;
$else$
        private static final long BATCH_BYTES = RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) BATCH_SIZE * Long.BYTES
        ) + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) BATCH_SIZE * Integer.BYTES);
        private long[] batchKeys;
$endif$
        private int[] batchRawIds;
        private int batchLen;
        private long batchTrackedBytes;
        private final BlockFactory blockFactory;
$if(BytesRef)$
        private final BytesRefHashTable bytes;
        private IntArray firstValues;
$else$
        private $Type$Array firstValues;
$endif$
        private LongArray counts;
        private final ValuesNextLong$if(long||double)$Long$endif$ nextValues;
        private int maxGroupId = -1;

        private GroupingState(DriverContext driverContext) {
            this.blockFactory = driverContext.blockFactory();
            boolean success = false;
            try {
$if(BytesRef)$
                this.bytes = HashImplFactory.newBytesRefHash(blockFactory);
                this.firstValues = blockFactory.bigArrays().newIntArray(1, true);
$else$
                this.firstValues = blockFactory.bigArrays().new$Type$Array(1, false);
$endif$
                this.counts = blockFactory.bigArrays().newLongArray(1, true);
                this.nextValues = new ValuesNextLong$if(long||double)$Long$endif$(blockFactory);
                blockFactory.adjustBreaker(BATCH_BYTES);
                batchTrackedBytes = BATCH_BYTES;
$if(long||double)$
                this.batchKey1 = new long[BATCH_SIZE];
                this.batchKey2 = new long[BATCH_SIZE];
$else$
                this.batchKeys = new long[BATCH_SIZE];
$endif$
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
$if(long||double)$
            nextValues.bulkAddRaw(batchKey1, batchKey2, batchRawIds, len);
            for (int i = 0; i < len; i++) {
                if (batchRawIds[i] >= 0) {
                    int g = (int) batchKey1[i];
                    counts.set(g, counts.get(g) + 1L);
                }
            }
$else$
            nextValues.bulkAddRaw(batchKeys, batchRawIds, len);
            for (int i = 0; i < len; i++) {
                if (batchRawIds[i] >= 0) {
                    int g = (int) (batchKeys[i] >>> Integer.SIZE);
                    counts.set(g, counts.get(g) + 1L);
                }
            }
$endif$
        }

$if(long||double)$
        private void bufferNextValue(int groupId, long valueBits) {
            int idx = batchLen;
            batchKey1[idx] = groupId;
            batchKey2[idx] = valueBits;
            idx++;
            batchLen = idx;
            if (idx == BATCH_SIZE) {
                flushBatch();
            }
        }
$else$
        private void bufferNextValue(int groupId, int value) {
            int idx = batchLen;
            batchKeys[idx] = (((long) groupId) << Integer.SIZE) | (value & 0xFFFFFFFFL);
            idx++;
            batchLen = idx;
            if (idx == BATCH_SIZE) {
                flushBatch();
            }
        }
$endif$

$if(BytesRef)$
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

$endif$
$if(long||double)$

$endif$
        void addValue(int groupId, $type$ v) {
$if(BytesRef)$
            int valueOrdinal = Math.toIntExact(BlockHash.hashOrdToGroup(bytes.add(v)));
            addValueOrdinal(groupId, valueOrdinal);
$else$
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
$if(double)$
                } else if (Double.doubleToLongBits(firstValues.get(groupId)) != Double.doubleToLongBits(v)) {
                    bufferNextValue(groupId, Double.doubleToLongBits(v));
                }
$else$
                } else if (firstValues.get(groupId) != v) {
                    bufferNextValue(groupId, v);
                }
$endif$
            }
$endif$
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
$if(BytesRef)$
            private final IntVector selected;
$endif$
            private final BlockFactory blockFactory;
            private final ValuesNextPreparedForEmitting next;

            PreparedForEmitting(IntVector selected, BlockFactory blockFactory) {
$if(BytesRef)$
                this.selected = selected;
$endif$
                this.blockFactory = blockFactory;
                this.next = nextValues.prepareForEmitting(blockFactory, selected);
            }

            @Override
            public void evaluate(Block[] blocks, int offset, IntVector selectedInPage) {
$if(BytesRef)$
                if (selected == selectedInPage && OrdinalBytesRefBlock.isDense(firstValues.size() + nextValues.size(), bytes.size())) {
                    blocks[offset] = buildOrdinalOutputBlock(blockFactory, selectedInPage, next);
                } else {
                    blocks[offset] = buildOutputBlock(blockFactory, selectedInPage, next);
                }
$else$
                blocks[offset] = buildOutputBlock(blockFactory, selectedInPage, next);
$endif$
            }

            @Override
            public void close() {
                next.close();
            }
        }

        Block buildOutputBlock(BlockFactory blockFactory, IntVector selected, ValuesNextPreparedForEmitting next) {
$if(BytesRef)$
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
$else$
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
                RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) totalValues * $if(int)$Integer$else$$Type$$endif$.BYTES
            );
            long fviBytes = hasMv
                ? RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) (positionCount + 1) * Integer.BYTES)
                : 0L;
            long preAdjusted = valuesBytes + fviBytes;
            blockFactory.adjustBreaker(preAdjusted);
            $type$[] values;
            int[] fvi = null;
            BitSet nulls = null;
            boolean adjusted = true;
            try {
                values = new $type$[totalValues];
                if (hasMv) {
                    fvi = new int[positionCount + 1];
                }
                if (hasNull) {
                    nulls = new BitSet(positionCount);
                }
                int pos = 0;
                for (int s = 0; s < positionCount; s++) {
                    int group = selected.getInt(s);
                    if (fvi != null) {
                        fvi[s] = pos;
                    }
                    if (group >= countsSize || counts.get(group) == 0L) {
                        nulls.set(s);
                        values[pos++] = 0;
                        continue;
                    }
                    values[pos++] = firstValues.get(group);
                    int nextStart = next.nextValuesStart(group);
                    int nextEnd = next.nextValuesEnd(group);
                    for (int i = nextStart; i < nextEnd; i++) {
                        values[pos++] = nextValues.get$Type$(next, i);
                    }
                }
                if (fvi != null) {
                    fvi[positionCount] = pos;
                }
                if (hasMv || hasNull) {
$if(double)$
                    var block = blockFactory.newDoubleArrayBlock(
                        values,
                        positionCount,
                        fvi,
                        nulls,
                        Block.MvOrdering.UNORDERED,
                        preAdjusted
                    );
$else$
                    var block = blockFactory.new$Type$ArrayBlock(values, positionCount, fvi, nulls, Block.MvOrdering.UNORDERED, preAdjusted);
$endif$
                    adjusted = false;
                    return block;
                }
                var block = blockFactory.new$Type$ArrayVector(values, positionCount, preAdjusted).asBlock();
                adjusted = false;
                return block;
            } finally {
                if (adjusted) {
                    blockFactory.adjustBreaker(-preAdjusted);
                }
            }
$endif$
        }

$if(BytesRef)$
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
$endif$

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
$if(BytesRef)$
            if (bytes != null) {
                total += bytes.ramBytesUsed();
            }
$endif$
            return total;
        }

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            flushBatch();
$if(long||double)$
            return ValuesPartitionedState.newLongSplitter(
                breaker,
                nextValues,
                maxGroupId,
                g -> g < counts.size() && counts.get(g) > 0L,
                g -> $if(double)$Double.doubleToLongBits(firstValues.get(g))$else$firstValues.get(g)$endif$
            );
$elseif(BytesRef)$
            return ValuesPartitionedState.newIntSplitter(
                breaker,
                nextValues,
                maxGroupId,
                bytes.getBytesRefs(),
                g -> g < counts.size() && counts.get(g) > 0L,
                g -> firstValues.get(g) - 1
            );
$else$
            return ValuesPartitionedState.newIntSplitter(
                breaker,
                nextValues,
                maxGroupId,
                null,
                g -> g < counts.size() && counts.get(g) > 0L,
                g -> firstValues.get(g)
            );
$endif$
        }

        @Override
        public void close() {
            batchLen = 0;
            if (batchTrackedBytes != 0L) {
                blockFactory.adjustBreaker(-batchTrackedBytes);
                batchTrackedBytes = 0L;
            }
            Releasables.closeExpectNoException($if(BytesRef)$bytes, $endif$firstValues, counts, nextValues);
        }
    }
}
