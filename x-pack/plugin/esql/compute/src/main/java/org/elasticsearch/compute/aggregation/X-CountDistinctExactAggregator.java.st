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
                success = true;
            } finally {
                if (success == false) {
                    this.close();
                }
            }
        }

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
                    if (nextValues.add(groupId, valueOrdinal)) {
                        counts.set(groupId, count + 1L);
                    }
                }
            }
        }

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
$else$
                } else if (firstValues.get(groupId) != v) {
$endif$
                    if (nextValues.add(groupId, v)) {
                        counts.set(groupId, count + 1L);
                    }
                }
            }
$endif$
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // counts[groupId] == 0 tracks unseen groups without a separate bitset
        }

        GroupingAggregatorFunction.PreparedForEvaluation prepareForEmitting(BlockFactory blockFactory, IntVector selected) {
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
$endif$
            long countsSize = counts.size();
            try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(selected.getPositionCount())) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    int group = selected.getInt(s);
                    if (group >= countsSize || counts.get(group) == 0L) {
                        builder.appendNull();
                        continue;
                    }
$if(BytesRef)$
                    int firstValue = firstValues.get(group) - 1;
$else$
                    $type$ firstValue = firstValues.get(group);
$endif$
                    final int nextValuesStart = next.nextValuesStart(group);
                    final int nextValuesEnd = next.nextValuesEnd(group);
                    if (nextValuesEnd == nextValuesStart) {
                        builder.append$Type$($if(BytesRef)$bytes.get(firstValue, scratch)$else$firstValue$endif$);
                    } else {
                        builder.beginPositionEntry();
                        builder.append$Type$($if(BytesRef)$bytes.get(firstValue, scratch)$else$firstValue$endif$);
                        for (int i = nextValuesStart; i < nextValuesEnd; i++) {
$if(BytesRef)$
                            var nextValue = nextValues.getInt(next, i);
                            builder.append$Type$(bytes.get(nextValue, scratch));
$else$
                            builder.append$Type$(nextValues.get$Type$(next, i));
$endif$
                        }
                        builder.endPositionEntry();
                    }
                }
                return builder.build();
            }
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
            int estimateSize = Math.toIntExact(Math.addExact(firstValuesSize, nextValuesSize));
            BytesRefVector dict = null;
            IntBlock ordinals = null;
            BytesRefBlock result = null;
            var dictArray = bytes.getBytesRefs();
            dictArray.incRef();
            long countsSize = counts.size();
            try (var builder = blockFactory.newIntBlockBuilder(estimateSize)) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    final int group = selected.getInt(s);
                    if (group >= countsSize || counts.get(group) == 0L) {
                        builder.appendNull();
                        continue;
                    }
                    final int firstValue = firstValues.get(group) - 1;
                    final int nextValuesStart = next.nextValuesStart(group);
                    final int nextValuesEnd = next.nextValuesEnd(group);
                    if (nextValuesEnd == nextValuesStart) {
                        builder.appendInt(firstValue);
                    } else {
                        builder.beginPositionEntry();
                        builder.appendInt(firstValue);
                        for (int i = nextValuesStart; i < nextValuesEnd; i++) {
                            builder.appendInt(nextValues.getInt(next, i));
                        }
                        builder.endPositionEntry();
                    }
                }
                ordinals = builder.build();
                dict = blockFactory.newBytesRefArrayVector(dictArray, Math.toIntExact(dictArray.size()));
                dictArray = null;
                result = new OrdinalBytesRefBlock(ordinals, dict);
                return result;
            } finally {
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
            Releasables.closeExpectNoException($if(BytesRef)$bytes, $endif$firstValues, counts, nextValues);
        }
    }
}
