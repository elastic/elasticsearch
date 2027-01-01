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
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.BytesRefHash;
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
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
// end generated imports

/**
 * Aggregates field values for $type$.
 * This class is generated. Edit @{code X-ValuesAggregator.java.st} instead
 * of this file.
 */
@Aggregator({ @IntermediateState(name = "values", type = "$TYPE$_BLOCK") })
@GroupingAggregator(supportsPartitioning = true)
class Values$Type$Aggregator {
    public static SingleState initSingle(BigArrays bigArrays) {
        return new SingleState(bigArrays);
    }

    public static void combine(SingleState state, $type$ v) {
$if(float)$
        state.values.add(Float.floatToIntBits(v));
$elseif(double)$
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
        return state.toBlock(driverContext.blockFactory());
    }

    public static GroupingState initGrouping(DriverContext driverContext) {
        return new GroupingState(driverContext);
    }

$if(BytesRef)$
    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        GroupingState state,
        BytesRefBlock values
    ) {
        return ValuesBytesRefAggregators.wrapAddInput(delegate, state, values);
    }

    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        GroupingState state,
        BytesRefVector values
    ) {
        return ValuesBytesRefAggregators.wrapAddInput(delegate, state, values);
    }
$endif$

    public static void combine(GroupingState state, int groupId, $type$ v) {
        state.addValue(groupId, v);
    }

$if(BytesRef)$
    public static void combineIntermediate(GroupingState state, int positionOffset, IntVector groups, $Type$Block values) {
        ValuesBytesRefAggregators.combineIntermediateInputValues(state, positionOffset, groups, values);
    }

    public static void combineIntermediate(GroupingState state, int positionOffset, IntBlock groups, $Type$Block values) {
        ValuesBytesRefAggregators.combineIntermediateInputValues(state, positionOffset, groups, values);
    }

$else$
    public static void combineIntermediate(GroupingState state, int groupId, $Type$Block values, int valuesPosition) {
        int start = values.getFirstValueIndex(valuesPosition);
        int end = start + values.getValueCount(valuesPosition);
        for (int i = start; i < end; i++) {
            state.addValue(groupId, values.get$Type$(i));
        }
    }
$endif$

    public static GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateIntermediate(
        GroupingState state,
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return state.prepareForEmitting(ctx.blockFactory(), selected);
    }

    public static GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateFinal(
        GroupingState state,
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return state.prepareForEmitting(ctx.blockFactory(), selected);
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
$elseif(float)$
                state.addValue(dstId, Float.intBitsToFloat(vals[v]));
$else$
                state.addValue(dstId, vals[v]);
$endif$
            }
        }
$endif$
    }

    public static class SingleState implements AggregatorState {
$if(BytesRef)$
        private final BytesRefHash values;

$else$
        private final LongHashTable values;

$endif$
        private SingleState(BigArrays bigArrays) {
$if(BytesRef)$
            values = new BytesRefHash(1, bigArrays);
$else$
            values = HashImplFactory.newLongHash(bigArrays);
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
$elseif(float)$
                return blockFactory.newConstantFloatBlockWith(Float.intBitsToFloat((int) values.get(0)), 1);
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
$elseif(float)$
                    builder.appendFloat(Float.intBitsToFloat((int) values.get(id)));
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
            values.close();
        }
    }

    /**
     * State for a grouped {@code VALUES} aggregation. This implementation
     * emphasizes collect-time performance over result rendering performance.
     * The first value in each group is collected in the {@code firstValues}
     * array, and subsequent values for each group are collected in {@code nextValues}.
     */
    public static class GroupingState implements GroupingAggregatorState {
        private final BlockFactory blockFactory;
$if(BytesRef)$
        BytesRefHash bytes;
        private IntArray firstValues;
$else$
        $Type$Array firstValues;
        private BitArray seen;
        private int maxGroupId = -1;
$endif$
        private final ValuesNextLong$if(long||double)$Long$endif$ nextValues;

        private GroupingState(DriverContext driverContext) {
            this.blockFactory = driverContext.blockFactory();
            boolean success = false;
            try {
$if(BytesRef)$
                this.bytes = new BytesRefHash(1, driverContext.bigArrays());
                this.firstValues = driverContext.bigArrays().newIntArray(1, true);
$else$
                this.firstValues = driverContext.bigArrays().new$Type$Array(1, false);
$endif$
                this.nextValues = new ValuesNextLong$if(long||double)$Long$endif$(driverContext.blockFactory());
                success = true;
            } finally {
                if (success == false) {
                    this.close();
                }
            }
        }

$if(BytesRef)$
        void addValueOrdinal(int groupId, int valueOrdinal) {
            if (groupId < firstValues.size()) {
                int current = firstValues.get(groupId) - 1;
                if (current < 0) {
                    firstValues.set(groupId, valueOrdinal + 1);
                } else if (current != valueOrdinal) {
                    nextValues.add(groupId, valueOrdinal);
                }
            } else {
                firstValues = blockFactory.bigArrays().grow(firstValues, groupId + 1);
                firstValues.set(groupId, valueOrdinal + 1);
            }
        }

$endif$
        void addValue(int groupId, $type$ v) {
$if(BytesRef)$
            int valueOrdinal = Math.toIntExact(BlockHash.hashOrdToGroup(bytes.add(v)));
            addValueOrdinal(groupId, valueOrdinal);
$else$
            if (groupId > maxGroupId) {
                firstValues = blockFactory.bigArrays().grow(firstValues, groupId + 1);
                firstValues.set(groupId, v);
                // We start in untracked mode, assuming every group has a value as an optimization to avoid allocating
                // and updating the seen bitset. However, once some groups don't have values, we initialize the seen bitset,
                // fill the groups that have values, and begin tracking incoming groups.
                if (seen == null && groupId > maxGroupId + 1) {
                    seen = new BitArray(groupId + 1, blockFactory.bigArrays());
                    seen.fill(0, maxGroupId + 1, true);
                }
                trackGroupId(groupId);
                maxGroupId = groupId;
            } else if (hasValue(groupId) == false) {
                firstValues.set(groupId, v);
                trackGroupId(groupId);
$if(double)$
            } else if (Double.doubleToLongBits(firstValues.get(groupId)) != Double.doubleToLongBits(v)) {
$elseif(float)$
            } else if (Float.floatToIntBits(firstValues.get(groupId)) != Float.floatToIntBits(v)) {
$else$
            } else if (firstValues.get(groupId) != v) {
$endif$
                nextValues.add(groupId, v);
            }
$endif$
        }

$if(BytesRef)$
        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // we figure out seen values from firstValues since ordinals are non-negative
        }

$else$
        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            // we track the seen values manually
        }

        private void trackGroupId(int groupId) {
            if (seen != null) {
                seen.set(groupId);
            }
        }

        /**
         * Returns true if the group has a value in firstValues; having a value in nextValues is optional.
         * Returns false if the group does not have values in either firstValues or nextValues.
         */
        private boolean hasValue(int groupId) {
            return seen == null || seen.get(groupId);
        }

$endif$
        /**
         * Builds a {@link Block} with the unique values collected for the {@code #selected}
         * groups. This is the implementation of the final and intermediate results of the agg.
         */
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
                /*
                 * When selected == selectedInPage we're building one block across the entire
                 * selected region. So it's safe to run the ordinals optimization which *takes*
                 * the ordinals.
                 */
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
            /*
             * Insert the ids in order.
             */
$if(BytesRef)$
            BytesRef scratch = new BytesRef();
$endif$
            try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(selected.getPositionCount())) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    int group = selected.getInt(s);
$if(BytesRef)$
                    int firstValue = group >= firstValues.size() ? -1 : firstValues.get(group) - 1;
                    if (firstValue < 0) {
                        builder.appendNull();
                        continue;
                    }
$else$
                    if (group > maxGroupId || hasValue(group) == false) {
                        builder.appendNull();
                        continue;
                    }
                    $type$ firstValue = firstValues.get(group);
$endif$
                    final int nextValuesStart = next.nextValuesStart(group);
                    final int nextValuesEnd = next.nextValuesEnd(group);
                    if (nextValuesEnd == nextValuesStart) {
                        builder.append$Type$($if(BytesRef)$bytes.get(firstValue, scratch)$else$firstValue$endif$);
                    } else {
                        builder.beginPositionEntry();
                        builder.append$Type$($if(BytesRef)$bytes.get(firstValue, scratch)$else$firstValue$endif$);
                        // append values from the nextValues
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
            try (var builder = blockFactory.newIntBlockBuilder(estimateSize)) {
                for (int s = 0; s < selected.getPositionCount(); s++) {
                    final int group = selected.getInt(s);
                    final int firstValue = group >= firstValues.size() ? -1 : firstValues.get(group) - 1;
                    if (firstValue < 0) {
                        builder.appendNull();
                        continue;
                    }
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
                dictArray = null; // transfer ownership to dict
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
        }

        long estimatedStateBytesForPartitioning() {
            long total = firstValues != null ? firstValues.ramBytesUsed() : 0L;
            if (nextValues != null) {
                total += nextValues.ramBytesUsed();
            }
$if(BytesRef)$
            if (bytes != null) {
                total += bytes.ramBytesUsed();
            }
$else$
            if (seen != null) {
                total += seen.ramBytesUsed();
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
                g -> g <= maxGroupId && hasValue(g),
                g -> $if(double)$Double.doubleToLongBits(firstValues.get(g))$else$firstValues.get(g)$endif$
            );
$elseif(BytesRef)$
            return ValuesPartitionedState.newIntSplitter(
                breaker,
                nextValues,
                Math.toIntExact(firstValues.size()) - 1,
                bytes.getBytesRefs(),
                g -> g < firstValues.size() && firstValues.get(g) > 0,
                g -> firstValues.get(g) - 1
            );
$else$
            return ValuesPartitionedState.newIntSplitter(
                breaker,
                nextValues,
                maxGroupId,
                null,
                g -> g <= maxGroupId && hasValue(g),
                g -> $if(float)$Float.floatToIntBits(firstValues.get(g))$else$firstValues.get(g)$endif$
            );
$endif$
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException($if(BytesRef)$bytes$else$seen$endif$, firstValues, nextValues);
        }
    }
}
