/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.IntroSorter;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.ObjectArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.WarningSourceLocation;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

public final class RateDoubleGroupingAggregatorFunction extends AbstractRateGroupingFunction implements GroupingAggregatorFunction {

    public static final class FunctionSupplier implements AggregatorFunctionSupplier {
        private final boolean isRateOverTime;
        private final boolean isDateNanos;
        private final WarningSourceLocation source;

        public FunctionSupplier(boolean isRateOverTime, boolean isDateNanos, WarningSourceLocation source) {
            this.isRateOverTime = isRateOverTime;
            this.isDateNanos = isDateNanos;
            this.source = source;
        }

        @Override
        public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
            throw new UnsupportedOperationException("non-grouping aggregator is not supported");
        }

        @Override
        public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
            return INTERMEDIATE_STATE_DESC;
        }

        @Override
        public AggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
            throw new UnsupportedOperationException("non-grouping aggregator is not supported");
        }

        @Override
        public RateDoubleGroupingAggregatorFunction groupingAggregator(DriverContext driverContext, List<Integer> channels) {
            var warnings = driverContext.createWarnings(source);
            return new RateDoubleGroupingAggregatorFunction(channels, driverContext, isRateOverTime, isDateNanos, warnings);
        }

        @Override
        public boolean groupingSupportsPartitioning(AggregatorMode mode) {
            return mode.isInputPartial();
        }

        @Override
        public String describe() {
            return "rate of double";
        }
    }

    static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
        new IntermediateStateDesc("timestamps", ElementType.LONG),
        new IntermediateStateDesc("values", ElementType.DOUBLE),
        new IntermediateStateDesc("sampleCounts", ElementType.LONG),
        new IntermediateStateDesc("resets", ElementType.DOUBLE)
    );

    private final DoubleRawBuffer rawBuffer;
    private final List<Integer> channels;
    private final DriverContext driverContext;
    private final BigArrays bigArrays;
    private ObjectArray<ReducedState> reducedStates;
    private ObjectArray<DeltaState> deltaStates;

    private final IntervalBuffer intervalBuffer;
    private final boolean isRateOverTime;
    private final double dateFactor;
    private final Warnings warnings;

    public RateDoubleGroupingAggregatorFunction(
        List<Integer> channels,
        DriverContext driverContext,
        boolean isRateOverTime,
        boolean isDateNanos,
        Warnings warnings
    ) {
        super(channels.get(3));
        this.channels = channels;
        this.driverContext = driverContext;
        this.isRateOverTime = isRateOverTime;
        this.bigArrays = driverContext.bigArrays();
        this.dateFactor = isDateNanos ? 1_000_000_000.0 : 1000.0;
        this.warnings = warnings;
        DoubleRawBuffer rawBuffer = null;
        IntervalBuffer intervalBuffer = null;
        try {
            rawBuffer = new DoubleRawBuffer(driverContext.breaker());
            intervalBuffer = new IntervalBuffer(driverContext.breaker());
            this.reducedStates = bigArrays.newObjectArray(256);
            this.deltaStates = bigArrays.newObjectArray(1);
            this.rawBuffer = rawBuffer;
            rawBuffer = null;
            this.intervalBuffer = intervalBuffer;
            intervalBuffer = null;
        } finally {
            Releasables.close(rawBuffer, intervalBuffer);
        }
    }

    /**
     * Returns the raw timestamp channel for debugging group assignments.
     */
    public int timestampChannel() {
        return channels.get(1);
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        // manage nulls via buffers/reducedStates arrays
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        maybeFlushOnNewSlice(page);
        DoubleBlock valuesBlock = page.getBlock(channels.get(0));
        if (valuesBlock.areAllValuesNull()) {
            return new AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {

                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {

                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {

                }

                @Override
                public void close() {

                }
            };
        }
        LongBlock timestampsBlock = page.getBlock(channels.get(1));
        LongVector timestampsVector = timestampsBlock.asVector();
        if (timestampsVector == null) {
            assert false : "expected timestamp vector in time-series aggregation";
            throw new IllegalStateException("expected timestamp vector in time-series aggregation");
        }
        BytesRefBlock temporalityBlock = page.getBlock(channels.get(2));
        TemporalityAccessor temporalityAccessor = TemporalityAccessor.create(temporalityBlock, Temporality.CUMULATIVE);
        LongVector futureMaxTimestamps = ((LongBlock) page.getBlock(channels.get(4))).asVector();
        assert futureMaxTimestamps != null : "expected future max timestamps vector in time-series aggregation";
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                addRawInput(positionOffset, groupIds, valuesBlock, timestampsVector, temporalityAccessor);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                addRawInput(positionOffset, groupIds, valuesBlock, timestampsVector, temporalityAccessor);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                var valuesVector = valuesBlock.asVector();
                if (valuesVector != null) {
                    addRawInput(positionOffset, groupIds, valuesVector, timestampsVector, temporalityAccessor);
                } else {
                    addRawInput(positionOffset, groupIds, valuesBlock, timestampsVector, temporalityAccessor);
                }
            }

            @Override
            public void close() {

            }
        };
    }

    // Note that this path can be executed randomly in tests, not in production
    private void addRawInput(
        int positionOffset,
        IntBlock groups,
        DoubleBlock valueBlock,
        LongVector timestampVector,
        TemporalityAccessor temporalityAccessor
    ) {
        int lastGroup = -1;
        Temporality temporality = null;
        DeltaState deltaState = null;
        int positionCount = groups.getPositionCount();
        for (int p = 0; p < positionCount; p++) {
            if (groups.isNull(p)) {
                continue;
            }
            int valuePosition = p + positionOffset;
            if (valueBlock.isNull(valuePosition)) {
                continue;
            }
            assert valueBlock.getValueCount(valuePosition) == 1 : "expected single-valued block " + valueBlock;
            int groupStart = groups.getFirstValueIndex(p);
            int groupEnd = groupStart + groups.getValueCount(p);
            long timestamp = timestampVector.getLong(valuePosition);
            for (int g = groupStart; g < groupEnd; g++) {
                final int groupId = groups.getInt(g);
                final var value = valueBlock.getDouble(valueBlock.getFirstValueIndex(valuePosition));
                if (lastGroup != groupId) {
                    try {
                        temporality = temporalityAccessor.get(valuePosition);
                    } catch (InvalidTemporalityException e) {
                        warnings.registerException(e);
                        // Set temporality to null to skip all data points in the current group
                        temporality = null;
                    }
                    if (temporality == Temporality.CUMULATIVE) {
                        rawBuffer.prepareForAppend(groupId, 1, timestamp);
                        rawBuffer.appendWithoutResize(timestamp, value);
                    } else if (temporality == Temporality.DELTA) {
                        deltaState = getOrInitializeDeltaState(groupId);
                        deltaState.appendDeltaValue(timestamp, value);
                    }
                    lastGroup = groupId;
                } else {
                    if (temporality == Temporality.CUMULATIVE) {
                        rawBuffer.maybeResizeAndAppend(timestamp, value);
                    } else if (temporality == Temporality.DELTA) {
                        deltaState.appendDeltaValue(timestamp, value);
                    }
                }
            }
        }
    }

    private void addRawInput(
        int positionOffset,
        IntVector groups,
        DoubleBlock valueBlock,
        LongVector timestampVector,
        TemporalityAccessor temporalityAccessor
    ) {
        int positionCount = groups.getPositionCount();
        if (groups.isConstant()) {
            int groupId = groups.getInt(0);
            addSubRange(groupId, positionOffset, positionOffset + positionCount, valueBlock, timestampVector, temporalityAccessor);
        } else {
            int lastGroup = groups.getInt(0);
            int lastPosition = 0;
            for (int p = 1; p < positionCount; p++) {
                int group = groups.getInt(p);
                if (group != lastGroup) {
                    addSubRange(
                        lastGroup,
                        positionOffset + lastPosition,
                        positionOffset + p,
                        valueBlock,
                        timestampVector,
                        temporalityAccessor
                    );
                    lastGroup = group;
                    lastPosition = p;
                }
            }
            addSubRange(
                lastGroup,
                positionOffset + lastPosition,
                positionOffset + positionCount,
                valueBlock,
                timestampVector,
                temporalityAccessor
            );
        }
    }

    private void addRawInput(
        int positionOffset,
        IntVector groups,
        DoubleVector valueVector,
        LongVector timestampVector,
        TemporalityAccessor temporalityAccessor
    ) {
        int positionCount = groups.getPositionCount();
        if (groups.isConstant()) {
            int groupId = groups.getInt(0);
            addSubRange(groupId, positionOffset, positionOffset + positionCount, valueVector, timestampVector, temporalityAccessor);
        } else {
            int lastGroup = groups.getInt(0);
            int lastPosition = 0;
            for (int p = 1; p < positionCount; p++) {
                int group = groups.getInt(p);
                if (group != lastGroup) {
                    addSubRange(
                        lastGroup,
                        positionOffset + lastPosition,
                        positionOffset + p,
                        valueVector,
                        timestampVector,
                        temporalityAccessor
                    );
                    lastGroup = group;
                    lastPosition = p;
                }
            }
            addSubRange(
                lastGroup,
                positionOffset + lastPosition,
                positionOffset + positionCount,
                valueVector,
                timestampVector,
                temporalityAccessor
            );
        }
    }

    private void addSubRange(
        int group,
        int from,
        int to,
        DoubleVector valueVector,
        LongVector timestampVector,
        TemporalityAccessor temporalityAccessor
    ) {
        final Temporality temporality;
        try {
            temporality = temporalityAccessor.get(from);
        } catch (InvalidTemporalityException e) {
            warnings.registerException(e);
            return;
        }
        if (temporality == Temporality.CUMULATIVE) {
            rawBuffer.prepareForAppend(group, to - from, timestampVector.getLong(from));
            rawBuffer.appendRange(from, to, valueVector, timestampVector);
        } else {
            DeltaState state = getOrInitializeDeltaState(group);
            for (int pos = from; pos < to; pos++) {
                state.appendDeltaValue(timestampVector.getLong(pos), valueVector.getDouble(pos));
            }
        }
    }

    private void addSubRange(
        int group,
        int from,
        int to,
        DoubleBlock valueBlock,
        LongVector timestampVector,
        TemporalityAccessor temporalityAccessor
    ) {
        final Temporality temporality;
        try {
            temporality = temporalityAccessor.get(from);
        } catch (InvalidTemporalityException e) {
            warnings.registerException(e);
            return;
        }
        if (temporality == Temporality.CUMULATIVE) {
            rawBuffer.prepareForAppend(group, to - from, timestampVector.getLong(from));
            rawBuffer.appendRange(from, to, valueBlock, timestampVector);
        } else {
            DeltaState state = getOrInitializeDeltaState(group);
            for (int pos = from; pos < to; pos++) {
                if (valueBlock.isNull(pos)) {
                    continue;
                }
                assert valueBlock.getValueCount(pos) == 1 : "expected single-valued block " + valueBlock;
                state.appendDeltaValue(timestampVector.getLong(pos), valueBlock.getDouble(valueBlock.getFirstValueIndex(pos)));
            }
        }
    }

    @Override
    public int intermediateBlockCount() {
        return INTERMEDIATE_STATE_DESC.size();
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groups, Page page) {
        addIntermediateInputBlock(positionOffset, groups, page);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groups, Page page) {
        addIntermediateInputBlock(positionOffset, groups, page);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        LongBlock timestamps = page.getBlock(channels.get(0));
        DoubleBlock values = page.getBlock(channels.get(1));
        assert timestamps.getTotalValueCount() == values.getTotalValueCount() : "timestamps=" + timestamps + "; values=" + values;
        if (values.areAllValuesNull()) {
            return;
        }
        LongVector sampleCounts = ((LongBlock) page.getBlock(channels.get(2))).asVector();
        DoubleVector resets = ((DoubleBlock) page.getBlock(channels.get(3))).asVector();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            int valuePosition = positionOffset + groupPosition;
            long sampleCount = sampleCounts.getLong(valuePosition);
            if (sampleCount == 0) {
                continue;
            }
            int groupId = groups.getInt(groupPosition);
            ReducedState state = getOrInitializeReducedState(groupId);
            state.appendIntervalsFromBlocks(timestamps, values, valuePosition);
            state.samples += sampleCount;
            state.resets += resets.getDouble(valuePosition);
        }
    }

    private DeltaState getOrInitializeDeltaState(int groupId) {
        deltaStates = bigArrays.grow(deltaStates, groupId + 1);
        var state = deltaStates.get(groupId);
        if (state == null) {
            state = new DeltaState();
            deltaStates.set(groupId, state);
        }
        return state;
    }

    private ReducedState getOrInitializeReducedState(int groupId) {
        reducedStates = bigArrays.grow(reducedStates, groupId + 1);
        var state = reducedStates.get(groupId);
        if (state == null) {
            state = new ReducedState();
            reducedStates.set(groupId, state);
        }
        return state;
    }

    private void addIntermediateInputBlock(int positionOffset, IntBlock groups, Page page) {
        assert channels.size() == intermediateBlockCount();
        LongBlock timestamps = page.getBlock(channels.get(0));
        DoubleBlock values = page.getBlock(channels.get(1));
        assert timestamps.getTotalValueCount() == values.getTotalValueCount() : "timestamps=" + timestamps + "; values=" + values;
        if (values.areAllValuesNull()) {
            return;
        }
        LongVector sampleCounts = ((LongBlock) page.getBlock(channels.get(2))).asVector();
        DoubleVector resets = ((DoubleBlock) page.getBlock(channels.get(3))).asVector();
        for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++) {
            int valuePosition = positionOffset + groupPosition;
            long sampleCount = sampleCounts.getLong(valuePosition);
            if (sampleCount == 0) {
                continue;
            }
            if (groups.isNull(groupPosition)) {
                continue;
            }
            int firstGroup = groups.getFirstValueIndex(groupPosition);
            int lastGroup = firstGroup + groups.getValueCount(groupPosition);
            for (int g = firstGroup; g < lastGroup; g++) {
                int groupId = groups.getInt(g);
                ReducedState state = getOrInitializeReducedState(groupId);
                state.appendIntervalsFromBlocks(timestamps, values, valuePosition);
                state.samples += sampleCount;
                state.resets += resets.getDouble(valuePosition);
            }
        }
    }

    @Override
    public GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateIntermediate(
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        if (ctx instanceof TimeSeriesGroupingAggregatorEvaluationContext tsContext) {
            assert assertTimestampsWithinBuckets(selected, tsContext);
            assert assertRawTimestampsWithinBuckets(rawBuffer, tsContext, (long) (dateFactor / 1000.0));
        }
        flushRawBuffers();
        if (ctx instanceof TimeSeriesGroupingAggregatorEvaluationContext tsContext) {
            assert assertTimestampsWithinBuckets(selected, tsContext);
        }
        return this::evaluateIntermediate;
    }

    private void evaluateIntermediate(Block[] blocks, int offset, IntVector selectedInPage) {
        BlockFactory blockFactory = driverContext.blockFactory();
        int positionCount = selectedInPage.getPositionCount();
        try (
            var timestamps = blockFactory.newLongBlockBuilder(positionCount * 2);
            var values = blockFactory.newDoubleBlockBuilder(positionCount * 2);
            var sampleCounts = blockFactory.newLongVectorFixedBuilder(positionCount);
            var resets = blockFactory.newDoubleVectorFixedBuilder(positionCount)
        ) {
            for (int p = 0; p < positionCount; p++) {
                int group = selectedInPage.getInt(p);
                var state = group < reducedStates.size() ? reducedStates.get(group) : null;
                // Do not combine intervals across shards because intervals from different indices may overlap.
                if (state != null && state.samples > 0) {
                    state.writeIntervalsToBlocks(timestamps, values);
                    sampleCounts.appendLong(state.samples);
                    resets.appendDouble(state.resets);
                } else {
                    timestamps.appendLong(0);
                    values.appendDouble(0);
                    sampleCounts.appendLong(0);
                    resets.appendDouble(0);
                }
            }
            blocks[offset] = timestamps.build();
            blocks[offset + 1] = values.build();
            blocks[offset + 2] = sampleCounts.build().asBlock();
            blocks[offset + 3] = resets.build().asBlock();
        }
    }

    @Override
    public void close() {
        Releasables.close(reducedStates, rawBuffer, intervalBuffer, deltaStates);
    }

    void flushRawBuffers() {
        flushCumulativeRawBuffers();
        flushDeltaStates();
    }

    void flushCumulativeRawBuffers() {
        if (rawBuffer.minGroupId > rawBuffer.maxGroupId) {
            return;
        }
        reducedStates = bigArrays.grow(reducedStates, rawBuffer.maxGroupId + 1);
        var flushQueues = rawBuffer.prepareForFlush();
        for (int groupId = flushQueues.minGroupId(); groupId <= flushQueues.maxGroupId(); groupId++) {
            var flushQueue = flushQueues.getFlushQueue(groupId);
            if (flushQueue != null) {
                ReducedState state = reducedStates.get(groupId);
                if (state == null) {
                    state = new ReducedState();
                    reducedStates.set(groupId, state);
                }
                assert groupId >= deltaStates.size() || deltaStates.get(groupId) == null
                    : "group cannot have both delta and cumulative state";
                flushGroup(state, rawBuffer, flushQueue);
            }
        }
        rawBuffer.clearBuffers();
    }

    void flushDeltaStates() {
        for (long groupId = 0; groupId < deltaStates.size(); groupId++) {
            DeltaState delta = deltaStates.getAndSet(groupId, null);
            if (delta == null || delta.samples == 0) {
                continue;
            }
            ReducedState state = getOrInitializeReducedState(Math.toIntExact(groupId));
            // lastValue 0 forces resets to drive the increase; resets already holds the summed deltas
            state.appendInterval(delta.deltaLastTs, 0, delta.deltaFirstTs, delta.deltaFirstValue);
            state.samples += delta.samples;
            state.resets += delta.resets;
        }
    }

    @Override
    public boolean supportPartitioning(AggregatorMode mode) {
        return mode.isInputPartial();
    }

    @Override
    public PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
        if (rawBuffer.sliceCount > 0 || rawBuffer.timestamps.size() > 0) {
            throw new IllegalStateException("can't partition rate raw buffer");
        }
        assert assertNoDeltaStates();
        return new RatePartitionSplitter(breaker);
    }

    private boolean assertNoDeltaStates() {
        for (long groupId = 0; groupId < deltaStates.size(); groupId++) {
            assert deltaStates.get(groupId) == null : "unflushed delta samples for group " + groupId;
        }
        return true;
    }

    @Override
    public void combinePartition(PartitionedState source, int partition, boolean appendOnly, int[] dstIds, int length) {
        final RatePartition src = ((RatePartitionedState) source).partitions[partition];
        int interval = 0;
        for (int i = 0; i < length; i++) {
            final int count = src.intervalCounts[i];
            if (src.samples[i] == 0) {
                assert count == 0;
                continue;
            }
            ReducedState state = getOrInitializeReducedState(dstIds[i]);
            state.samples += src.samples[i];
            state.resets += src.resets[i];
            state.appendIntervals(src.intervalTs, src.intervalValues, interval, count);
            interval += count;
        }
    }

    static long arrayBytes(int length, int bytesPerElement) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) bytesPerElement * length);
    }

    static final class RatePartition {
        static final long BASE_RAM_USAGE = RamUsageEstimator.shallowSizeOf(RatePartition.class);
        long[] samples;
        double[] resets;
        int[] intervalCounts;
        long[] intervalTs;
        double[] intervalValues;
        int numIntervals;

        RatePartition(int keys) {
            samples = new long[keys];
            resets = new double[keys];
            intervalCounts = new int[keys];
            intervalTs = new long[keys * 2];
            intervalValues = new double[keys * 2];
        }

        static long keyBytes(int keys) {
            return arrayBytes(keys, Long.BYTES) + arrayBytes(keys, Double.BYTES) + arrayBytes(keys, Integer.BYTES);
        }

        static long intervalBytes(int slots) {
            return arrayBytes(slots, Long.BYTES) + arrayBytes(slots, Double.BYTES);
        }

        long bytes() {
            return BASE_RAM_USAGE + keyBytes(samples.length) + intervalBytes(intervalTs.length);
        }
    }

    static final class RatePartitionedState implements PartitionedState {
        static final long BASE_RAM_USAGE = RamUsageEstimator.shallowSizeOf(RatePartitionedState.class) + arrayBytes(
            NUM_PARTITIONS,
            RamUsageEstimator.NUM_BYTES_OBJECT_REF
        );
        final RatePartition[] partitions = new RatePartition[NUM_PARTITIONS];

        RatePartitionedState(int partitionSize) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                partitions[p] = new RatePartition(partitionSize);
            }
        }

        @Override
        public boolean hasAllValues(int partition) {
            return false;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            if (partitions[partition] != null) {
                breaker.addWithoutBreaking(-partitions[partition].bytes());
                partitions[partition] = null;
            }
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long usedBytes = BASE_RAM_USAGE;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                if (partitions[p] != null) {
                    usedBytes += partitions[p].bytes();
                    partitions[p] = null;
                }
            }
            breaker.addWithoutBreaking(-usedBytes);
        }
    }

    private final class RatePartitionSplitter implements PartitionSplitter {
        private final CircuitBreaker breaker;
        private RatePartitionedState state;

        RatePartitionSplitter(CircuitBreaker breaker) {
            this.breaker = breaker;
            final int numGroups = Math.toIntExact(reducedStates.size());
            final int partitionSize = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(numGroups, NUM_PARTITIONS)), Long.BYTES);
            final long partitionBytes = RatePartition.BASE_RAM_USAGE + RatePartition.keyBytes(partitionSize) + RatePartition.intervalBytes(
                partitionSize * 2
            );
            breaker.addEstimateBytesAndMaybeBreak(
                RatePartitionedState.BASE_RAM_USAGE + NUM_PARTITIONS * partitionBytes,
                "RateDoubleGroupingAggregatorFunction#partition"
            );
            state = new RatePartitionedState(partitionSize);
            assert state.partitions[0].bytes() == partitionBytes;
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final int offset = partitionOffsets[p];
                final RatePartition dst = state.partitions[p];
                if (dst.samples.length < offset + count) {
                    growKeys(dst, offset + count);
                }
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    final ReducedState src = id < reducedStates.size() ? reducedStates.get(id) : null;
                    if (src == null || src.samples == 0) {
                        continue;
                    }
                    dst.samples[offset + i] = src.samples;
                    dst.resets[offset + i] = src.resets;
                    dst.intervalCounts[offset + i] = src.intervals.length;
                    int slot = dst.numIntervals * 2;
                    final int end = slot + src.intervals.length * 2;
                    if (dst.intervalTs.length < end) {
                        growIntervals(dst, end);
                    }
                    for (int intervalId : src.intervals) {
                        dst.intervalTs[slot] = intervalBuffer.lastTs(intervalId);
                        dst.intervalValues[slot] = intervalBuffer.lastValue(intervalId);
                        dst.intervalTs[slot + 1] = intervalBuffer.firstTs(intervalId);
                        dst.intervalValues[slot + 1] = intervalBuffer.firstValue(intervalId);
                        slot += 2;
                    }
                    dst.numIntervals += src.intervals.length;
                }
            }
        }

        private void growKeys(RatePartition dst, int minLength) {
            final int oldLength = dst.samples.length;
            final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(RatePartition.keyBytes(newLength), "RateDoubleGroupingAggregatorFunction#partition");
            dst.samples = Arrays.copyOf(dst.samples, newLength);
            dst.resets = Arrays.copyOf(dst.resets, newLength);
            dst.intervalCounts = Arrays.copyOf(dst.intervalCounts, newLength);
            breaker.addWithoutBreaking(-RatePartition.keyBytes(oldLength));
        }

        private void growIntervals(RatePartition dst, int minLength) {
            final int oldLength = dst.intervalTs.length;
            final int newLength = ArrayUtil.oversize(minLength, Long.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(RatePartition.intervalBytes(newLength), "RateDoubleGroupingAggregatorFunction#partition");
            dst.intervalTs = Arrays.copyOf(dst.intervalTs, newLength);
            dst.intervalValues = Arrays.copyOf(dst.intervalValues, newLength);
            breaker.addWithoutBreaking(-RatePartition.intervalBytes(oldLength));
        }

        @Override
        public RatePartitionedState finish() {
            final RatePartitionedState result = state;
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

    static final class DoubleRawBuffer extends RawBuffer {
        private final DoubleBuffer values;

        DoubleRawBuffer(CircuitBreaker breaker) {
            super(breaker);
            boolean success = false;
            try {
                this.values = new DoubleBuffer(breaker, PAGE_SIZE);
                success = true;
            } finally {
                if (success == false) {
                    close();
                }
            }
        }

        void append(int groupId, long timestamp, double value) {
            prepareForAppend(groupId, 1, timestamp);
            appendWithoutResize(timestamp, value);
        }

        long timestamp(int position) {
            return timestamps.get(position);
        }

        double value(int position) {
            return values.get(position);
        }

        void prepareForAppend(int groupId, int count, long firstTimestamp) {
            prepareSlicesOnly(groupId, firstTimestamp);
            int newSize = timestamps.size() + count;
            timestamps.ensureCapacity(newSize);
            values.ensureCapacity(newSize);
        }

        void appendWithoutResize(long timestamp, double value) {
            timestamps.append(timestamp);
            values.append(value);
        }

        void maybeResizeAndAppend(long timestamp, double value) {
            timestamps.ensureCapacity(timestamps.size() + 1);
            values.ensureCapacity(values.size() + 1);
            appendWithoutResize(timestamp, value);
        }

        void appendRange(int fromPosition, int toPosition, DoubleVector valueVector, LongVector timestampVector) {
            int count = toPosition - fromPosition;
            timestamps.appendRange(timestampVector, fromPosition, count);
            values.appendRange(valueVector, fromPosition, count);
        }

        void appendRange(int fromPosition, int toPosition, DoubleBlock valueBlock, LongVector timestampVector) {
            for (int p = fromPosition; p < toPosition; p++) {
                if (valueBlock.isNull(p)) {
                    continue;
                }
                assert valueBlock.getValueCount(p) == 1 : "expected single-valued block " + valueBlock;
                timestamps.append(timestampVector.getLong(p));
                values.append(valueBlock.getDouble(p));
            }
        }

        @Override
        void clearBuffers() {
            timestamps.clear();
            values.clear();
        }

        @Override
        public void close() {
            Releasables.close(values, super::close);
        }
    }

    void flushGroup(ReducedState state, DoubleRawBuffer buffer, FlushQueue flushQueue) {
        var timestamps = buffer.timestamps;
        var values = buffer.values;
        if (flushQueue.valueCount == 1) {
            state.samples++;
            long t = timestamps.get(flushQueue.top().start);
            var v = values.get(flushQueue.top().start);
            state.appendInterval(t, v, t, v);
            return;
        }
        // first
        final long lastTimestamp;
        final double lastValue;
        Slice top;
        {
            top = flushQueue.top();
            int position = top.next();
            lastTimestamp = timestamps.get(position);
            lastValue = values.get(position);
            if (top.exhausted()) {
                flushQueue.pop();
                top = flushQueue.top();
            } else {
                top = flushQueue.updateTop();
            }
        }
        var prevValue = lastValue;
        long secondNextTimestamp = flushQueue.secondNextTimestamp();
        while (flushQueue.size() > 1) {
            // If the last timestamp is greater than the maximum timestamp of the next two candidate slices,
            // there is no overlap with subsequent slices, so batch merging can be performed without comparing
            // timestamps from the buffer.
            if (top.lastTimestamp() > secondNextTimestamp) {
                for (int p = top.start; p < top.end; p++) {
                    var val = values.get(p);
                    if (val > prevValue) {
                        state.resets += val;
                    }
                    prevValue = val;
                }
                flushQueue.pop();
                top = flushQueue.top();
                secondNextTimestamp = flushQueue.secondNextTimestamp();
                continue;
            }
            var val = values.get(top.next());
            if (val > prevValue) {
                state.resets += val;
            }
            prevValue = val;
            if (top.exhausted()) {
                flushQueue.pop();
                top = flushQueue.top();
                secondNextTimestamp = flushQueue.secondNextTimestamp();
            } else if (top.nextTimestamp < secondNextTimestamp) {
                top = flushQueue.updateTop();
                secondNextTimestamp = flushQueue.secondNextTimestamp();
            }
        }
        // last slice
        top = flushQueue.top();
        for (int p = top.start; p < top.end; p++) {
            var val = values.get(p);
            if (val > prevValue) {
                state.resets += val;
            }
            prevValue = val;
        }
        state.samples += flushQueue.valueCount;
        state.appendInterval(lastTimestamp, lastValue, timestamps.get(top.end - 1), prevValue);
    }

    @Override
    public GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateFinal(
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        flushRawBuffers();
        for (int p = 0; p < selected.getPositionCount(); p++) {
            int group = selected.getInt(p);
            var state = group < reducedStates.size() ? reducedStates.get(group) : null;
            if (state != null && state.samples > 1) {
                state.combineIntervals();
            }
        }
        if (ctx instanceof TimeSeriesGroupingAggregatorEvaluationContext tsContext) {
            tsContext.computeAdjacentGroupIds();
            // https://github.com/elastic/elasticsearch/issues/152758
            assert assertTimestampsWithinBuckets(selected, tsContext);
        }
        return (blocks, offset, selectedInPage) -> evaluateFinal(blocks, offset, selectedInPage, ctx);
    }

    private void evaluateFinal(Block[] blocks, int offset, IntVector selectedInPage, GroupingAggregatorEvaluationContext ctx) {
        BlockFactory blockFactory = driverContext.blockFactory();
        int positionCount = selectedInPage.getPositionCount();
        try (var rates = blockFactory.newDoubleBlockBuilder(positionCount)) {
            for (int p = 0; p < positionCount; p++) {
                int group = selectedInPage.getInt(p);
                var state = group < reducedStates.size() ? reducedStates.get(group) : null;

                final double rate;
                if (state == null || state.samples == 0) {
                    rate = Double.NaN;
                } else if (ctx instanceof TimeSeriesGroupingAggregatorEvaluationContext tsContext) {
                    rate = computeRate(group, state, tsContext, isRateOverTime, dateFactor);
                } else {
                    rate = computeRateWithoutExtrapolate(state, isRateOverTime, dateFactor);
                }

                if (Double.isNaN(rate)) {
                    rates.appendNull();
                } else {
                    rates.appendDouble(rate);
                }
            }
            blocks[offset] = rates.build();
        }
    }

    /**
     * Verifies that every non-empty group's raw timestamps fall within the group's time bucket range.
     * Called before any {@link #computeRate} invocation so that a mis-bucketed point is detected
     * before it poisons the adjacent-group interpolation.
     */
    private boolean assertTimestampsWithinBuckets(IntVector selected, TimeSeriesGroupingAggregatorEvaluationContext tsContext) {
        for (int p = 0; p < selected.getPositionCount(); p++) {
            int group = selected.getInt(p);
            var state = group < reducedStates.size() ? reducedStates.get(group) : null;
            if (state == null || state.samples == 0) {
                continue;
            }
            long bucketStart = tsContext.rangeStartInMillis(group) * (long) (dateFactor / 1000.0);
            long bucketEnd = tsContext.rangeEndInMillis(group) * (long) (dateFactor / 1000.0);
            for (int intervalId : state.intervals) {
                long firstTs = intervalBuffer.firstTs(intervalId);
                long lastTs = intervalBuffer.lastTs(intervalId);
                assert firstTs >= bucketStart
                    : describeMisbucketedGroup("firstTs " + firstTs + " is before bucket start", group, state, bucketStart, bucketEnd);
                assert lastTs <= bucketEnd
                    : describeMisbucketedGroup("lastTs " + lastTs + " is after bucket end", group, state, bucketStart, bucketEnd);
            }
        }
        return true;
    }

    /**
     * Describes a group whose raw timestamps escaped its time bucket, listing every interval the group holds.
     * The breakdown tells the two possible causes apart: a single interval spanning several buckets points at the
     * raw-input buffering on the data node, while an extra interval sitting entirely in another bucket points at an
     * intermediate state that was merged into the wrong group.
     */
    private String describeMisbucketedGroup(String problem, int group, ReducedState state, long bucketStart, long bucketEnd) {
        StringBuilder sb = new StringBuilder(problem);
        sb.append(" for group ").append(group);
        sb.append("; bucket=[").append(bucketStart).append(", ").append(bucketEnd).append(']');
        sb.append(", bucketWidth=").append(bucketEnd - bucketStart);
        sb.append(", samples=").append(state.samples);
        sb.append(", resets=").append(state.resets);
        // combineIntervals, which sorts the intervals so first*()/last*() are meaningful, only runs for samples > 1
        sb.append(", combined=").append(state.samples > 1);
        sb.append(", intervals=").append(state.intervals.length).append('[');
        for (int i = 0; i < state.intervals.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            int intervalId = state.intervals[i];
            long firstTs = intervalBuffer.firstTs(intervalId);
            long lastTs = intervalBuffer.lastTs(intervalId);
            sb.append("{id=").append(intervalId);
            sb.append(", firstTs=").append(firstTs).append(", firstValue=").append(intervalBuffer.firstValue(intervalId));
            sb.append(", lastTs=").append(lastTs).append(", lastValue=").append(intervalBuffer.lastValue(intervalId));
            // offsets are relative to bucketStart, so an in-bucket interval has 0 <= firstTsOffset <= lastTsOffset <= bucketWidth
            sb.append(", firstTsOffset=").append(firstTs - bucketStart).append(", lastTsOffset=").append(lastTs - bucketStart);
            sb.append('}');
        }
        return sb.append(']').toString();
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(getClass().getSimpleName()).append("[");
        sb.append("channels=").append(channels);
        sb.append("]");
        return sb.toString();
    }

    static final class IntervalBuffer implements Releasable {

        // Each interval occupies two consecutive slots: slot 2*intervalId stores the last (most recent)
        // timestamp/value pair, slot 2*intervalId+1 stores the first (oldest) timestamp/value pair.
        private final LongBuffer timestamps;
        private final DoubleBuffer values;

        IntervalBuffer(CircuitBreaker cb) {
            LongBuffer timestamps = null;
            DoubleBuffer values = null;
            boolean success = false;
            try {
                timestamps = new LongBuffer(cb, PAGE_SIZE);
                values = new DoubleBuffer(cb, PAGE_SIZE);
                success = true;
            } finally {
                if (success == false) {
                    Releasables.close(timestamps, values);
                }
            }
            this.timestamps = timestamps;
            this.values = values;
        }

        int count() {
            return timestamps.size() / 2;
        }

        long lastTs(int intervalId) {
            return timestamps.get(2 * intervalId);
        }

        double lastValue(int intervalId) {
            return values.get(2 * intervalId);
        }

        long firstTs(int intervalId) {
            return timestamps.get(2 * intervalId + 1);
        }

        double firstValue(int intervalId) {
            return values.get(2 * intervalId + 1);
        }

        int appendInterval(long lastTs, double lastValue, long firstTs, double firstValue) {
            int id = count();
            timestamps.ensureCapacity(timestamps.size() + 2);
            values.ensureCapacity(values.size() + 2);
            timestamps.append(lastTs);
            values.append(lastValue);
            timestamps.append(firstTs);
            values.append(firstValue);
            return id;
        }

        int appendIntervals(long[] ts, double[] vs, int fromInterval, int count) {
            final int from = fromInterval * 2;
            final int n = count * 2;
            timestamps.ensureCapacity(timestamps.size() + n);
            values.ensureCapacity(values.size() + n);
            final int firstId = count();
            for (int i = from; i < from + n; i++) {
                timestamps.append(ts[i]);
                values.append(vs[i]);
            }
            return firstId;
        }

        int appendIntervalsFromBlocks(LongBlock ts, DoubleBlock vs, int position) {
            int tsFirst = ts.getFirstValueIndex(position);
            int vsFirst = vs.getFirstValueIndex(position);
            int valueCount = ts.getValueCount(position);

            assert valueCount % 2 == 0 : "expected even number of values for intervals, got " + valueCount + " in " + ts;

            timestamps.ensureCapacity(timestamps.size() + valueCount);
            values.ensureCapacity(values.size() + valueCount);

            int firstId = count();
            for (int i = 0; i < valueCount; i += 2) {
                timestamps.append(ts.getLong(tsFirst + i));
                values.append(vs.getDouble(vsFirst + i));
                timestamps.append(ts.getLong(tsFirst + i + 1));
                values.append(vs.getDouble(vsFirst + i + 1));
            }
            return firstId;
        }

        @Override
        public void close() {
            Releasables.close(timestamps, values);
        }
    }

    final class ReducedState {
        private static final int[] EMPTY_INTERVALS = new int[0];
        long samples;
        double resets;
        // Points to offsets into IntervalBuffer for the intervals belonging to this group
        // Once sorted (after calling combineIntervals()), the intervals will be stored in reverse chronological order (highest timestamp
        // first)
        int[] intervals = EMPTY_INTERVALS;

        void appendInterval(long lastTs, double lastValue, long firstTs, double firstValue) {
            // growExact is deliberate: each shard contributes at most one interval per group, so this
            // array almost never grows beyond one or two entries. growExact avoids over-allocating
            // capacity that would be wasted per group. TODO: benchmark in isolation and switch to
            // grow() if real-world interval counts turn out larger than expected.
            int currentSize = intervals.length;
            this.intervals = ArrayUtil.growExact(intervals, currentSize + 1);
            this.intervals[currentSize] = intervalBuffer.appendInterval(lastTs, lastValue, firstTs, firstValue);
        }

        void appendIntervals(long[] ts, double[] vs, int fromInterval, int count) {
            int firstIntervalId = intervalBuffer.appendIntervals(ts, vs, fromInterval, count);
            int currentSize = intervals.length;
            intervals = ArrayUtil.growExact(intervals, currentSize + count);
            for (int i = 0; i < count; i++) {
                intervals[currentSize++] = firstIntervalId + i;
            }
        }

        void appendIntervalsFromBlocks(LongBlock ts, DoubleBlock vs, int position) {
            int intervalCount = ts.getValueCount(position) / 2;
            int firstIntervalId = intervalBuffer.appendIntervalsFromBlocks(ts, vs, position);
            int currentSize = intervals.length;
            intervals = ArrayUtil.growExact(intervals, currentSize + intervalCount);
            for (int i = 0; i < intervalCount; i++) {
                intervals[currentSize++] = firstIntervalId + i;
            }
        }

        void writeIntervalsToBlocks(LongBlock.Builder timestamps, DoubleBlock.Builder values) {
            timestamps.beginPositionEntry();
            values.beginPositionEntry();
            for (int intervalId : intervals) {
                timestamps.appendLong(intervalBuffer.lastTs(intervalId));
                timestamps.appendLong(intervalBuffer.firstTs(intervalId));
                values.appendDouble(intervalBuffer.lastValue(intervalId));
                values.appendDouble(intervalBuffer.firstValue(intervalId));
            }
            timestamps.endPositionEntry();
            values.endPositionEntry();
        }

        void combineIntervals() {
            // Sort the intervals by the lastTs (most recent first) for the final evaluation
            sortIntervals();
            for (int i = 1; i < intervals.length; i++) {
                int next = intervals[i - 1]; // reversed
                int prev = intervals[i];
                if (intervalBuffer.lastValue(prev) > intervalBuffer.firstValue(next)) {
                    resets += intervalBuffer.lastValue(prev);
                }
            }
        }

        private void sortIntervals() {
            new IntroSorter() {

                long pivotTs;

                @Override
                protected void setPivot(int i) {
                    pivotTs = intervalBuffer.lastTs(intervals[i]);
                }

                @Override
                protected int comparePivot(int j) {
                    // want most recent first
                    return Long.compare(intervalBuffer.lastTs(intervals[j]), pivotTs);
                }

                @Override
                protected int compare(int i, int j) {
                    // want most recent first
                    return Long.compare(intervalBuffer.lastTs(intervals[j]), intervalBuffer.lastTs(intervals[i]));
                }

                @Override
                protected void swap(int i, int j) {
                    int tmp = intervals[i];
                    intervals[i] = intervals[j];
                    intervals[j] = tmp;
                }

            }.sort(0, intervals.length);
        }

        long lastTs() {
            return intervalBuffer.lastTs(intervals[0]);
        }

        double lastValue() {
            return intervalBuffer.lastValue(intervals[0]);
        }

        long firstTs() {
            return intervalBuffer.firstTs(intervals[intervals.length - 1]);
        }

        double firstValue() {
            return intervalBuffer.firstValue(intervals[intervals.length - 1]);
        }
    }

    final class DeltaState {
        long samples;
        double resets;
        long deltaFirstTs = Long.MAX_VALUE;
        double deltaFirstValue;
        long deltaLastTs = Long.MIN_VALUE;

        void appendDeltaValue(long timestamp, double value) {
            samples++;
            resets += value;
            deltaLastTs = Math.max(deltaLastTs, timestamp);
            if (timestamp < deltaFirstTs) {
                deltaFirstTs = timestamp;
                deltaFirstValue = value;
            }
        }
    }

    private double computeRateWithoutExtrapolate(ReducedState state, boolean isRateOverTime, double dateFactor) {
        if (state.samples < 2) {
            return Double.NaN;
        }
        final long firstTS = state.firstTs();
        final long lastTS = state.lastTs();
        double firstValue = state.firstValue();
        double lastValue = state.lastValue() + state.resets;
        if (isRateOverTime) {
            return (lastValue - firstValue) * dateFactor / (lastTS - firstTS);
        } else {
            return lastValue - firstValue;
        }
    }

    private int findPreviousGroupWithSamples(int group, TimeSeriesGroupingAggregatorEvaluationContext context) {
        int candidate = context.previousGroupId(group);
        // the previous group for this TSID is not guaranteed to have values for our metric
        // It might exist due to another metric which is part of the same query
        // so we have to look back further in case it has no values
        // This is an edge case though, typically this loop exits in the first iteration
        while (AbstractRateGroupingFunction.isPreviousGroupWithinLookback(context, candidate, group)) {
            ReducedState state = candidate < reducedStates.size() ? reducedStates.get(candidate) : null;
            if (state != null && state.samples > 0) {
                return candidate;
            }
            candidate = context.previousGroupId(candidate);
        }
        return -1;
    }

    private int findNextGroupWithSamples(int group, TimeSeriesGroupingAggregatorEvaluationContext context) {
        int candidate = context.nextGroupId(group);
        // See findPreviousGroupWithSamples for why the loop is needed
        while (AbstractRateGroupingFunction.isNextGroupWithinLookback(context, group, candidate)) {
            ReducedState state = candidate < reducedStates.size() ? reducedStates.get(candidate) : null;
            if (state != null && state.samples > 0) {
                return candidate;
            }
            candidate = context.nextGroupId(candidate);
        }
        return -1;
    }

    /**
     * Computes the rate for a given group by interpolating boundary values with adjacent groups,
     * or extrapolating values at the time bucket boundaries.
     */
    private double computeRate(
        int group,
        ReducedState state,
        TimeSeriesGroupingAggregatorEvaluationContext tsContext,
        boolean isRateOverTime,
        double dateFactor
    ) {
        final double tbucketStart = tsContext.rangeStartInMillis(group) / 1000.0;
        final double tbucketEnd = tsContext.rangeEndInMillis(group) / 1000.0;
        final double firstValue;
        final double lastValue;
        double firstTsSec = tbucketStart;
        double lastTsSec = tbucketEnd;

        int previousGroupId = findPreviousGroupWithSamples(group, tsContext);
        ReducedState previousState = previousGroupId >= 0 ? reducedStates.get(previousGroupId) : null;
        if (previousState == null) {
            if (state.samples == 1) {
                firstTsSec = state.firstTs() / dateFactor;
                firstValue = state.firstValue();
            } else {
                firstValue = extrapolateToBoundary(state, tbucketStart, tbucketEnd, dateFactor, true);
            }
        } else {
            long previousBucketEnd = tsContext.rangeEndInMillis(previousGroupId);
            long currentBucketStart = tsContext.rangeStartInMillis(group);
            firstTsSec = AbstractRateGroupingFunction.interpolationBoundaryInSeconds(previousBucketEnd, currentBucketStart);
            firstValue = interpolateBetweenStates(previousState, state, firstTsSec, dateFactor, true);
        }

        int nextGroupId = findNextGroupWithSamples(group, tsContext);
        ReducedState nextState = nextGroupId >= 0 ? reducedStates.get(nextGroupId) : null;
        if (nextState == null) {
            if (state.samples == 1) {
                lastTsSec = state.lastTs() / dateFactor;
                lastValue = state.lastValue() + state.resets;
            } else {
                lastValue = extrapolateToBoundary(state, tbucketStart, tbucketEnd, dateFactor, false);
            }
        } else {
            long currentBucketEnd = tsContext.rangeEndInMillis(group);
            long nextBucketStart = tsContext.rangeStartInMillis(nextGroupId);
            lastTsSec = AbstractRateGroupingFunction.interpolationBoundaryInSeconds(currentBucketEnd, nextBucketStart);
            lastValue = interpolateBetweenStates(state, nextState, lastTsSec, dateFactor, false) + state.resets;
        }

        if (lastTsSec == firstTsSec) {
            // Check for the case where there is only one sample in state, right at the lower boundary
            // of the time bucket towards a non-empty adjacent state.
            // In this case we want to have a result value as the time bucket is not empty,
            // but we already included the increase in the previous time bucket.
            // Therefore, we return the last seen rate of the previous time bucket for rate and zero for increase
            if (state.samples == 1) {
                if (previousState != null) {
                    assert nextState == null;
                    assert state.lastTs() == firstTsSec * dateFactor : firstTsSec + ":" + state.lastTs();
                    if (isRateOverTime) {
                        final double startTs = previousState.lastTs() / dateFactor;
                        final double delta = deltaBetweenStates(previousState, state, dateFactor);
                        return delta / (firstTsSec - startTs);
                    } else {
                        return 0.0;
                    }
                }
            }
            return Double.NaN;
        }
        final double increase = lastValue - firstValue;
        return (isRateOverTime) ? increase / (lastTsSec - firstTsSec) : increase;
    }

    /**
     * Credit to PromQL for this extrapolation algorithm:
     * If samples are close enough to the rangeStart and rangeEnd, we extrapolate the rate all the way to the boundary in question.
     * "Close enough" is defined as "up to 10% more than the average duration between samples within the range".
     * Essentially, we assume a more or less regular spacing between samples. If we don't see a sample where we would expect one,
     * we assume the series does not cover the whole range but starts and/or ends within the range.
     * We still extrapolate the rate in this case, but not all the way to the boundary, only by half of the average duration between
     * samples (which is our guess for where the series actually starts or ends).
     */
    private double extrapolateToBoundary(
        ReducedState state,
        double tbucketStart,
        double tbucketEnd,
        double dateFactor,
        boolean isLowerBoundary
    ) {
        final double startTs = state.firstTs() / dateFactor;
        final double startValue = state.firstValue();
        final double endTs = state.lastTs() / dateFactor;
        final double endValue = state.lastValue() + state.resets;
        final double sampleTsSec = endTs - startTs;
        final double averageSampleInterval = sampleTsSec / state.samples;
        final double slope = (endValue - startValue) / sampleTsSec;

        if (isLowerBoundary) {
            double startGapSec = startTs - tbucketStart;
            if (startGapSec > 0) {
                if (startGapSec > averageSampleInterval * 1.1) {
                    startGapSec = averageSampleInterval / 2.0;
                }
                return Math.max(0.0, startValue - startGapSec * slope);
            }
            return startValue;
        } else {
            double endGapSec = tbucketEnd - endTs;
            if (endGapSec > 0) {
                if (endGapSec > averageSampleInterval * 1.1) {
                    endGapSec = averageSampleInterval / 2.0;
                }
                return endValue + endGapSec * slope;
            }
            return endValue;
        }
    }

    /**
     * Interpolates the value at {@code boundary} between two states.
     *
     * The logic detects counter resets across the boundary, with interpolation using the last value instead of the
     * value delta to produce correct results.
     */
    private double interpolateBetweenStates(
        ReducedState lowerState,
        ReducedState upperState,
        double boundary,
        double dateFactor,
        boolean isLowerBoundary
    ) {
        final double startValue = lowerState.lastValue();
        final double startTs = lowerState.lastTs() / dateFactor;
        final double endValue = upperState.firstValue();
        final double endTs = upperState.firstTs() / dateFactor;
        assert startTs < endTs : "expected startTs < endTs, got " + startTs + " < " + endTs;
        assert startTs <= boundary : startTs + " <= " + boundary;
        assert boundary <= endTs : boundary + " <= " + endTs;
        final double delta = deltaBetweenStates(lowerState, upperState, dateFactor);
        final double slope = delta / (endTs - startTs);
        final double baseValue = isLowerBoundary && endValue < startValue ? 0 : startValue;
        return baseValue + slope * (boundary - startTs);
    }

    private double deltaBetweenStates(ReducedState lowerState, ReducedState upperState, double dateFactor) {
        final double startValue = lowerState.lastValue();
        final double endValue = upperState.firstValue();

        // If the end value is smaller than the start value, a counter reset occurred.
        // In this case, the delta is considered equal to the end value.
        return (endValue >= startValue) ? endValue - startValue : endValue;
    }
}
