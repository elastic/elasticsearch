/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * Runs several {@code LAST(value, sort)} aggregations that share one sort column as one aggregator.
 * <p>
 * {@code AllLastBytesRefByLongAggregator.GroupingState} decides whether a row replaces the kept row from the
 * sort value only, never from the value, so every {@code LAST} over the same sort keeps the same row. This
 * picks the row once and only touches the values when a row wins, instead of comparing once per aggregation.
 * The intermediate state is exactly the state of the separate aggregations, in their order, so the later
 * phases merge them as usual.
 * </p>
 * <p>
 * It covers {@code BytesRef} values sorted by {@code long}, and only the phase that reads raw rows.
 * </p>
 */
public final class FusedLastBytesRefByLongGroupingAggregatorFunction implements GroupingAggregatorFunction {

    private final List<Integer> valueChannels;
    private final int sortChannel;
    private final AllLastBytesRefByLongAggregator.GroupingState[] states;
    private final DriverContext driverContext;
    /** The highest group id collected. Every state collects the same rows, so it is each state's too. */
    private int maxGroupId = -1;

    /**
     * @param channels the value channels, one per fused {@code LAST}, followed by the shared sort channel
     */
    FusedLastBytesRefByLongGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext) {
        if (channels.size() < 3) {
            throw new IllegalArgumentException("fusing LAST needs at least two values and a sort channel, got " + channels);
        }
        this.valueChannels = List.copyOf(channels.subList(0, channels.size() - 1));
        this.sortChannel = channels.get(channels.size() - 1);
        this.driverContext = driverContext;
        this.states = new AllLastBytesRefByLongAggregator.GroupingState[valueChannels.size()];
        boolean success = false;
        try {
            for (int i = 0; i < states.length; i++) {
                states[i] = AllLastBytesRefByLongAggregator.initGrouping(driverContext);
            }
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(states);
            }
        }
    }

    /**
     * The intermediate state of {@code count} separate {@code LAST} aggregations, in order.
     */
    public static List<IntermediateStateDesc> intermediateStateDesc(int count) {
        List<IntermediateStateDesc> desc = new ArrayList<>(count * 4);
        for (int i = 0; i < count; i++) {
            desc.addAll(AllLastBytesRefByLongGroupingAggregatorFunction.intermediateStateDesc());
        }
        return desc;
    }

    @Override
    public int intermediateBlockCount() {
        return states.length * AllLastBytesRefByLongGroupingAggregatorFunction.intermediateStateDesc().size();
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        BytesRefBlock[] values = new BytesRefBlock[states.length];
        boolean mayHaveNulls = false;
        for (int i = 0; i < states.length; i++) {
            values[i] = page.getBlock(valueChannels.get(i));
            mayHaveNulls |= values[i].mayHaveNulls();
        }
        LongBlock sort = page.getBlock(sortChannel);
        if (mayHaveNulls || sort.mayHaveNulls()) {
            for (AllLastBytesRefByLongAggregator.GroupingState state : states) {
                state.enableGroupIdTracking(seenGroupIds);
            }
        }
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                addBlock(positionOffset, groupIds, values, sort);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                addBlock(positionOffset, groupIds, values, sort);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                for (int p = 0; p < groupIds.getPositionCount(); p++) {
                    collect(groupIds.getInt(p), p + positionOffset, values, sort);
                }
            }

            @Override
            public void close() {}
        };
    }

    private void addBlock(int positionOffset, IntBlock groupIds, BytesRefBlock[] values, LongBlock sort) {
        for (int p = 0; p < groupIds.getPositionCount(); p++) {
            if (groupIds.isNull(p)) {
                continue;
            }
            int start = groupIds.getFirstValueIndex(p);
            int end = start + groupIds.getValueCount(p);
            for (int g = start; g < end; g++) {
                collect(groupIds.getInt(g), p + positionOffset, values, sort);
            }
        }
    }

    private void collect(int group, int position, BytesRefBlock[] values, LongBlock sort) {
        boolean sortPresent = sort.isNull(position) == false;
        long sortValue = sortPresent ? sortValue(position, sort) : 0L;
        if (wins(group, sortPresent, sortValue) == false) {
            return;
        }
        for (int i = 0; i < states.length; i++) {
            states[i].collectValue(group, sortPresent, sortValue, position, values[i]);
        }
        maxGroupId = Math.max(maxGroupId, group);
    }

    /**
     * Whether a row replaces the row kept for {@code group}, as {@code AllLastBytesRefByLongAggregator.GroupingState}
     * decides it: a group not collected yet, a non-null sort value against a null one, or a greater sort value.
     * Ties keep the row seen first. Every state holds the same rows, so asking the first one is enough.
     */
    private boolean wins(int group, boolean sortPresent, long sortValue) {
        AllLastBytesRefByLongAggregator.GroupingState state = states[0];
        return group > maxGroupId
            || state.hasValue(group) == false
            || (sortPresent && state.nullKey(group))
            || (sortPresent && sortValue > state.key(group));
    }

    /** The sort value of a row: {@code LAST} sorts a multi-valued sort by its greatest value. */
    private static long sortValue(int position, LongBlock sort) {
        int first = sort.getFirstValueIndex(position);
        int end = first + sort.getValueCount(position);
        long max = sort.getLong(first);
        for (int i = first + 1; i < end; i++) {
            max = Math.max(max, sort.getLong(i));
        }
        return max;
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        for (AllLastBytesRefByLongAggregator.GroupingState state : states) {
            state.enableGroupIdTracking(seenGroupIds);
        }
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groupIdVector, Page page) {
        throw new UnsupportedOperationException("fused LAST only reads raw rows");
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groupIdVector, Page page) {
        throw new UnsupportedOperationException("fused LAST only reads raw rows");
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groupIdVector, Page page) {
        throw new UnsupportedOperationException("fused LAST only reads raw rows");
    }

    @Override
    public PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return (blocks, offset, selectedInPage) -> {
            int stateSize = AllLastBytesRefByLongGroupingAggregatorFunction.intermediateStateDesc().size();
            for (int i = 0; i < states.length; i++) {
                states[i].toIntermediate(blocks, offset + i * stateSize, selectedInPage, driverContext);
            }
        };
    }

    @Override
    public PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        throw new UnsupportedOperationException("fused LAST only emits intermediate state");
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[values=" + valueChannels + ", sort=" + sortChannel + "]";
    }

    @Override
    public void close() {
        Releasables.close(states);
    }
}
