/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.CompositeBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;

import java.util.List;

/**
 * An internal aggregate function that always emits intermediate (or partial) output regardless of the aggregate mode.
 * The intermediate output should be consumed by {@link FromPartialGroupingAggregatorFunction}, which always receives
 * the intermediate input. Since an intermediate aggregate output can consist of multiple blocks, we wrap these output
 * blocks in a single composite block. The {@link FromPartialGroupingAggregatorFunction} then unwraps this input block
 * into multiple primitive blocks and passes them to the delegating GroupingAggregatorFunction.
 * Both of these commands yield the same result, except the second plan executes aggregates twice:
 * <pre>
 * ```
 * | ... before
 * | af(x) BY g
 * | ... after
 * ```
 * ```
 * | ... before
 * | $x = to_partial(af(x)) BY g
 * | from_partial($x, af(_)) BY g
 * | ...  after
 * </pre>
 * ```
 */
public class ToPartialGroupingAggregatorFunction implements GroupingAggregatorFunction {
    private static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
        new IntermediateStateDesc("partial", ElementType.COMPOSITE, "partial_agg")
    );

    public static List<IntermediateStateDesc> intermediateStateDesc() {
        return INTERMEDIATE_STATE_DESC;
    }

    private final GroupingAggregatorFunction delegate;
    private final List<Integer> channels;

    public ToPartialGroupingAggregatorFunction(GroupingAggregatorFunction delegate, List<Integer> channels) {
        this.delegate = delegate;
        this.channels = channels;
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        return delegate.prepareProcessRawInputPage(seenGroupIds, page);
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        delegate.selectedMayContainUnseenGroups(seenGroupIds);
    }

    @Override
    public AddInput prepareProcessIntermediateInputPage(SeenGroupIds seenGroupIds, Page page) {
        final CompositeBlock inputBlock = page.getBlock(channels.get(0));
        return delegate.prepareProcessIntermediateInputPage(seenGroupIds, inputBlock.asPage());
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groupIdVector, Page page) {
        delegate.addIntermediateInput(positionOffset, groupIdVector, page);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groupIdVector, Page page) {
        delegate.addIntermediateInput(positionOffset, groupIdVector, page);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groupIdVector, Page page) {
        delegate.addIntermediateInput(positionOffset, groupIdVector, page);
    }

    @Override
    public PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return asComposite(delegate.prepareEvaluateIntermediate(selected, ctx), delegate.intermediateBlockCount());
    }

    @Override
    public PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return asComposite(delegate.prepareEvaluateIntermediate(selected, ctx), delegate.intermediateBlockCount());
    }

    static PreparedForEvaluation asComposite(PreparedForEvaluation prepared, int intermediateBlockCount) {
        return new PreparedForEvaluation() {
            @Override
            public void evaluate(Block[] blocks, int offset, IntVector selectedInPage) {
                final Block[] partialBlocks = new Block[intermediateBlockCount];
                boolean success = false;
                try {
                    prepared.evaluate(partialBlocks, 0, selectedInPage);
                    blocks[offset] = new CompositeBlock(partialBlocks);
                    success = true;
                } finally {
                    if (success == false) {
                        Releasables.close(partialBlocks);
                    }
                }
            }

            @Override
            public void close() {
                prepared.close();
            }
        };
    }

    @Override
    public int intermediateBlockCount() {
        return INTERMEDIATE_STATE_DESC.size();
    }

    @Override
    public boolean freezeEligible() {
        return delegate.freezeEligible();
    }

    @Override
    public void close() {
        Releasables.close(delegate);
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[" + "channels=" + channels + ",delegate=" + delegate + "]";
    }
}
