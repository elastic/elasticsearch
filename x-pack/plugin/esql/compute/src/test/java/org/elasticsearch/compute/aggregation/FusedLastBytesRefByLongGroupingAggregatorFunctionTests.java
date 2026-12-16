/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * The fused aggregator must produce exactly the intermediate state of the separate {@code LAST}
 * aggregations it replaces, whatever the nulls, multi-values, ties and page boundaries.
 */
public class FusedLastBytesRefByLongGroupingAggregatorFunctionTests extends ComputeTestCase {

    public void testSameIntermediateStateAsSeparateAggregations() {
        BlockFactory blockFactory = blockFactory();
        DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        int valueCount = between(2, 6);
        int groupCount = between(1, 60);
        boolean multiValuedGroups = randomBoolean();

        List<GroupingAggregatorFunction> separate = new ArrayList<>();
        for (int i = 0; i < valueCount; i++) {
            separate.add(new AllLastBytesRefByLongAggregatorFunctionSupplier().groupingAggregator(driverContext, List.of(i, valueCount)));
        }
        List<Integer> fusedChannels = new ArrayList<>();
        for (int i = 0; i <= valueCount; i++) {
            fusedChannels.add(i);
        }
        GroupingAggregatorFunction fused = new FusedLastBytesRefByLongAggregatorFunctionSupplier(valueCount).groupingAggregator(
            driverContext,
            fusedChannels
        );
        try {
            int pages = between(1, 5);
            for (int p = 0; p < pages; p++) {
                int rows = between(1, 500);
                Page page = randomPage(blockFactory, rows, valueCount);
                IntBlock groups = randomGroups(blockFactory, rows, groupCount, multiValuedGroups);
                try {
                    for (GroupingAggregatorFunction function : separate) {
                        addRaw(function, page, groups, groupCount);
                    }
                    addRaw(fused, page, groups, groupCount);
                } finally {
                    Releasables.close(groups, page::releaseBlocks);
                }
            }

            try (IntVector selected = blockFactory.newIntRangeVector(0, groupCount)) {
                int stateSize = AllLastBytesRefByLongGroupingAggregatorFunction.intermediateStateDesc().size();
                Block[] expected = new Block[valueCount * stateSize];
                Block[] actual = new Block[valueCount * stateSize];
                try {
                    for (int i = 0; i < valueCount; i++) {
                        GroupingAggregatorFunction function = separate.get(i);
                        function.selectedMayContainUnseenGroups(new SeenGroupIds.Range(0, groupCount));
                        try (var ctx = new GroupingAggregatorEvaluationContext(driverContext)) {
                            function.prepareEvaluateIntermediate(selected, ctx).evaluate(expected, i * stateSize, selected);
                        }
                    }
                    fused.selectedMayContainUnseenGroups(new SeenGroupIds.Range(0, groupCount));
                    try (var ctx = new GroupingAggregatorEvaluationContext(driverContext)) {
                        fused.prepareEvaluateIntermediate(selected, ctx).evaluate(actual, 0, selected);
                    }
                    for (int b = 0; b < expected.length; b++) {
                        assertThat("intermediate block " + b, actual[b], equalTo(expected[b]));
                    }
                } finally {
                    Releasables.close(expected);
                    Releasables.close(actual);
                }
            }
        } finally {
            Releasables.close(separate);
            Releasables.close(fused);
        }
    }

    private static void addRaw(GroupingAggregatorFunction function, Page page, IntBlock groups, int groupCount) {
        try (var addInput = function.prepareProcessRawInputPage(new SeenGroupIds.Range(0, groupCount), page)) {
            IntVector vector = groups.asVector();
            if (vector != null) {
                addInput.add(0, vector);
            } else {
                addInput.add(0, (IntArrayBlock) groups);
            }
        }
    }

    private static IntBlock randomGroups(BlockFactory blockFactory, int rows, int groupCount, boolean multiValued) {
        if (multiValued == false) {
            try (var builder = blockFactory.newIntVectorFixedBuilder(rows)) {
                for (int r = 0; r < rows; r++) {
                    builder.appendInt(between(0, groupCount - 1));
                }
                return builder.build().asBlock();
            }
        }
        try (var builder = blockFactory.newIntBlockBuilder(rows)) {
            for (int r = 0; r < rows; r++) {
                if (rarely()) {
                    builder.appendNull();
                    continue;
                }
                int count = between(1, 3);
                if (count == 1) {
                    builder.appendInt(between(0, groupCount - 1));
                } else {
                    builder.beginPositionEntry();
                    for (int i = 0; i < count; i++) {
                        builder.appendInt(between(0, groupCount - 1));
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    /** {@code valueCount} keyword columns and a long sort column with nulls, multi-values and ties. */
    private static Page randomPage(BlockFactory blockFactory, int rows, int valueCount) {
        Block[] blocks = new Block[valueCount + 1];
        try {
            for (int c = 0; c < valueCount; c++) {
                try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(rows)) {
                    for (int r = 0; r < rows; r++) {
                        int count = randomFrom(0, 1, 1, 1, 2);
                        if (count == 0) {
                            builder.appendNull();
                        } else if (count == 1) {
                            builder.appendBytesRef(new BytesRef(randomAlphaOfLength(between(0, 8))));
                        } else {
                            builder.beginPositionEntry();
                            builder.appendBytesRef(new BytesRef(randomAlphaOfLength(3)));
                            builder.appendBytesRef(new BytesRef(randomAlphaOfLength(3)));
                            builder.endPositionEntry();
                        }
                    }
                    blocks[c] = builder.build();
                }
            }
            try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(rows)) {
                for (int r = 0; r < rows; r++) {
                    int count = randomFrom(0, 1, 1, 1, 1, 2);
                    if (count == 0) {
                        builder.appendNull();
                    } else if (count == 1) {
                        builder.appendLong(between(0, 50)); // a narrow range, so ties happen
                    } else {
                        builder.beginPositionEntry();
                        builder.appendLong(between(0, 50));
                        builder.appendLong(between(0, 50));
                        builder.endPositionEntry();
                    }
                }
                blocks[valueCount] = builder.build();
            }
            return new Page(blocks);
        } catch (RuntimeException e) {
            Releasables.close(blocks);
            throw e;
        }
    }
}
