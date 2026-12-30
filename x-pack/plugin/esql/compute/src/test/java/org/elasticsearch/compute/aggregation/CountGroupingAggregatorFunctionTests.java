/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import com.carrotsearch.hppc.IntLongHashMap;

import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.LongDoubleTupleBlockSourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Tuple;

import java.util.List;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class CountGroupingAggregatorFunctionTests extends PartitionedGroupingAggregatorFunctionTestCase {
    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return CountAggregatorFunction.supplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "count";
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        if (randomBoolean()) {
            return new TupleLongLongBlockSourceOperator(
                blockFactory,
                LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 4), randomLong()))
            );
        }
        return new LongDoubleTupleBlockSourceOperator(
            blockFactory,
            LongStream.range(0, size).mapToObj(l -> Tuple.tuple(randomLongBetween(0, 4), randomDouble()))
        );
    }

    @Override
    protected void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        long count = input.stream().flatMapToInt(p -> allValueOffsets(p, group)).count();
        assertThat(((LongBlock) result).getLong(position), equalTo(count));
    }

    @Override
    protected void assertOutputFromNullOnly(Block b, int position) {
        assertThat(b.isNull(position), equalTo(false));
        assertThat(b.getValueCount(position), equalTo(1));
        assertThat(((LongBlock) b).getLong(b.getFirstValueIndex(position)), equalTo(0L));
    }

    @Override
    protected void assertOutputFromAllFiltered(Block b) {
        assertThat(b.elementType(), equalTo(ElementType.LONG));
        LongVector v = (LongVector) b.asVector();
        for (int p = 0; p < v.getPositionCount(); p++) {
            assertThat(v.getLong(p), equalTo(0L));
        }
    }

    public void testStates() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        final boolean bigValues = randomBoolean();
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            int numPages = between(1, 20);
            int maxId = 0;
            IntLongHashMap expected = new IntLongHashMap();
            for (int i = 0; i < numPages; i++) {
                int positions = between(1, 1000);
                try (
                    var idBuilder = blockFactory.newIntVectorFixedBuilder(positions);
                    var valuesBuilder = blockFactory.newLongVectorFixedBuilder(positions);
                ) {
                    for (int p = 0; p < positions; p++) {
                        final int groupId = randomIntBetween(0, 10_000);
                        maxId = Math.max(groupId, maxId);
                        idBuilder.appendInt(p, groupId);
                        final long value;
                        if (bigValues) {
                            value = randomIntBetween(Integer.MAX_VALUE / 4, Integer.MAX_VALUE);
                        } else {
                            value = randomIntBetween(0, Integer.MAX_VALUE / 4);
                        }
                        expected.addTo(groupId, value);
                        valuesBuilder.appendLong(value);
                    }
                    try (
                        IntVector groupIds = idBuilder.build();
                        LongVector values = valuesBuilder.build();
                        var seen = blockFactory.newConstantBooleanVector(true, positions)
                    ) {
                        Page page = new Page(groupIds.asBlock(), values.asBlock(), seen.asBlock());
                        try (var addInput = aggregator.prepareProcessIntermediateInputPage(null, page)) {
                            addInput.add(0, groupIds);
                        }
                    }
                }
            }
            try (IntVector selected = blockFactory.newIntRangeVector(0, maxId + 1)) {
                try (var prepared = aggregator.prepareEvaluateFinal(selected, null)) {
                    Block[] blocks = new Block[1];
                    prepared.evaluate(blocks, 0, selected);
                    LongVector output = ((LongBlock) blocks[0]).asVector();
                    for (int i = 0; i < output.getPositionCount(); i++) {
                        long v = output.getLong(i);
                        assertThat(v, equalTo(expected.getOrDefault(i, 0)));
                    }
                    Releasables.close(blocks);
                }
            }
        }
    }

    public void testSelectTopNWithTieBreaker() {
        final boolean useLongs = randomBoolean();
        final long scale = useLongs ? (long) Integer.MAX_VALUE + 1L : 1L;
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            // 10 groups (ids 0..9):
            // ids 0,1: count = 5*scale (above DESC boundary)
            // ids 2,3,4: count = 3*scale (tied at DESC boundary for limit=3)
            // ids 5,6,7,8,9: count = 1*scale (below DESC boundary)
            long[] counts = new long[] { 5, 5, 3, 3, 3, 1, 1, 1, 1, 1 };
            addIntermediateCounts(blockFactory, aggregator, counts, scale);
            try (IntVector selected = blockFactory.newIntRangeVector(0, counts.length)) {
                // limit = 0 -> empty.
                try (IntVector top0 = aggregator.selectTopN(selected, 0, false, true)) {
                    assertThat(top0.getPositionCount(), equalTo(0));
                }
                // limit > numKeys -> returns selected directly.
                try (IntVector topAll = aggregator.selectTopN(selected, 100, false, true)) {
                    assertThat(topAll, sameInstance(selected));
                }
                // Single-key (hasTieBreaker=false) -> exact limit=3.
                try (IntVector top3Exact = aggregator.selectTopN(selected, 3, false, false)) {
                    assertThat(top3Exact.getPositionCount(), equalTo(3));
                }
                // Multi-key DESC limit=1 -> ids {0,1} (2/10 < 5, allocates new vector in ascending groupId order).
                try (IntVector top1Desc = aggregator.selectTopN(selected, 1, false, true)) {
                    assertThat(toIntList(top1Desc), equalTo(List.of(0, 1)));
                }
                // Multi-key DESC limit=3 -> tieCount=5 (ids 0..4) >= 10/2 -> tie-storm fallback returns selected.
                try (IntVector top3Desc = aggregator.selectTopN(selected, 3, false, true)) {
                    assertThat(top3Desc, sameInstance(selected));
                }
                // Multi-key ASC limit=1 -> ids {5,6,7,8,9} (5/10 >= 5) -> tie-storm fallback returns selected.
                try (IntVector top1Asc = aggregator.selectTopN(selected, 1, true, true)) {
                    assertThat(top1Asc, sameInstance(selected));
                }
            }
        }
    }

    public void testSelectTopNTieStormAndHalfBoundary() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        // 10 groups:
        // ids 0,1: count=10
        // ids 2,3: count=5 (tieCount for limit=3 is 4 < 10/2 -> allocates exact 4-element vector)
        // ids 4..9: count=1 (tieCount for limit=5 is 10 -> fallback returns selected)
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            addIntermediateCounts(blockFactory, aggregator, new long[] { 10, 10, 5, 5, 1, 1, 1, 1, 1, 1 }, 1L);
            try (IntVector selected = blockFactory.newIntRangeVector(0, 10)) {
                long before = blockFactory.breaker().getUsed();
                // Exact boundary: tieCount == 4 == positionCount/2 - 1 -> allocates.
                try (IntVector top3 = aggregator.selectTopN(selected, 3, false, true)) {
                    assertThat(toIntList(top3), equalTo(List.of(0, 1, 2, 3)));
                    assertTrue(top3 != selected);
                }
                assertThat(blockFactory.breaker().getUsed(), equalTo(before));

                // All-tied tie-storm: tieCount == 10 -> returns selected with 0 extra bytes.
                try (IntVector top5 = aggregator.selectTopN(selected, 5, false, true)) {
                    assertThat(top5, sameInstance(selected));
                    assertThat(blockFactory.breaker().getUsed(), equalTo(before));
                }
                assertThat(blockFactory.breaker().getUsed(), equalTo(before));
            }
        }
        // Exact tieCount == positionCount / 2 boundary (5 of 10): returns selected with 0 extra bytes.
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            addIntermediateCounts(blockFactory, aggregator, new long[] { 10, 10, 5, 5, 5, 1, 1, 1, 1, 1 }, 1L);
            try (IntVector selected = blockFactory.newIntRangeVector(0, 10)) {
                long before = blockFactory.breaker().getUsed();
                try (IntVector top3 = aggregator.selectTopN(selected, 3, false, true)) {
                    assertThat(top3, sameInstance(selected));
                    assertThat(blockFactory.breaker().getUsed(), equalTo(before));
                }
            }
        }
        // ASC exact tieCount < positionCount / 2: ids 0,1,2 have count=1, ids 3..9 have count=10.
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), driverContext)) {
            addIntermediateCounts(blockFactory, aggregator, new long[] { 10, 1, 10, 1, 10, 1, 10, 10, 10, 10 }, 1L);
            try (IntVector selected = blockFactory.newIntRangeVector(0, 10)) {
                try (IntVector top2Asc = aggregator.selectTopN(selected, 2, true, true)) {
                    assertThat(toIntList(top2Asc), equalTo(List.of(1, 3, 5)));
                }
            }
        }
    }

    public void testSelectTopNTieBreakerFailureDoesNotLeakBreaker() {
        // Breaker allows the PQ reservation for limit=3 and the initial state, then rejects newIntVectorFixedBuilder(tieCount).
        final long[] failOnBytes = new long[] { -1L };
        final long[] expectedUsedAtFail = new long[] { -1L };
        final long[] actualUsedAtFail = new long[] { -1L };
        final long maxBytes = ByteSizeValue.ofMb(10).getBytes();
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(maxBytes)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (failOnBytes[0] > 0 && bytes == failOnBytes[0]) {
                    actualUsedAtFail[0] = getUsed();
                    throw new CircuitBreakingException("injected tie-vector OOM", bytes, maxBytes, Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        DriverContext dc = new DriverContext(bf.bigArrays(), bf, null);
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), dc)) {
            // 10 groups: ids 0,1 have 10; ids 2,3 have 5; ids 4..9 have 1.
            // limit=3 DESC -> boundary=5, tieCount=4 (< 10/2). FixedBuilder allocates int[4].
            addIntermediateCounts(bf, aggregator, new long[] { 10, 10, 5, 5, 1, 1, 1, 1, 1, 1 }, 1L);
            try (IntVector selected = bf.newIntRangeVector(0, 10)) {
                // Measure exact reservation size of newIntVectorFixedBuilder(4).
                long beforeMeasure = breaker.getUsed();
                try (var probe = bf.newIntVectorFixedBuilder(4)) {
                    failOnBytes[0] = breaker.getUsed() - beforeMeasure;
                }
                long before = breaker.getUsed();
                expectedUsedAtFail[0] = before;
                expectThrows(CircuitBreakingException.class, () -> aggregator.selectTopN(selected, 3, false, true));
                // PQ bytes must already be released before tie-vector allocation is attempted.
                assertThat(actualUsedAtFail[0], equalTo(expectedUsedAtFail[0]));
                assertThat(breaker.getUsed(), equalTo(before));
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSelectTopNLimitHalfSkipsQueueAllocation() {
        final boolean[] forbidAllocations = new boolean[] { false };
        final long maxBytes = ByteSizeValue.ofMb(10).getBytes();
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(maxBytes)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (forbidAllocations[0] && bytes > 0) {
                    throw new CircuitBreakingException("unexpected breaker allocation", bytes, getLimit(), Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        DriverContext dc = new DriverContext(bf.bigArrays(), bf, null);
        // Even positionCount=10: limit=5 == 10/2 triggers early return before PQ reservation in both directions.
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), dc)) {
            addIntermediateCounts(bf, aggregator, new long[] { 10, 9, 8, 7, 6, 5, 4, 3, 2, 1 }, 1L);
            try (IntVector selected = bf.newIntRangeVector(0, 10)) {
                long before = breaker.getUsed();
                forbidAllocations[0] = true;
                try {
                    try (IntVector top5Desc = aggregator.selectTopN(selected, 5, false, true)) {
                        assertThat(top5Desc, sameInstance(selected));
                    }
                    try (IntVector top5Asc = aggregator.selectTopN(selected, 5, true, true)) {
                        assertThat(top5Asc, sameInstance(selected));
                    }
                    // Single-key control (hasTieBreaker=false) still reserves the PQ.
                    expectThrows(CircuitBreakingException.class, () -> aggregator.selectTopN(selected, 5, false, false));
                } finally {
                    forbidAllocations[0] = false;
                }
                assertThat(breaker.getUsed(), equalTo(before));
            }
        }
        // Odd positionCount=9: limit=4 == 9/2 triggers early return before PQ reservation.
        try (var aggregator = new CountGroupingAggregatorFunction(List.of(1, 2), dc)) {
            addIntermediateCounts(bf, aggregator, new long[] { 9, 8, 7, 6, 5, 4, 3, 2, 1 }, 1L);
            try (IntVector selected = bf.newIntRangeVector(0, 9)) {
                long before = breaker.getUsed();
                forbidAllocations[0] = true;
                try {
                    try (IntVector top4Desc = aggregator.selectTopN(selected, 4, false, true)) {
                        assertThat(top4Desc, sameInstance(selected));
                    }
                } finally {
                    forbidAllocations[0] = false;
                }
                assertThat(breaker.getUsed(), equalTo(before));
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static void addIntermediateCounts(
        BlockFactory blockFactory,
        CountGroupingAggregatorFunction aggregator,
        long[] counts,
        long scale
    ) {
        try (
            var idBuilder = blockFactory.newIntVectorFixedBuilder(counts.length);
            var valuesBuilder = blockFactory.newLongVectorFixedBuilder(counts.length);
        ) {
            for (int i = 0; i < counts.length; i++) {
                idBuilder.appendInt(i, i);
                valuesBuilder.appendLong(counts[i] * scale);
            }
            try (
                IntVector groupIds = idBuilder.build();
                LongVector values = valuesBuilder.build();
                var seen = blockFactory.newConstantBooleanVector(true, counts.length)
            ) {
                Page page = new Page(groupIds.asBlock(), values.asBlock(), seen.asBlock());
                try (var addInput = aggregator.prepareProcessIntermediateInputPage(null, page)) {
                    addInput.add(0, groupIds);
                }
            }
        }
    }

    private static List<Integer> toIntList(IntVector v) {
        Integer[] out = new Integer[v.getPositionCount()];
        for (int i = 0; i < v.getPositionCount(); i++) {
            out[i] = v.getInt(i);
        }
        return List.of(out);
    }
}
