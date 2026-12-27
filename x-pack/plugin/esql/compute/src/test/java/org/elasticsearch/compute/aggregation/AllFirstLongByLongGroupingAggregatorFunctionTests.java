/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.aggregation.FirstLastAggregatorTestingUtils.GroundTruthFirstLastAggregator;
import org.elasticsearch.compute.aggregation.FirstLongByTimestampGroupingAggregatorFunctionTests.TimestampGen;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.operator.blocksource.ListRowsBlockSourceOperator;
import org.elasticsearch.core.Releasables;

import java.util.List;
import java.util.stream.IntStream;

import static org.elasticsearch.compute.aggregation.FirstLastAggregatorTestingUtils.processPages;
import static org.hamcrest.Matchers.equalTo;

public class AllFirstLongByLongGroupingAggregatorFunctionTests extends GroupingAggregatorFunctionTestCase {
    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        TimestampGen tsgen = randomFrom(TimestampGen.values());
        return new ListRowsBlockSourceOperator(
            blockFactory,
            List.of(ElementType.LONG, ElementType.LONG, ElementType.LONG),
            IntStream.range(0, size).mapToObj(l -> List.of(randomLongBetween(0, 4), randomLong(), tsgen.gen())).toList()
        );
    }

    @Override
    protected int inputCount() {
        return 2;
    }

    @Override
    protected AggregatorFunctionSupplier aggregatorFunction() {
        return new AllFirstLongByLongAggregatorFunctionSupplier();
    }

    @Override
    protected String expectedDescriptionOfAggregator() {
        return "all_first_long_by_long";
    }

    @Override
    protected void assertSimpleGroup(List<Page> input, Block result, int position, Long group) {
        GroundTruthFirstLastAggregator work = new GroundTruthFirstLastAggregator(true);
        processPages(work, input, group);
        work.check(BlockUtils.toJavaObject(result, position));
    }

    /** Tests that groups arriving out of order (key 1 before null key) are handled correctly. */
    public void testTwoBlocksOneKeyNull() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        BlockFactory blockFactory = runner.blockFactory();
        Page page1 = new Page(
            blockFactory.newConstantLongBlockWith(1L, 1),
            blockFactory.newConstantLongBlockWith(randomLong(), 1),
            blockFactory.newConstantLongBlockWith(randomLong(), 1)
        );
        Page page2 = new Page(
            blockFactory.newConstantNullBlock(1),
            blockFactory.newConstantLongBlockWith(randomLong(), 1),
            blockFactory.newConstantLongBlockWith(randomLong(), 1)
        );
        runner.input(List.of(page1, page2));
        assertSimpleOutput(runner.deepCopy(), runner.run(simple()));
    }

    /**
     * Verifies group tracking when capacity is grown past an uncollected group id and losing or
     * unobserved inputs arrive for grown groups.
     */
    public void testGrownUncollectedGroupAndLosingRows() {
        DriverContext ctx = driverContext();
        BlockFactory bf = ctx.blockFactory();
        Block[] intermediates = new Block[4];
        try (
            AllFirstLongByLongAggregator.GroupingState state = AllFirstLongByLongAggregator.initGrouping(ctx);
            LongBlock values = bf.newLongArrayVector(new long[] { 500L, 200L, 201L, 100L, 101L }, 5).asBlock();
            BooleanBlock unobserved = bf.newConstantBooleanBlockWith(false, 1);
            BooleanBlock noTs = bf.newConstantBooleanBlockWith(false, 1);
            LongBlock.Builder nullTsBuilder = bf.newLongBlockBuilder(1);
            LongBlock nullTs = nullTsBuilder.appendNull().build();
            IntVector selected = bf.newIntArrayVector(new int[] { 1, 2, 3, 5 }, 4)
        ) {
            // Collect group 5 first: grows arrays past groups 1, 2, 3 without collecting them.
            state.collectValue(5, true, 100L, 0, values);
            assertFalse(state.collected(1));
            assertFalse(state.collected(2));
            assertFalse(state.collected(3));

            // Unobserved intermediate for grown-but-uncollected group 2 must leave it uncollected.
            AllFirstLongByLongAggregator.combineIntermediate(state, 2, unobserved, noTs, nullTs, values, 0);
            assertFalse(state.collected(2));

            // First row for grown-but-uncollected groups must win even with Long.MAX_VALUE or null key.
            state.collectValue(2, true, Long.MAX_VALUE, 1, values);
            state.collectValue(1, false, 0L, 3, values);
            assertTrue(state.collected(2));
            assertTrue(state.collected(1));

            // Losing rows (tie, null key, strictly larger key) keep the winning values and tracking.
            state.collectValue(2, true, Long.MAX_VALUE, 2, values);
            state.collectValue(2, false, 0L, 2, values);
            state.collectValue(1, false, 0L, 4, values);
            state.collectValue(5, true, 150L, 2, values);
            assertFalse(state.collected(3));

            state.toIntermediate(intermediates, 0, selected, ctx);
            BooleanBlock obs = (BooleanBlock) intermediates[0];
            BooleanBlock hasTs = (BooleanBlock) intermediates[1];
            LongBlock ts = (LongBlock) intermediates[2];
            LongBlock outValues = (LongBlock) intermediates[3];

            assertThat(obs.getBoolean(0), equalTo(true));
            assertThat(hasTs.getBoolean(0), equalTo(false));
            assertThat(outValues.getLong(0), equalTo(100L));

            assertThat(obs.getBoolean(1), equalTo(true));
            assertThat(hasTs.getBoolean(1), equalTo(true));
            assertThat(ts.getLong(1), equalTo(Long.MAX_VALUE));
            assertThat(outValues.getLong(1), equalTo(200L));

            assertThat(obs.getBoolean(2), equalTo(false));
            assertThat(hasTs.getBoolean(2), equalTo(false));
            assertTrue(ts.isNull(2));
            assertTrue(outValues.isNull(2));

            assertThat(obs.getBoolean(3), equalTo(true));
            assertThat(ts.getLong(3), equalTo(100L));
            assertThat(outValues.getLong(3), equalTo(500L));
        } finally {
            Releasables.close(intermediates);
        }
    }
}
