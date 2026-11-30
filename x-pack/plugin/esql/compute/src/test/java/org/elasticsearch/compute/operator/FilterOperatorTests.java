/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.operator.blocksource.SequenceBooleanBlockSourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Tuple;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class FilterOperatorTests extends OperatorTestCase {
    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int end) {
        return new TupleLongLongBlockSourceOperator(blockFactory, LongStream.range(0, end).mapToObj(l -> Tuple.tuple(l, end - l)));
    }

    record SameLastDigit(DriverContext context, int lhs, int rhs) implements ExpressionEvaluator {
        @Override
        public Block eval(Page page) {
            LongVector lhsVector = page.<LongBlock>getBlock(0).asVector();
            LongVector rhsVector = page.<LongBlock>getBlock(1).asVector();
            BooleanVector.FixedBuilder result = context.blockFactory().newBooleanVectorFixedBuilder(page.getPositionCount());
            for (int p = 0; p < page.getPositionCount(); p++) {
                result.appendBoolean(lhsVector.getLong(p) % 10 == rhsVector.getLong(p) % 10);
            }
            return result.build().asBlock();
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public String toString() {
            return "SameLastDigit[lhs=" + lhs + ", rhs=" + rhs + ']';
        }

        @Override
        public void close() {}
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new FilterOperator.FilterOperatorFactory(new ExpressionEvaluator.Factory() {

            @Override
            public ExpressionEvaluator get(DriverContext context) {
                return new SameLastDigit(context, 0, 1);
            }

            @Override
            public String toString() {
                return "SameLastDigit[lhs=0, rhs=1]";
            }
        });
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("FilterOperator[evaluator=SameLastDigit[lhs=0, rhs=1]]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return expectedDescriptionOfSimple();
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        int expectedCount = 0;
        for (var page : input) {
            LongVector lhs = page.<LongBlock>getBlock(0).asVector();
            LongVector rhs = page.<LongBlock>getBlock(1).asVector();
            for (int p = 0; p < page.getPositionCount(); p++) {
                if (lhs.getLong(p) % 10 == rhs.getLong(p) % 10) {
                    expectedCount++;
                }
            }
        }
        int actualCount = 0;
        for (var page : results) {
            LongVector lhs = page.<LongBlock>getBlock(0).asVector();
            LongVector rhs = page.<LongBlock>getBlock(1).asVector();
            for (int p = 0; p < page.getPositionCount(); p++) {
                assertThat(lhs.getLong(p) % 10, equalTo(rhs.getLong(p) % 10));
                actualCount++;
            }
        }
        assertThat(actualCount, equalTo(expectedCount));
    }

    public void testNoResults() {
        assertSimple(driverContext(), 3);
    }

    /**
     * {@link FilterOperator#toString()} is read by the {@link Driver} on every status update.
     * Recomputing the (often deep) evaluator-tree string each time can dominate CPU. Verify that
     * the same {@code String} instance is returned across calls so the description is computed
     * at most once per operator.
     */
    public void testSingleTrueKeepsThePositionsWithOneTrueValue() {
        BlockFactory factory = blockFactory();
        try (BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(6)) {
            builder.appendBoolean(true);
            builder.appendBoolean(false);
            builder.appendNull();
            builder.beginPositionEntry().appendBoolean(true).appendBoolean(true).endPositionEntry();
            builder.appendBoolean(true);
            builder.beginPositionEntry().appendBoolean(false).appendBoolean(true).endPositionEntry();
            try (BooleanBlock block = builder.build()) {
                int[] kept = new int[block.getPositionCount()];
                int count = FilterOperator.singleTrue(block, kept);

                assertThat(count, equalTo(2));
                assertThat(kept[0], equalTo(0));
                assertThat(kept[1], equalTo(4));
            }
        }
    }

    public void testSingleTrueOfAVectorKeepsItsTruePositions() {
        BlockFactory factory = blockFactory();
        try (BooleanVector vector = factory.newBooleanArrayVector(new boolean[] { false, true, true, false }, 4)) {
            int[] kept = new int[4];
            int count = FilterOperator.singleTrue(vector.asBlock(), kept);

            assertThat(count, equalTo(2));
            assertThat(kept[0], equalTo(1));
            assertThat(kept[1], equalTo(2));
        }
    }

    public void testToStringIsCached() {
        DriverContext ctx = driverContext();
        try (FilterOperator op = new FilterOperator(new SameLastDigit(ctx, 3, 7))) {
            String first = op.toString();
            String second = op.toString();
            assertThat(first, equalTo("FilterOperator[evaluator=SameLastDigit[lhs=3, rhs=7]]"));
            assertThat(second, sameInstance(first));
        }
    }

    public void testReadFromBlock() {
        var runner = new TestDriverRunner().builder(driverContext());
        runner.input(new SequenceBooleanBlockSourceOperator(runner.blockFactory(), List.of(true, false, true, false)));
        List<Page> results = runner.run(new FilterOperator.FilterOperatorFactory(dvrCtx -> new EvalOperatorTests.LoadFromPage(0)));
        List<Boolean> found = new ArrayList<>();
        for (var page : results) {
            BooleanVector lb = page.<BooleanBlock>getBlock(0).asVector();
            IntStream.range(0, lb.getPositionCount()).forEach(pos -> found.add(lb.getBoolean(pos)));
        }
        assertThat(found, equalTo(List.of(true, true)));
        results.forEach(Page::releaseBlocks);
        assertThat(runner.context().breaker().getUsed(), equalTo(0L));
    }
}
