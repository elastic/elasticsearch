/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.EvalOperator.EvalOperatorFactory;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Tuple;
import org.hamcrest.Matcher;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class EvalOperatorTests extends OperatorTestCase {
    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int end) {
        return new TupleLongLongBlockSourceOperator(blockFactory, LongStream.range(0, end).mapToObj(l -> Tuple.tuple(l, end - l)));
    }

    /**
     * Sums channels {@code lhs} and {@code rhs} for every position. The result of {@link #simpleInput} makes every row
     * sum to {@code end}, so each appended column holds that same constant value.
     */
    record Addition(DriverContext driverContext, int lhs, int rhs) implements ExpressionEvaluator {
        @Override
        public Block eval(Page page) {
            LongVector lhsVector = page.<LongBlock>getBlock(lhs).asVector();
            LongVector rhsVector = page.<LongBlock>getBlock(rhs).asVector();
            try (LongVector.FixedBuilder result = driverContext.blockFactory().newLongVectorFixedBuilder(page.getPositionCount())) {
                for (int p = 0; p < page.getPositionCount(); p++) {
                    result.appendLong(lhsVector.getLong(p) + rhsVector.getLong(p));
                }
                return result.build().asBlock();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return 1;
        }

        @Override
        public String toString() {
            return "Addition[lhs=" + lhs + ", rhs=" + rhs + ']';
        }

        @Override
        public void close() {}
    }

    private static ExpressionEvaluator.Factory additionFactory(int lhs, int rhs) {
        return new ExpressionEvaluator.Factory() {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                return new Addition(context, lhs, rhs);
            }

            @Override
            public String toString() {
                return "Addition[lhs=" + lhs + ", rhs=" + rhs + ']';
            }
        };
    }

    record LoadFromPage(int channel) implements ExpressionEvaluator {
        @Override
        public Block eval(Page page) {
            Block block = page.getBlock(channel);
            block.incRef();
            return block;
        }

        @Override
        public long baseRamBytesUsed() {
            return 2;
        }

        @Override
        public void close() {}
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new EvalOperatorFactory(additionFactory(0, 1));
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("EvalOperator[evaluator=Addition[lhs=0, rhs=1]]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return expectedDescriptionOfSimple();
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        final int positions = input.stream().map(page -> page.<Block>getBlock(0)).mapToInt(Block::getPositionCount).sum();
        final int expectedValue = positions;
        final int resultChannel = 2;
        for (var page : results) {
            LongBlock lb = page.getBlock(resultChannel);
            IntStream.range(0, lb.getPositionCount()).forEach(pos -> assertEquals(expectedValue, lb.getLong(pos)));
        }
    }

    /**
     * {@link EvalOperator#toString()} is read by the {@link Driver} on every status update. Verify
     * that the same {@code String} instance is returned across calls so the evaluator-tree
     * description is computed at most once per operator.
     */
    public void testToStringIsCached() {
        DriverContext ctx = driverContext();
        try (EvalOperator op = new EvalOperator(ctx, new Addition(ctx, 4, 9))) {
            String first = op.toString();
            String second = op.toString();
            assertThat(first, equalTo("EvalOperator[evaluator=Addition[lhs=4, rhs=9]]"));
            assertThat(second, sameInstance(first));
        }
        assertThat(ctx.breaker().getUsed(), equalTo(0L));
    }

    /**
     * A batch of several evaluators renders with the plural {@code evaluators=[...]} form rather than the
     * single-evaluator {@code evaluator=...} form.
     */
    public void testBatchToString() {
        DriverContext ctx = driverContext();
        try (EvalOperator op = new EvalOperator(ctx, List.of(new Addition(ctx, 0, 1), new Addition(ctx, 0, 1)))) {
            assertThat(op.toString(), equalTo("EvalOperator[evaluators=[Addition[lhs=0, rhs=1], Addition[lhs=0, rhs=1]]]"));
        }
        assertThat(ctx.breaker().getUsed(), equalTo(0L));
    }

    public void testConstructorBreakerTripClosesEvaluator() {
        BlockFactory smallBlockFactory = blockFactory(ByteSizeValue.ofKb(64));
        DriverContext ctx = new DriverContext(smallBlockFactory.bigArrays(), smallBlockFactory, null);
        AtomicBoolean closed = new AtomicBoolean();
        Block held = ctx.blockFactory().newConstantLongBlockWith(1L, 1);
        ExpressionEvaluator evaluator = new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long baseRamBytesUsed() {
                return ByteSizeValue.ofMb(1).getBytes();
            }

            @Override
            public void close() {
                closed.set(true);
                held.close();
            }
        };
        expectThrows(CircuitBreakingException.class, () -> new EvalOperator(ctx, evaluator));
        assertTrue(closed.get());
        assertThat(ctx.breaker().getUsed(), equalTo(0L));
    }

    public void testReadFromBlock() {
        var runner = new TestDriverRunner().builder(driverContext());
        runner.input(simpleInput(runner.blockFactory(), 10));
        List<Page> results = runner.run(new EvalOperatorFactory(dvrCtx -> new LoadFromPage(0)));
        Set<Long> found = new TreeSet<>();
        for (var page : results) {
            LongBlock lb = page.getBlock(2);
            IntStream.range(0, lb.getPositionCount()).forEach(pos -> found.add(lb.getLong(pos)));
        }
        assertThat(found, equalTo(LongStream.range(0, 10).mapToObj(Long::valueOf).collect(Collectors.toSet())));
        results.forEach(Page::releaseBlocks);
        assertThat(runner.context().breaker().getUsed(), equalTo(0L));
    }

    /**
     * A batch of mutually independent evaluators appends one block each in a single {@link Page#appendBlocks} step.
     */
    public void testBatchAppendsEachColumnIndependently() {
        var runner = new TestDriverRunner().builder(driverContext());
        int end = 10;
        runner.input(simpleInput(runner.blockFactory(), end));
        List<Page> results = runner.run(new EvalOperatorFactory(List.of(additionFactory(0, 1), additionFactory(0, 1))));
        for (var page : results) {
            assertThat(page.getBlockCount(), equalTo(4));
            LongBlock first = page.getBlock(2);
            LongBlock second = page.getBlock(3);
            IntStream.range(0, first.getPositionCount()).forEach(pos -> {
                assertEquals(end, first.getLong(pos));
                assertEquals(end, second.getLong(pos));
            });
        }
        results.forEach(Page::releaseBlocks);
        assertThat(runner.context().breaker().getUsed(), equalTo(0L));
    }

    public void testBatchLoadsEachColumnIndependently() {
        var runner = new TestDriverRunner().builder(driverContext());
        runner.input(simpleInput(runner.blockFactory(), 10));
        List<Page> results = runner.run(new EvalOperatorFactory(List.of(dvrCtx -> new LoadFromPage(0), dvrCtx -> new LoadFromPage(1))));
        for (var page : results) {
            assertThat(page.getBlockCount(), equalTo(4));
            LongBlock loadedFirst = page.getBlock(2);
            LongBlock loadedSecond = page.getBlock(3);
            for (int pos = 0; pos < loadedFirst.getPositionCount(); pos++) {
                // channel 0 is l, channel 1 is end - l; loading both back reproduces the inputs
                assertEquals(loadedFirst.getLong(pos) + loadedSecond.getLong(pos), 10);
            }
        }
        results.forEach(Page::releaseBlocks);
        assertThat(runner.context().breaker().getUsed(), equalTo(0L));
    }

    /**
     * A wide batch lists at most {@link EvalOperator#MAX_DESCRIBED_EVALUATORS} evaluators in its description and
     * summarises the rest as a count, so the string a hundreds-wide {@code EVAL} carries on every status update and in
     * the PROFILE response stays small.
     */
    public void testDescriptionCapsEvaluators() {
        int total = EvalOperator.MAX_DESCRIBED_EVALUATORS + 240;
        List<ExpressionEvaluator.Factory> factories = IntStream.range(0, total).<ExpressionEvaluator.Factory>mapToObj(
            i -> additionFactory(0, 1)
        ).toList();
        String description = new EvalOperatorFactory(factories).describe();

        // The first MAX_DESCRIBED_EVALUATORS are listed, then the overflow is summarised rather than listed.
        assertThat(
            description,
            equalTo(
                "EvalOperator[evaluators=["
                    + ("Addition[lhs=0, rhs=1], ".repeat(EvalOperator.MAX_DESCRIBED_EVALUATORS))
                    + "... and 240 more]]"
            )
        );
        long listed = description.split("Addition", -1).length - 1;
        assertThat(listed, equalTo((long) EvalOperator.MAX_DESCRIBED_EVALUATORS));
    }

    /**
     * A batch reports per-evaluator {@code process_nanos} in its status so the profile can show which evaluator of a
     * wide {@code EVAL} is slow. A single-evaluator operator leaves this {@code null}, as the operator-wide
     * {@code process_nanos} already captures its timing.
     */
    public void testStatusReportsPerEvaluatorNanosForBatch() {
        DriverContext ctx = driverContext();
        Page input = threeRowTwoChannelPage(ctx.blockFactory());
        try (EvalOperator op = new EvalOperator(ctx, List.of(new Addition(ctx, 0, 1), new Addition(ctx, 0, 1)))) {
            op.addInput(input);
            op.getOutput().releaseBlocks();
            long[] perEvaluator = perEvaluatorNanos(op.status());
            assertThat(perEvaluator, notNullValue());
            assertThat(perEvaluator.length, equalTo(2));
            for (long nanos : perEvaluator) {
                assertThat(nanos, greaterThanOrEqualTo(0L));
            }
        }
        assertThat(ctx.breaker().getUsed(), equalTo(0L));
    }

    /**
     * A batch wider than {@link EvalOperator#MAX_DESCRIBED_EVALUATORS} caps its per-evaluator timings at that many
     * entries, matching the capped operator description, so a thousands-wide {@code EVAL} does not add a timing per
     * column to every status update. The retained entries line up with the evaluators named in the description.
     */
    public void testStatusCapsPerEvaluatorNanos() {
        DriverContext ctx = driverContext();
        int total = EvalOperator.MAX_DESCRIBED_EVALUATORS + 5;
        List<ExpressionEvaluator> evaluators = IntStream.range(0, total)
            .<ExpressionEvaluator>mapToObj(i -> new Addition(ctx, 0, 1))
            .toList();
        Page input = threeRowTwoChannelPage(ctx.blockFactory());
        try (EvalOperator op = new EvalOperator(ctx, evaluators)) {
            op.addInput(input);
            op.getOutput().releaseBlocks();
            long[] perEvaluator = perEvaluatorNanos(op.status());
            assertThat(perEvaluator, notNullValue());
            assertThat(perEvaluator.length, equalTo(EvalOperator.MAX_DESCRIBED_EVALUATORS));
        }
        assertThat(ctx.breaker().getUsed(), equalTo(0L));
    }

    public void testStatusHasNoPerEvaluatorNanosForSingleEvaluator() {
        DriverContext ctx = driverContext();
        Page input = threeRowTwoChannelPage(ctx.blockFactory());
        try (EvalOperator op = new EvalOperator(ctx, new Addition(ctx, 0, 1))) {
            op.addInput(input);
            op.getOutput().releaseBlocks();
            assertThat(perEvaluatorNanos(op.status()), nullValue());
        }
        assertThat(ctx.breaker().getUsed(), equalTo(0L));
    }

    /**
     * The per-evaluator {@code process} nanoseconds that {@link EvalOperator} attaches to its status as a
     * {@link EvalOperator.PerEvaluatorStatus}, or {@code null} when it attached none (a single-evaluator operator).
     */
    private static long[] perEvaluatorNanos(AbstractPageMappingOperator.Status status) {
        for (Operator.Status.ExtraStatus extra : status.extraStatuses()) {
            if (extra instanceof EvalOperator.PerEvaluatorStatus perEvaluator) {
                return perEvaluator.processNanos();
            }
        }
        return null;
    }

    /**
     * When the driver is cancelled or early-terminated part way through a batch, the operator bails out between
     * evaluator calls and releases the blocks it has already produced, so nothing leaks.
     */
    public void testEarlyTerminationReleasesProducedBlocks() {
        DriverContext context = driverContext();
        Page input = threeRowTwoChannelPage(context.blockFactory());
        // Terminate on the second check, so the first evaluator produces a block before the batch is interrupted.
        AtomicInteger checks = new AtomicInteger();
        context.initializeEarlyTerminationChecker(() -> {
            if (checks.getAndIncrement() == 1) {
                throw new DriverEarlyTerminationException("early terminated");
            }
        });
        try (
            Operator operator = new EvalOperatorFactory(List.of(dvrCtx -> new LoadFromPage(0), dvrCtx -> new LoadFromPage(1))).get(context)
        ) {
            operator.addInput(input);
            expectThrows(DriverEarlyTerminationException.class, operator::getOutput);
        } // close() releases the retained input page
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    private static Page threeRowTwoChannelPage(BlockFactory blockFactory) {
        try (
            LongVector.FixedBuilder channel0 = blockFactory.newLongVectorFixedBuilder(3);
            LongVector.FixedBuilder channel1 = blockFactory.newLongVectorFixedBuilder(3)
        ) {
            for (int i = 0; i < 3; i++) {
                channel0.appendLong(i);
                channel1.appendLong(i);
            }
            return new Page(channel0.build().asBlock(), channel1.build().asBlock());
        }
    }
}
