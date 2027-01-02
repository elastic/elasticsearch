/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunction;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.EqualsHashCodeTestUtils;
import org.elasticsearch.test.TransportVersionUtils;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

public class BlockSerializationTests extends SerializationTestCase {

    public void testEmptyAggregateMetricDoubleBlock() throws IOException {
        assertEmptyBlock(blockFactory.newAggregateMetricDoubleBlockBuilder(0).build());
        try (AggregateMetricDoubleBlock toFilter = blockFactory.newAggregateMetricDoubleBlockBuilder(0).appendNull().build()) {
            assertEmptyBlock(toFilter.filter(false));
        }
    }

    private void assertEmptyBlock(Block origBlock) throws IOException {
        assertThat(origBlock.getPositionCount(), is(0));
        try (origBlock; Block deserBlock = serializeDeserializeBlock(origBlock)) {
            EqualsHashCodeTestUtils.checkEqualsAndHashCode(origBlock, unused -> deserBlock);
        }
    }

    public void testFilterAggregateMetricDoubleBlock() throws IOException {
        {
            var builder = blockFactory.newAggregateMetricDoubleBlockBuilder(0);
            builder.min().appendDouble(randomDouble());
            builder.max().appendDouble(randomDouble());
            builder.sum().appendDouble(randomDouble());
            builder.count().appendInt(randomInt());
            builder.min().appendDouble(randomDouble());
            builder.max().appendDouble(randomDouble());
            builder.sum().appendDouble(randomDouble());
            builder.count().appendInt(randomInt());
            try (AggregateMetricDoubleBlock toFilter = builder.build()) {
                assertFilterBlock(toFilter.filter(false, randomIntBetween(0, 1)));
            }
        }

        {
            var builder = blockFactory.newAggregateMetricDoubleBlockBuilder(0);
            builder.min().appendDouble(randomDouble());
            builder.max().appendDouble(randomDouble());
            builder.sum().appendDouble(randomDouble());
            builder.count().appendInt(randomInt());
            builder.appendNull();
            try (AggregateMetricDoubleBlock toFilter = builder.build()) {
                assertFilterBlock(toFilter.filter(false, randomIntBetween(0, 1)));
            }
        }
    }

    private void assertFilterBlock(Block origBlock) throws IOException {
        assertThat(origBlock.getPositionCount(), is(1));
        try (origBlock; Block deserBlock = serializeDeserializeBlock(origBlock)) {
            EqualsHashCodeTestUtils.checkEqualsAndHashCode(origBlock, unused -> deserBlock);
            assertThat(deserBlock.getPositionCount(), is(1));
        }
    }

    public void testConstantNullBlock() throws IOException {
        try (Block origBlock = blockFactory.newConstantNullBlock(randomIntBetween(1, 8192))) {
            try (Block deserBlock = serializeDeserializeBlock(origBlock)) {
                EqualsHashCodeTestUtils.checkEqualsAndHashCode(origBlock, unused -> deserBlock);
            }
        }
    }

    public void testPagesWithTheSameValuesWriteTheSameValues() throws IOException {
        BlockFactory bigArraysFactory = bigArraysFactory();
        long[] values = randomLongs(between(2, 100)).toArray();
        try (
            Page array = new Page(longsWithANull(blockFactory, values));
            Page bigArray = new Page(longsWithANull(bigArraysFactory, values));
            Page arrayVector = new Page(blockFactory.newLongArrayVector(new long[] { values[0] }, 1).asBlock());
            Page constant = new Page(blockFactory.newConstantLongBlockWith(values[0], 1))
        ) {
            assertThat(array.getBlock(0), instanceOf(LongArrayBlock.class));
            assertThat(bigArray.getBlock(0), instanceOf(LongBigArrayBlock.class));
            assertThat(written(bigArray, false), not(equalTo(written(array, false))));
            assertThat(written(bigArray, true), equalTo(written(array, true)));
            assertThat(written(constant, false), not(equalTo(written(arrayVector, false))));
            assertThat(written(constant, true), equalTo(written(arrayVector, true)));
            for (Page page : List.of(array, bigArray, arrayVector, constant)) {
                assertValuesReadBack(page);
            }
        }
    }

    public void testABlockOfNullsWritesTheSameValuesAsConstantNulls() throws IOException {
        int positions = between(1, 10);
        try (
            Page typed = new Page(nullLongs(blockFactory, positions));
            Page constant = new Page(blockFactory.newConstantNullBlock(positions))
        ) {
            assertThat(written(typed, false), not(equalTo(written(constant, false))));
            assertThat(written(typed, true), equalTo(written(constant, true)));
            assertValuesReadBack(typed);
            assertValuesReadBack(constant);
        }
    }

    public void testTheBlocksOfACompoundBlockWriteTheirValues() throws IOException {
        double[] values = randomDoubles(between(1, 10)).toArray();
        try (
            Page typedCounts = new Page(aggregateMetric(values, nullInts(blockFactory, values.length)));
            Page constantCounts = new Page(aggregateMetric(values, (IntBlock) blockFactory.newConstantNullBlock(values.length)))
        ) {
            assertThat(written(typedCounts, false), not(equalTo(written(constantCounts, false))));
            assertThat(written(typedCounts, true), equalTo(written(constantCounts, true)));
            assertValuesReadBack(typedCounts);
            assertValuesReadBack(constantCounts);
        }
    }

    public void testHistogramBlocksWithTheSameValuesWriteTheSameValues() throws IOException {
        List<TDigestHolder> digests = randomList(1, 5, BlockTestUtils::randomTDigest);
        try (Page array = new Page(tDigests(blockFactory, digests)); Page bigArray = new Page(tDigests(bigArraysFactory(), digests))) {
            assertThat(written(bigArray, false), not(equalTo(written(array, false))));
            assertThat(written(bigArray, true), equalTo(written(array, true)));
            assertValuesReadBack(array);
            assertValuesReadBack(bigArray);
        }
    }

    private BlockFactory bigArraysFactory() {
        return BlockFactory.builder(bigArrays).breaker(blockFactory.breaker()).maxPrimitiveArraySize(ByteSizeValue.ofBytes(1)).build();
    }

    private void assertValuesReadBack(Page page) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            page.writeValuesTo(out);
            try (BlockStreamInput in = blockStreamInput(out); Page read = new Page(in)) {
                assertThat(read, equalTo(page));
            }
        }
    }

    private AggregateMetricDoubleBlock aggregateMetric(double[] values, IntBlock counts) {
        return new AggregateMetricDoubleArrayBlock(
            blockFactory.newDoubleArrayVector(values.clone(), values.length).asBlock(),
            blockFactory.newDoubleArrayVector(values.clone(), values.length).asBlock(),
            blockFactory.newDoubleArrayVector(values.clone(), values.length).asBlock(),
            counts
        );
    }

    private static TDigestBlock tDigests(BlockFactory factory, List<TDigestHolder> digests) {
        try (TDigestBlock.Builder builder = factory.newTDigestBlockBuilder(digests.size())) {
            digests.forEach(builder::appendTDigest);
            return builder.build();
        }
    }

    private static LongBlock nullLongs(BlockFactory factory, int positions) {
        try (LongBlock.Builder builder = factory.newLongBlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                builder.appendNull();
            }
            return builder.build();
        }
    }

    private static IntBlock nullInts(BlockFactory factory, int positions) {
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                builder.appendNull();
            }
            return builder.build();
        }
    }

    private static LongBlock longsWithANull(BlockFactory factory, long[] values) {
        try (LongBlock.Builder builder = factory.newLongBlockBuilder(values.length + 1)) {
            builder.appendLong(values[0]);
            builder.appendNull();
            for (int i = 1; i < values.length; i++) {
                builder.appendLong(values[i]);
            }
            return builder.build();
        }
    }

    private static BytesReference written(Page page, boolean values) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            if (values) {
                page.writeValuesTo(out);
            } else {
                page.writeTo(out);
            }
            return out.bytes();
        }
    }

    // TODO: more types, grouping, etc...
    public void testSimulateAggs() {
        DriverContext driverCtx = driverContext();
        Page page = new Page(blockFactory.newLongArrayVector(new long[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 }, 10).asBlock());
        var function = new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).aggregator(driverCtx, List.of(0));
        try (BooleanVector noMasking = driverContext().blockFactory().newConstantBooleanVector(true, page.getPositionCount())) {
            function.addRawInput(page, noMasking);
        }
        Block[] blocks = new Block[function.intermediateBlockCount()];
        try {
            function.evaluateIntermediate(blocks, 0, driverCtx);

            Block[] deserBlocks = Arrays.stream(blocks).map(this::uncheckedSerializeDeserializeBlock).toArray(Block[]::new);
            try {
                IntStream.range(0, blocks.length)
                    .forEach(i -> EqualsHashCodeTestUtils.checkEqualsAndHashCode(blocks[i], unused -> deserBlocks[i]));

                var inputChannels = IntStream.range(0, SumLongAggregatorFunction.intermediateStateDesc().size()).boxed().toList();
                try (
                    var finalAggregator = new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).aggregator(
                        driverCtx,
                        inputChannels
                    )
                ) {
                    finalAggregator.addIntermediateInput(new Page(deserBlocks));
                    Block[] finalBlocks = new Block[1];
                    finalAggregator.evaluateFinal(finalBlocks, 0, driverCtx);
                    try (var finalBlock = (LongBlock) finalBlocks[0]) {
                        assertThat(finalBlock.getLong(0), is(55L));
                    }
                }
            } finally {
                Releasables.close(deserBlocks);
            }
        } finally {
            Releasables.close(blocks);
            page.releaseBlocks();
        }
    }

    public void testCompositeBlock() throws Exception {
        final int numBlocks = randomIntBetween(1, 10);
        final int positionCount = randomIntBetween(1, 1000);
        final Block[] blocks = new Block[numBlocks];
        for (int b = 0; b < numBlocks; b++) {
            ElementType elementType = randomFrom(ElementType.LONG, ElementType.DOUBLE, ElementType.BOOLEAN, ElementType.NULL);
            blocks[b] = RandomBlock.randomBlock(blockFactory, elementType, positionCount, true, 0, between(1, 2), 0, between(1, 2)).block();
        }
        try (CompositeBlock origBlock = new CompositeBlock(blocks)) {
            assertThat(origBlock.getBlockCount(), equalTo(numBlocks));
            for (int b = 0; b < numBlocks; b++) {
                assertThat(origBlock.getBlock(b), equalTo(blocks[b]));
            }
            try (
                CompositeBlock deserBlock = serializeDeserializeBlockWithVersion(
                    origBlock,
                    TransportVersionUtils.randomVersionSupporting(Block.ESQL_AGGREGATE_METRIC_DOUBLE_BLOCK)
                )
            ) {
                assertThat(deserBlock.getBlockCount(), equalTo(numBlocks));
                for (int b = 0; b < numBlocks; b++) {
                    assertThat(deserBlock.getBlock(b), equalTo(origBlock.getBlock(b)));
                }
                EqualsHashCodeTestUtils.checkEqualsAndHashCode(deserBlock, unused -> deserBlock);
            }
        }
    }

    public void testAggregateMetricDouble() throws IOException {
        final int positionCount = randomIntBetween(1, 1000);
        DoubleBlock minBlock = (DoubleBlock) RandomBlock.randomBlock(
            blockFactory,
            randomFrom(ElementType.DOUBLE, ElementType.NULL),
            positionCount,
            true,
            0,
            1,
            0,
            0
        ).block();

        DoubleBlock maxBlock = (DoubleBlock) RandomBlock.randomBlock(
            blockFactory,
            randomFrom(ElementType.DOUBLE, ElementType.NULL),
            positionCount,
            true,
            0,
            1,
            0,
            0
        ).block();

        DoubleBlock suBlock = (DoubleBlock) RandomBlock.randomBlock(
            blockFactory,
            randomFrom(ElementType.DOUBLE, ElementType.NULL),
            positionCount,
            true,
            0,
            1,
            0,
            0
        ).block();

        IntBlock countBlock = (IntBlock) RandomBlock.randomBlock(
            blockFactory,
            randomFrom(ElementType.INT, ElementType.NULL),
            positionCount,
            true,
            0,
            1,
            0,
            0
        ).block();

        try (var origBlock = new AggregateMetricDoubleArrayBlock(minBlock, maxBlock, suBlock, countBlock)) {
            try (
                AggregateMetricDoubleBlock deserBlock = serializeDeserializeBlockWithVersion(
                    origBlock,
                    TransportVersionUtils.randomVersionSupporting(Block.ESQL_AGGREGATE_METRIC_DOUBLE_BLOCK)
                )
            ) {
                assertThat(deserBlock, equalTo(origBlock));
                EqualsHashCodeTestUtils.checkEqualsAndHashCode(deserBlock, unused -> deserBlock);
            }
        }
    }

    static BytesRef randomBytesRef() {
        return new BytesRef(randomAlphaOfLengthBetween(0, 10));
    }

    /**
     * A {@link BigArrays} that won't throw {@link CircuitBreakingException}.
     * <p>
     *     Rather than using the {@link NoneCircuitBreakerService} we use a
     *     very large limit so tests can call {@link CircuitBreaker#getUsed()}.
     * </p>
     */
    protected final BigArrays nonBreakingBigArrays() {
        return new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(Integer.MAX_VALUE)).withCircuitBreaking();
    }

    /**
     * A {@link DriverContext} with a nonBreakingBigArrays.
     */
    protected DriverContext driverContext() { // TODO make this final and return a breaking block factory
        return new DriverContext(nonBreakingBigArrays(), TestBlockFactory.getNonBreakingInstance(), null);
    }
}
