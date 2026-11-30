/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BatchMetadata;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElementColumns;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class ColumnNestedChildSourceTests extends ESTestCase {

    private final LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final DriverContext context = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);

    @After
    public void assertReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The children come in pages of at most {@link NestedChildren#PAGE_SIZE}, a row's children may span two of them, and
     * each child carries its row's position.
     */
    public void testChildPagesAreCapped() {
        int many = NestedChildren.PAGE_SIZE + 476;
        long[] values = new long[many + 2];
        int[] parents = new int[many + 2];
        for (int e = 0; e < values.length; e++) {
            values[e] = e;
            parents[e] = e < many ? 0 : 2;
        }
        Block[] carriers = fold(parents, 3, blockFactory.newLongArrayVector(values, values.length).asBlock());
        Page page = new Page(3, carriers);
        List<Integer> pageSizes = new ArrayList<>();
        List<List<Object>> children = new ArrayList<>();
        try (
            NestedChildSource source = new ColumnNestedChildSource.Factory(0, new int[] { 1 }, new int[] { 2 }, List.of(DataType.LONG)).get(
                context
            )
        ) {
            source.read(page, loaded -> {
                pageSizes.add(loaded.getPositionCount());
                for (int c = 0; c < loaded.getPositionCount(); c++) {
                    children.add(List.of(BlockUtils.toJavaObject(loaded.getBlock(0), c), BlockUtils.toJavaObject(loaded.getBlock(1), c)));
                }
            });
        } finally {
            page.releaseBlocks();
        }
        assertThat(pageSizes, equalTo(List.of(NestedChildren.PAGE_SIZE, many + 2 - NestedChildren.PAGE_SIZE)));
        assertThat(children.size(), equalTo(many + 2));
        assertThat(children.get(many - 1), equalTo(List.of(0, (long) many - 1)));
        assertThat(children.get(many), equalTo(List.of(2, (long) many)));
    }

    /**
     * The operator over element columns: each row repeats once per element beside its values, a row without elements
     * keeps one null row, a list inside an element stays a multivalue, and the element columns themselves are not in
     * the output.
     */
    public void testOperatorExpandsAndDropsTheElementColumns() {
        Block id = blockFactory.newLongArrayVector(new long[] { 10, 11, 12 }, 3).asBlock();
        Block[] carriers = fold(new int[] { 0, 0, 2 }, 3, block(ElementType.BYTES_REF, ref("a"), ref("b"), List.of(ref("x"), ref("y"))));
        Page page = new Page(3, concat(new Block[] { id }, carriers));
        List<List<Object>> rows = expand(
            new NestedExpandOperator.Factory(childSource(1, DataType.KEYWORD), new int[] { 0 }, "items", List.of(DataType.KEYWORD)),
            page,
            2
        );
        assertThat(
            rows,
            equalTo(
                List.of(List.of(10L, ref("a")), List.of(10L, ref("b")), Arrays.asList(11L, null), List.of(12L, List.of(ref("x"), ref("y"))))
            )
        );
    }

    /** The output keeps the input page's batch metadata, as it does over an index. */
    public void testBatchMetadataSurvivesTheExpansion() {
        BatchMetadata metadata = new BatchMetadata(7, 2, true);
        Block id = blockFactory.newLongArrayVector(new long[] { 10 }, 1).asBlock();
        Block[] carriers = fold(new int[] { 0 }, 1, block(ElementType.LONG, 1L));
        Page page = new Page(metadata, concat(new Block[] { id }, carriers));
        NestedExpandOperator.Factory factory = new NestedExpandOperator.Factory(
            childSource(1, DataType.LONG),
            new int[] { 0 },
            "items",
            List.of(DataType.LONG)
        );
        try (Operator operator = factory.get(context)) {
            operator.addInput(page);
            Page out = operator.getOutput();
            try {
                assertThat(out.batchMetadata(), equalTo(metadata));
            } finally {
                out.releaseBlocks();
            }
        }
    }

    /**
     * Expanding one collection keeps the element columns of another, so a second expansion above can find them: only the
     * channels the expansion is told to repeat come through, and they repeat per element like any column.
     */
    public void testOtherElementColumnsRepeatLikeAnyColumn() {
        Block id = blockFactory.newLongArrayVector(new long[] { 10, 11 }, 2).asBlock();
        Block[] items = fold(new int[] { 0, 0 }, 2, block(ElementType.LONG, 1L, 2L));
        Block[] parts = fold(new int[] { 0, 1 }, 2, block(ElementType.LONG, 7L, 8L));
        Page page = new Page(2, concat(new Block[] { id }, concat(items, parts)));
        NestedExpandOperator.Factory factory = new NestedExpandOperator.Factory(
            childSource(1, DataType.LONG),
            new int[] { 0, 4, 5, 6 },
            "items",
            List.of(DataType.LONG)
        );
        List<List<Object>> rows = expand(factory, page, 5);
        assertThat(
            rows,
            equalTo(
                List.of(Arrays.asList(10L, 1, 7L, null, 1L), Arrays.asList(10L, 1, 7L, null, 2L), Arrays.asList(11L, 1, 8L, null, null))
            )
        );
    }

    /**
     * A breaker trip at any allocation the source makes, a builder at the start of a page or a block it builds, fails the
     * read and leaves nothing charged. The read spans two pages of children, so the trips land in both.
     */
    public void testBreakerTripAtEveryAllocationReleasesEverything() {
        int elements = NestedChildren.PAGE_SIZE + 5;
        long[] qty = new long[elements];
        int[] rowOf = new int[elements];
        for (int e = 0; e < elements; e++) {
            qty[e] = e;
            rowOf[e] = e < NestedChildren.PAGE_SIZE ? 0 : 1;
        }
        int tripped = 0;
        boolean finished = false;
        for (int nth = 1; finished == false; nth++) {
            assertThat("the read must finish once the trip is past its last allocation", nth, lessThan(100));
            Block[] carriers = fold(rowOf, 2, blockFactory.newLongArrayVector(qty, elements).asBlock());
            Page page = new Page(2, carriers);
            TrippingBreaker tripping = new TrippingBreaker(nth);
            BlockFactory trippingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(tripping).build();
            DriverContext trippingContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, trippingFactory, null);
            List<Integer> pages = new ArrayList<>();
            try (
                NestedChildSource source = new ColumnNestedChildSource.Factory(
                    0,
                    new int[] { 1, 1 },
                    new int[] { 2, 2 },
                    List.of(DataType.LONG, DataType.LONG)
                ).get(trippingContext)
            ) {
                source.read(page, loaded -> pages.add(loaded.getPositionCount()));
                finished = true;
                assertThat(pages, equalTo(List.of(NestedChildren.PAGE_SIZE, 5)));
            } catch (CircuitBreakingException e) {
                tripped++;
            } finally {
                page.releaseBlocks();
            }
            assertThat("charged after a trip at allocation " + nth, tripping.getUsed(), equalTo(0L));
        }
        assertThat(tripped, greaterThan(3));
    }

    /** Trips on the {@code nth} charge, and charges everything else without a limit. */
    private static final class TrippingBreaker extends LimitedBreaker {
        private int remaining;

        TrippingBreaker(int nth) {
            super("test", ByteSizeValue.ofGb(1));
            this.remaining = nth;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (bytes > 0 && --remaining == 0) {
                throw new CircuitBreakingException("tripped", bytes, 0, CircuitBreaker.Durability.TRANSIENT);
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }
    }

    private static ColumnNestedChildSource.Factory childSource(int elementsChannel, DataType type) {
        return new ColumnNestedChildSource.Factory(
            elementsChannel,
            new int[] { elementsChannel + 1 },
            new int[] { elementsChannel + 2 },
            List.of(type)
        );
    }

    /** Runs {@code factory}'s operator over {@code page} and returns its output rows, each {@code width} values wide. */
    private List<List<Object>> expand(NestedExpandOperator.Factory factory, Page page, int width) {
        List<List<Object>> rows = new ArrayList<>();
        try (Operator operator = factory.get(context)) {
            operator.addInput(page);
            operator.finish();
            Page out = operator.getOutput();
            try {
                assertThat(out.getBlockCount(), equalTo(width));
                for (int p = 0; p < out.getPositionCount(); p++) {
                    List<Object> row = new ArrayList<>();
                    for (int b = 0; b < width; b++) {
                        row.add(BlockUtils.toJavaObject(out.getBlock(b), p));
                    }
                    rows.add(row);
                }
            } finally {
                out.releaseBlocks();
            }
        }
        return rows;
    }

    private Block[] fold(int[] parents, int rows, Block values) {
        try (IntVector parentVector = blockFactory.newIntArrayVector(parents, parents.length)) {
            return NestedElementColumns.fold(parentVector, new Block[] { values }, rows, blockFactory);
        } finally {
            Releasables.closeExpectNoException(values);
        }
    }

    private Block block(ElementType type, Object... positions) {
        try (Block.Builder builder = type.newBlockBuilder(positions.length, blockFactory)) {
            for (Object position : positions) {
                if (position instanceof List<?> list) {
                    builder.beginPositionEntry();
                    for (Object value : list) {
                        BlockUtils.appendValue(builder, value, type);
                    }
                    builder.endPositionEntry();
                } else {
                    BlockUtils.appendValue(builder, position, type);
                }
            }
            return builder.build();
        }
    }

    private static Block[] concat(Block[] a, Block[] b) {
        Block[] all = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, all, a.length, b.length);
        return all;
    }

    private static BytesRef ref(String value) {
        return new BytesRef(value);
    }
}
