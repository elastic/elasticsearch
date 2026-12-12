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
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BatchMetadata;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.MockBlockFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Expands pages whose list-of-objects column holds elements packed by {@link NestedElements#pack}. Each input page holds the
 * parent's id in channel 0 and the packed column in channel 1; a parent is {@code null} for a null list, and each element holds
 * one value, possibly {@code null}, per packed field.
 */
public class DatasetNestedChildrenTests extends ComputeTestCase {
    private static final ElementType[] PACKED = { ElementType.LONG, ElementType.BYTES_REF, ElementType.INT };
    private static final int COLLECTION = 1;

    /** Two elements, a null list, an empty list, one element with null fields, and three elements. */
    private static final List<List<Object[]>> PARENTS = Arrays.asList(
        List.of(new Object[] { 1L, "x", 10 }, new Object[] { 2L, null, 11 }),
        null,
        List.of(),
        List.<Object[]>of(new Object[] { null, "y", null }),
        List.of(new Object[] { 4L, "z0", 40 }, new Object[] { 5L, "z1", null }, new Object[] { null, null, 42 })
    );

    /** The packed column of {@code parents}; a field in {@code absent} is packed as a field the file does not have. */
    static Block pack(BlockFactory factory, ElementType[] types, List<List<Object[]>> parents, int... absent) {
        int rows = parents.size();
        IntBlock counts;
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(rows)) {
            for (List<Object[]> parent : parents) {
                builder.appendInt(parent == null ? 0 : parent.size());
            }
            counts = builder.build();
        }
        Block[] values = new Block[types.length];
        Block[] nullOrdinals = new Block[types.length];
        for (int f = 0; f < types.length; f++) {
            int field = f;
            if (Arrays.stream(absent).anyMatch(a -> a == field)) {
                values[f] = factory.newConstantNullBlock(rows);
                nullOrdinals[f] = factory.newConstantNullBlock(rows);
                continue;
            }
            try (Block.Builder present = types[f].newBlockBuilder(rows, factory); Block.Builder nulls = factory.newIntBlockBuilder(rows)) {
                for (List<Object[]> parent : parents) {
                    List<Object> fieldValues = new ArrayList<>();
                    List<Object> nullElements = new ArrayList<>();
                    for (int e = 0; parent != null && e < parent.size(); e++) {
                        Object value = parent.get(e)[f];
                        if (value == null) {
                            nullElements.add(e);
                        } else {
                            fieldValues.add(value);
                        }
                    }
                    appendRow(present, fieldValues, types[f]);
                    appendRow(nulls, nullElements, ElementType.INT);
                }
                values[f] = present.build();
                nullOrdinals[f] = nulls.build();
            }
        }
        return NestedElements.pack(counts, values, nullOrdinals);
    }

    private static void appendRow(Block.Builder builder, List<Object> row, ElementType type) {
        if (row.size() == 1) {
            BlockUtils.appendValue(builder, row.getFirst(), type);
        } else if (row.isEmpty()) {
            builder.appendNull();
        } else {
            builder.beginPositionEntry();
            for (Object value : row) {
                BlockUtils.appendValue(builder, value, type);
            }
            builder.endPositionEntry();
        }
    }

    private static Page page(BlockFactory factory, int firstId, Block collection) {
        int rows = collection.getPositionCount();
        return new Page(factory.newIntRangeVector(firstId, firstId + rows).asBlock(), collection);
    }

    /** The rows the expand gives: the parent's id, then the requested packed fields; a parent without elements gets nulls. */
    private static List<List<Object>> expected(List<List<Object[]>> parents, int firstId, int[] slots, int... absent) {
        List<List<Object>> rows = new ArrayList<>();
        for (int p = 0; p < parents.size(); p++) {
            List<Object[]> elements = parents.get(p);
            for (int e = 0; e < Math.max(1, elements == null ? 0 : elements.size()); e++) {
                List<Object> row = new ArrayList<>();
                row.add(firstId + p);
                for (int slot : slots) {
                    boolean missing = elements == null || elements.isEmpty() || Arrays.stream(absent).anyMatch(a -> a == slot);
                    Object value = missing ? null : elements.get(e)[slot];
                    row.add(value instanceof String s ? new BytesRef(s) : value);
                }
                rows.add(row);
            }
        }
        return rows;
    }

    private static ElementType[] types(int[] slots) {
        return Arrays.stream(slots).mapToObj(s -> PACKED[s]).toArray(ElementType[]::new);
    }

    private static DriverContext context(BlockFactory factory) {
        return new DriverContext(factory.bigArrays(), factory, null);
    }

    /** Each row of the operator's pages; checks the column is null in every row and every page fits {@code pageSize}. */
    private static List<List<Object>> rows(List<Page> pages, int pageSize) {
        List<List<Object>> rows = new ArrayList<>();
        for (Page page : pages) {
            try {
                assertThat(page.getPositionCount(), lessThanOrEqualTo(pageSize));
                assertThat("the collection is null after the expand", page.getBlock(COLLECTION).areAllValuesNull(), is(true));
                for (int r = 0; r < page.getPositionCount(); r++) {
                    List<Object> row = new ArrayList<>();
                    row.add(BlockUtils.toJavaObject(page.getBlock(0), r));
                    for (int b = COLLECTION + 1; b < page.getBlockCount(); b++) {
                        row.add(BlockUtils.toJavaObject(page.getBlock(b), r));
                    }
                    rows.add(row);
                }
            } finally {
                page.releaseBlocks();
            }
        }
        return rows;
    }

    private List<List<Object>> expandThroughOperator(List<Page> input, int[] slots, int pageSize) {
        DriverContext context = context(blockFactory());
        Operator.OperatorFactory factory = new NestedExpandOperator.DatasetFactory(COLLECTION, "items", slots, types(slots), pageSize);
        List<List<Object>> rows = rows(new TestDriverRunner().builder(context).input(input).run(factory), pageSize);
        assertThat(context.breaker().getUsed(), equalTo(0L));
        return rows;
    }

    /** The rows and the size of each batch of one expansion opened directly on the source. */
    private static List<List<Object>> expandDirectly(DatasetNestedChildren source, Page page, int maxRows, List<Integer> batches) {
        List<List<Object>> rows = new ArrayList<>();
        try (NestedExpansion expansion = source.expand(page, maxRows)) {
            while (expansion.hasNext()) {
                NestedExpansion.Rows batch = expansion.next();
                try {
                    batches.add(batch.count());
                    for (int r = 0; r < batch.count(); r++) {
                        List<Object> row = new ArrayList<>();
                        row.add(BlockUtils.toJavaObject(page.getBlock(0), batch.positions()[batch.offset() + r]));
                        for (Block field : batch.fields()) {
                            row.add(BlockUtils.toJavaObject(field, r));
                        }
                        rows.add(row);
                    }
                } finally {
                    Releasables.closeExpectNoException(batch.fields());
                }
            }
        }
        return rows;
    }

    public void testRowShapes() {
        BlockFactory factory = blockFactory();
        int[] slots = { 0, 1, 2 };
        List<List<Object>> rows = expandThroughOperator(List.of(page(factory, 0, pack(factory, PACKED, PARENTS))), slots, 100);
        assertThat(rows, equalTo(expected(PARENTS, 0, slots)));
        assertThat(rows.get(2), equalTo(Arrays.asList(1, null, null, null)));
        assertThat(rows.get(4), equalTo(Arrays.asList(3, null, new BytesRef("y"), null)));
    }

    public void testFieldsInAnotherOrderAndASubset() {
        BlockFactory factory = blockFactory();
        int[] slots = { 2, 0 };
        List<List<Object>> rows = expandThroughOperator(List.of(page(factory, 0, pack(factory, PACKED, PARENTS))), slots, 100);
        assertThat(rows, equalTo(expected(PARENTS, 0, slots)));
        assertThat(rows.getFirst(), equalTo(List.of(0, 10, 1L)));
    }

    public void testAbsentFieldIsNullInEveryRow() {
        BlockFactory factory = blockFactory();
        int[] slots = { 1, 0 };
        List<List<Object>> rows = expandThroughOperator(List.of(page(factory, 0, pack(factory, PACKED, PARENTS, 1))), slots, 100);
        assertThat(rows, equalTo(expected(PARENTS, 0, slots, 1)));
    }

    public void testNoFieldsOnlyMultipliesRows() {
        BlockFactory factory = blockFactory();
        int[] slots = {};
        List<List<Object>> rows = expandThroughOperator(List.of(page(factory, 0, pack(factory, PACKED, PARENTS))), slots, 3);
        assertThat(rows, equalTo(List.of(List.of(0), List.of(0), List.of(1), List.of(2), List.of(3), List.of(4), List.of(4), List.of(4))));
    }

    public void testAllNullCollectionGivesOneNullRowPerParent() {
        BlockFactory factory = blockFactory();
        int[] slots = { 0, 1 };
        List<List<Object>> rows = expandThroughOperator(List.of(page(factory, 7, factory.newConstantNullBlock(3))), slots, 100);
        assertThat(rows, equalTo(List.of(Arrays.asList(7, null, null), Arrays.asList(8, null, null), Arrays.asList(9, null, null))));
    }

    /** A column that arrives as values rather than elements means the read request was lost: fail, never expand to nulls. */
    public void testWrongShapedBlockFailsNamingTheColumn() {
        BlockFactory factory = blockFactory();
        DriverContext context = context(factory);
        try (
            DatasetNestedChildren source = new DatasetNestedChildren(context, COLLECTION, "items", new int[] { 0 }, types(new int[] { 0 }))
        ) {
            Block ints = factory.newIntArrayVector(new int[] { 1, 2 }, 2).asBlock();
            Page wrong = page(factory, 0, ints);
            try {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> source.expand(wrong, 10));
                assertThat(e.getMessage(), containsString("[items]"));
                assertThat(e.getMessage(), containsString("[INT]"));
            } finally {
                wrong.releaseBlocks();
            }
            Page right = page(factory, 0, pack(factory, PACKED, PARENTS));
            try {
                assertThat(expandDirectly(source, right, 10, new ArrayList<>()), equalTo(expected(PARENTS, 0, new int[] { 0 })));
            } finally {
                right.releaseBlocks();
            }
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** Batches follow the rules of {@link NestedExpansion}, for row limits below, at and above a parent's element count. */
    public void testBatchesFollowTheExpansionRules() {
        assertBatches(new int[] { 1, 5, 1 }, 2, List.of(1, 2, 2, 1, 1));
        assertBatches(new int[] { 2, 3 }, 4, List.of(2, 3));
        assertBatches(new int[] { 3, 3 }, 3, List.of(3, 3));
        assertBatches(new int[] { 2, 0, 3 }, 10, List.of(6));
        assertBatches(new int[] { 0, 4, 0 }, 3, List.of(1, 3, 1, 1));
    }

    private void assertBatches(int[] counts, int maxRows, List<Integer> expectedBatches) {
        List<List<Object[]>> parents = new ArrayList<>();
        for (int p = 0; p < counts.length; p++) {
            List<Object[]> elements = new ArrayList<>();
            for (int e = 0; e < counts[p]; e++) {
                elements.add(new Object[] { 100L * p + e, "e" + e, e });
            }
            parents.add(elements);
        }
        BlockFactory factory = blockFactory();
        DriverContext context = context(factory);
        int[] slots = { 1, 0 };
        List<Integer> batches = new ArrayList<>();
        Page page = page(factory, 0, pack(factory, PACKED, parents));
        try (DatasetNestedChildren source = new DatasetNestedChildren(context, COLLECTION, "items", slots, types(slots))) {
            assertThat(expandDirectly(source, page, maxRows, batches), equalTo(expected(parents, 0, slots)));
        } finally {
            page.releaseBlocks();
        }
        assertThat(batches, equalTo(expectedBatches));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** Random pages, some filtered or repeating parents, through the operator: every row once and in order. */
    public void testManyPagesThroughTheOperator() {
        BlockFactory factory = blockFactory();
        List<Page> input = new ArrayList<>();
        List<List<Object>> expected = new ArrayList<>();
        int[] slots = randomBoolean() ? new int[] { 0, 1, 2 } : new int[] { 2, 1 };
        int firstId = 0;
        for (int i = between(2, 6); i > 0; i--) {
            List<List<Object[]>> parents = randomParents(between(0, 30));
            Page page = page(factory, firstId, pack(factory, PACKED, parents));
            if (parents.isEmpty() == false && randomBoolean()) {
                int[] positions = { 0, between(0, parents.size() - 1), parents.size() - 1, 0 };
                Page filtered = page.filter(true, positions);
                page.releaseBlocks();
                page = filtered;
                for (int p : positions) {
                    expected.addAll(expected(Collections.singletonList(parents.get(p)), firstId + p, slots));
                }
            } else {
                expected.addAll(expected(parents, firstId, slots));
            }
            input.add(page);
            firstId += parents.size();
        }
        int pageSize = between(1, 12);
        assertThat(expandThroughOperator(input, slots, pageSize), equalTo(expected));
    }

    private static List<List<Object[]>> randomParents(int count) {
        List<List<Object[]>> parents = new ArrayList<>();
        for (int p = 0; p < count; p++) {
            if (rarely()) {
                parents.add(null);
                continue;
            }
            List<Object[]> elements = new ArrayList<>();
            for (int e = between(0, 6); e > 0; e--) {
                elements.add(
                    new Object[] {
                        randomBoolean() ? null : randomLong(),
                        randomBoolean() ? null : randomAlphaOfLength(3),
                        randomBoolean() ? null : randomInt() }
                );
            }
            parents.add(elements);
        }
        return parents;
    }

    /** Closing an expansion before its last rows, then the operator before its last page, leaves nothing charged. */
    public void testClosingMidExpansionReleasesEverything() {
        BlockFactory factory = blockFactory();
        DriverContext context = context(factory);
        int[] slots = { 0, 1 };
        try (DatasetNestedChildren source = new DatasetNestedChildren(context, COLLECTION, "items", slots, types(slots))) {
            for (int i = 0; i < 2; i++) {
                Page page = page(factory, 0, pack(factory, PACKED, PARENTS));
                try (NestedExpansion expansion = source.expand(page, 2)) {
                    Releasables.closeExpectNoException(expansion.next().fields());
                    assertThat(expansion.hasNext(), is(true));
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));

        Operator operator = new NestedExpandOperator.DatasetFactory(COLLECTION, "items", slots, types(slots), 1).get(context);
        operator.addInput(page(factory, 0, pack(factory, PACKED, PARENTS)));
        operator.getOutput().releaseBlocks();
        assertThat(operator.canProduceMoreDataWithoutExtraInput(), is(true));
        operator.close();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** Trips the breaker at each charge in turn of a two-page run, and checks every trip leaves nothing charged. */
    public void testBreakerTripAtEveryChargeLeaksNothing() {
        int charges = runTrippingAt(Integer.MAX_VALUE);
        assertThat(charges, greaterThan(4));
        for (int tripAt = 1; tripAt <= charges; tripAt++) {
            runTrippingAt(tripAt);
        }
    }

    /** Runs two pages through the operator with a breaker that trips at charge {@code tripAt}; returns the charges made. */
    private int runTrippingAt(int tripAt) {
        BlockFactory inputFactory = blockFactory();
        List<Page> input = List.of(
            page(inputFactory, 0, pack(inputFactory, PACKED, PARENTS)),
            page(inputFactory, 5, pack(inputFactory, PACKED, PARENTS, 1))
        );
        TrippingBreaker breaker = new TrippingBreaker(tripAt);
        MockBlockFactory factory = new MockBlockFactory(BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker));
        int[] slots = { 1, 2 };
        Operator.OperatorFactory operator = new NestedExpandOperator.DatasetFactory(COLLECTION, "items", slots, types(slots), 3);
        try {
            List<Page> output = new TestDriverRunner().builder(context(factory)).input(input).run(operator);
            assertThat("the run tripped but finished", breaker.charges < tripAt, is(true));
            rows(output, 3);
        } catch (CircuitBreakingException e) {
            assertThat(e.getMessage(), equalTo(TrippingBreaker.MESSAGE));
        }
        factory.ensureAllBlocksAreReleased();
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(inputFactory.breaker().getUsed(), equalTo(0L));
        return breaker.charges;
    }

    /** Trips at the {@code tripAt}th positive charge and otherwise tracks what is charged. */
    private static final class TrippingBreaker extends NoopCircuitBreaker {
        static final String MESSAGE = "tripped on purpose";
        private final int tripAt;
        private int charges;
        private long used;

        TrippingBreaker(int tripAt) {
            super(CircuitBreaker.REQUEST);
            this.tripAt = tripAt;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (bytes > 0 && ++charges == tripAt) {
                throw new CircuitBreakingException(MESSAGE, bytes, used, Durability.TRANSIENT);
            }
            used += bytes;
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
        }

        @Override
        public long getUsed() {
            return used;
        }
    }

    /** Closing the source a second time, after an expansion, releases nothing twice and leaves nothing charged. */
    public void testSecondCloseIsHarmless() {
        BlockFactory factory = blockFactory();
        DriverContext context = context(factory);
        int[] slots = { 0, 1 };
        DatasetNestedChildren source = new DatasetNestedChildren(context, COLLECTION, "items", slots, types(slots));
        Page page = page(factory, 0, pack(factory, PACKED, PARENTS));
        try (NestedExpansion expansion = source.expand(page, 2)) {
            Releasables.closeExpectNoException(expansion.next().fields());
        } finally {
            page.releaseBlocks();
        }
        source.close();
        source.close();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** The repeated rows keep the batch the input page belongs to, which a consumer of batched pages reads. */
    public void testRepeatedKeepsTheBatchMetadata() {
        BlockFactory factory = blockFactory();
        DriverContext context = context(factory);
        int[] slots = { 0 };
        BatchMetadata batch = new BatchMetadata(randomNonNegativeLong(), between(0, 10), randomBoolean());
        Page input = page(factory, 0, pack(factory, PACKED, PARENTS));
        Page page = new Page(batch, input.getBlock(0), input.getBlock(COLLECTION));
        try (DatasetNestedChildren source = new DatasetNestedChildren(context, COLLECTION, "items", slots, types(slots))) {
            Page repeated = source.repeated(page);
            try {
                assertThat(repeated.batchMetadata(), equalTo(batch));
                assertThat(repeated.getBlock(COLLECTION).areAllValuesNull(), is(true));
            } finally {
                repeated.releaseBlocks();
            }
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** A {@code repeated} that fails leaves the page with the caller and releases the null column and references it took. */
    public void testRepeatedThatFailsReleasesWhatItTook() {
        BlockFactory factory = blockFactory();
        DriverContext context = context(factory);
        int[] slots = { 0 };
        Page page = page(factory, 0, pack(factory, PACKED, PARENTS));
        // A released block cannot be referenced again, so taking a reference to the ids fails after the null column is built.
        page.getBlock(0).close();
        try (DatasetNestedChildren source = new DatasetNestedChildren(context, COLLECTION, "items", slots, types(slots))) {
            expectThrows(IllegalStateException.class, () -> source.repeated(page));
            assertThat(page.getBlock(COLLECTION).isReleased(), is(false));
        } finally {
            page.getBlock(COLLECTION).close();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testFactoryRefusesWhatItCannotRead() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new NestedExpandOperator.DatasetFactory(COLLECTION, "items", new int[] { 0 }, new ElementType[] { ElementType.DOC }, 10)
        );
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND cannot read element fields of type [DOC] of [items]"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> new NestedExpandOperator.DatasetFactory(COLLECTION, "items", new int[] { 0, 1 }, types(new int[] { 0 }), 10)
        );
        assertThat(e.getMessage(), containsString("expected one element type per field of [items]"));
        expectThrows(
            IllegalArgumentException.class,
            () -> new NestedExpandOperator.DatasetFactory(COLLECTION, "items", new int[] { -1 }, types(new int[] { 0 }), 10)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new NestedExpandOperator.DatasetFactory(COLLECTION, "items", new int[0], new ElementType[0], 0)
        );
        assertThat(
            new NestedExpandOperator.DatasetFactory(COLLECTION, "items", new int[0], new ElementType[0], 1).describe(),
            equalTo("NestedExpandOperator[path=items]")
        );
    }
}
