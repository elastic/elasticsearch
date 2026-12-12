/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Expands parents through {@link NestedExpander} over an in-memory {@link NestedChildCursor}, so the rows it gives are checked
 * without any particular source of children.
 */
public class NestedExpansionTests extends ComputeTestCase {
    /**
     * Parent {@code p} has {@code children[p]} children, child {@code c} of it holds {@code 100 * p + c} in each field, and loaded
     * children are given in parts of at most {@code part}. Like a reader, it holds the loaded children as blocks until they are all
     * given, and releases them when its expansion closes first.
     */
    private static final class FakeCursor implements NestedChildCursor {
        private final BlockFactory blockFactory;
        private final int[] children;
        private final int fields;
        private final int part;
        private int parent;
        private int child;
        private long[] pending = new long[0];
        private int given;
        private int loads;
        private Block[] held;
        private int closes;

        FakeCursor(BlockFactory blockFactory, int[] children, int fields, int part) {
            this.blockFactory = blockFactory;
            this.children = children;
            this.fields = fields;
            this.part = part;
        }

        @Override
        public boolean enter(int position) {
            parent = position;
            child = 0;
            return children[position] > 0;
        }

        @Override
        public boolean take(int ordinal, int[][] handles) {
            if (handles.length > 0) {
                handles[0][ordinal] = 100 * parent + child;
            }
            return ++child < children[parent];
        }

        @Override
        public void load(int count, int[][] handles) {
            assertThat(given, equalTo(pending.length));
            loads++;
            pending = new long[count];
            for (int i = 0; i < count; i++) {
                pending[i] = handles[0][i];
            }
            given = 0;
            held = new Block[fields];
            for (int f = 0; f < fields; f++) {
                held[f] = blockFactory.newLongArrayVector(pending, count).asBlock();
            }
        }

        @Override
        public Block[] loaded() {
            int count = Math.min(part, pending.length - given);
            assertThat(count, greaterThan(0));
            long[] values = Arrays.copyOfRange(pending, given, given + count);
            given += count;
            Block[] blocks = new Block[fields];
            for (int f = 0; f < fields; f++) {
                blocks[f] = blockFactory.newLongArrayVector(values, count).asBlock();
            }
            if (given == pending.length) {
                releaseHeld();
            }
            return blocks;
        }

        @Override
        public void expansionClosed() {
            closes++;
            releaseHeld();
        }

        private void releaseHeld() {
            if (held != null) {
                Releasables.closeExpectNoException(held);
                held = null;
            }
        }
    }

    private DriverContext context() {
        BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }

    private static ElementType[] longs(int fields) {
        ElementType[] types = new ElementType[fields];
        Arrays.fill(types, ElementType.LONG);
        return types;
    }

    /** Each row as its parent followed by its field values, a null for a missing value; and the row count of each batch. */
    private static List<List<Object>> expandAll(NestedExpansion expansion, int maxRows, List<Integer> batches) {
        List<List<Object>> rows = new ArrayList<>();
        while (expansion.hasNext()) {
            NestedExpansion.Rows page = expansion.next();
            try {
                assertThat(page.count(), lessThanOrEqualTo(maxRows));
                batches.add(page.count());
                for (int r = 0; r < page.count(); r++) {
                    List<Object> row = new ArrayList<>();
                    row.add(page.positions()[page.offset() + r]);
                    for (Block field : page.fields()) {
                        assertThat(field.getPositionCount(), equalTo(page.count()));
                        row.add(field.isNull(r) ? null : ((LongBlock) field).getLong(field.getFirstValueIndex(r)));
                    }
                    rows.add(row);
                }
            } finally {
                Releasables.closeExpectNoException(page.fields());
            }
        }
        return rows;
    }

    private static List<List<Object>> expected(int[] children, int fields) {
        List<List<Object>> rows = new ArrayList<>();
        for (int p = 0; p < children.length; p++) {
            for (int c = 0; c < Math.max(1, children[p]); c++) {
                List<Object> row = new ArrayList<>();
                row.add(p);
                for (int f = 0; f < fields; f++) {
                    row.add(children[p] == 0 ? null : (long) (100 * p + c));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    private List<List<Object>> expand(int[] children, int fields, int part, int maxRows, List<Integer> batches) {
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, fields, part);
        List<List<Object>> rows;
        try (
            NestedExpander expander = new NestedExpander(context, "test", longs(fields), 1);
            NestedExpansion expansion = expander.expand(children.length, maxRows, () -> cursor)
        ) {
            rows = expandAll(expansion, maxRows, batches);
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
        return rows;
    }

    public void testParentWithoutChildrenGetsOneNullRow() {
        int[] children = { 2, 0, 1 };
        List<List<Object>> rows = expand(children, 2, Integer.MAX_VALUE, 10, new ArrayList<>());
        assertThat(rows, equalTo(List.of(List.of(0, 0L, 0L), List.of(0, 1L, 1L), Arrays.asList(1, null, null), List.of(2, 200L, 200L))));
    }

    public void testParentIsNotSplitWhenItFitsAnEmptyBatch() {
        int[] children = { 2, 3 };
        List<Integer> batches = new ArrayList<>();
        List<List<Object>> rows = expand(children, 1, Integer.MAX_VALUE, 4, batches);
        assertThat(batches, equalTo(List.of(2, 3)));
        assertThat(rows, equalTo(expected(children, 1)));
    }

    public void testSplitParentSharesBatchesWithNoOther() {
        int[] children = { 1, 5, 1 };
        List<Integer> batches = new ArrayList<>();
        List<List<Object>> rows = expand(children, 1, Integer.MAX_VALUE, 2, batches);
        assertThat(batches, equalTo(List.of(1, 2, 2, 1, 1)));
        assertThat(rows, equalTo(expected(children, 1)));
    }

    public void testPartialLoadsStillGiveEveryRowOnce() {
        int[] children = new int[between(1, 40)];
        for (int p = 0; p < children.length; p++) {
            children[p] = between(0, 7);
        }
        int fields = between(1, 3);
        List<List<Object>> rows = expand(children, fields, between(1, 5), between(1, 10), new ArrayList<>());
        assertThat(rows, equalTo(expected(children, fields)));
    }

    public void testNoFieldsOnlyCounts() {
        int[] children = { 3, 0, 2 };
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, 0, Integer.MAX_VALUE);
        List<List<Object>> rows;
        try (
            NestedExpander expander = new NestedExpander(context, "test", new ElementType[0], 1);
            NestedExpansion expansion = expander.expand(children.length, 4, () -> cursor)
        ) {
            rows = expandAll(expansion, 4, new ArrayList<>());
        }
        assertThat(rows, equalTo(List.of(List.of(0), List.of(0), List.of(0), List.of(1), List.of(2), List.of(2))));
        assertThat(cursor.loads, equalTo(0));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testBuffersReserveTwoPlusHandleArrays() {
        int handleInts = between(0, 4);
        int[] children = new int[10];
        Arrays.fill(children, 1);
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, 0, Integer.MAX_VALUE);
        try (NestedExpander expander = new NestedExpander(context, "test", new ElementType[0], handleInts)) {
            long before = context.breaker().getUsed();
            try (NestedExpansion expansion = expander.expand(children.length, 10, () -> cursor)) {
                assertThat(context.breaker().getUsed(), equalTo(before));
                assertThat(expansion.next().count(), equalTo(10));
                assertThat(expansion.hasNext(), is(false));
            }
            assertThat(context.breaker().getUsed() - before, equalTo((2L + handleInts) * 10 * Integer.BYTES));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testClosingMidExpansionReleasesEverything() {
        int[] children = { 4, 0, 6, 3 };
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, 2, 1);
        try (NestedExpander expander = new NestedExpander(context, "test", longs(2), 1)) {
            NestedExpansion expansion = expander.expand(children.length, 4, () -> cursor);
            NestedExpansion.Rows rows = expansion.next();
            Releasables.closeExpectNoException(rows.fields());
            assertThat(expansion.hasNext(), is(true));
            assertThat(context.breaker().getUsed(), greaterThan(0L));
            expansion.close();
            assertThat(expansion.hasNext(), is(false));
            expander.expand(children.length, 4, () -> cursor).close();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** Closing an expansion before its loaded children are all given tells the cursor once, and the cursor releases them. */
    public void testClosingMidExpansionTellsTheCursorOnceSoItReleasesWhatItHolds() {
        int[] children = { 4, 0, 6, 3 };
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, 2, 1);
        try (NestedExpander expander = new NestedExpander(context, "test", longs(2), 1)) {
            NestedExpansion expansion = expander.expand(children.length, 4, () -> cursor);
            Releasables.closeExpectNoException(expansion.next().fields());
            assertThat("the cursor still holds the children not yet given", cursor.held, notNullValue());
            assertThat(cursor.closes, equalTo(0));
            expansion.close();
            assertThat(cursor.closes, equalTo(1));
            assertThat(cursor.held, nullValue());
            expansion.close();
            assertThat("closing again does not tell it again", cursor.closes, equalTo(1));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /** An expansion that gives every row tells the cursor once, when it is closed. */
    public void testFullDrainTellsTheCursorOnce() {
        int[] children = { 2, 0, 3 };
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, 1, 2);
        try (NestedExpander expander = new NestedExpander(context, "test", longs(1), 1)) {
            NestedExpansion expansion = expander.expand(children.length, 4, () -> cursor);
            assertThat(expandAll(expansion, 4, new ArrayList<>()), equalTo(expected(children, 1)));
            assertThat(cursor.closes, equalTo(0));
            expansion.close();
            assertThat(cursor.closes, equalTo(1));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /**
     * A source that fails to repeat the page leaves the page with the operator, which releases it once, and the operator closes the
     * expansion it opened, so the next page expands.
     */
    public void testRepeatingThePageFailingClosesTheExpansionAndReleasesThePageOnce() {
        int[] children = { 2, 0, 1 };
        DriverContext context = context();
        FakeCursor cursor = new FakeCursor(context.blockFactory(), children, 1, Integer.MAX_VALUE);
        NestedExpander expander = new NestedExpander(context, "test", longs(1), 1);
        AtomicBoolean fail = new AtomicBoolean(true);
        NestedChildSource source = new NestedChildSource() {
            @Override
            public NestedExpansion expand(Page page, int maxRows) {
                return expander.expand(page.getPositionCount(), maxRows, () -> cursor);
            }

            @Override
            public Page repeated(Page page) {
                if (fail.getAndSet(false)) {
                    throw new IllegalStateException("cannot repeat");
                }
                return page;
            }

            @Override
            public void close() {
                expander.close();
            }
        };
        try (NestedExpandOperator operator = new NestedExpandOperator("test", source, 10)) {
            Block first = context.blockFactory().newConstantIntBlockWith(7, children.length);
            first.incRef();
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> operator.addInput(new Page(first)));
            assertThat(e.getMessage(), equalTo("cannot repeat"));
            assertThat(cursor.closes, equalTo(1));
            assertThat("the operator released the page but not the reference the test kept", first.hasReferences(), is(true));
            first.decRef();
            assertThat("and released it only once", first.isReleased(), is(true));

            operator.addInput(new Page(context.blockFactory().newConstantIntBlockWith(7, children.length)));
            Page out = operator.getOutput();
            try {
                assertThat(out.getPositionCount(), equalTo(4));
                assertThat(out.getBlockCount(), equalTo(2));
            } finally {
                out.releaseBlocks();
            }
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }
}
