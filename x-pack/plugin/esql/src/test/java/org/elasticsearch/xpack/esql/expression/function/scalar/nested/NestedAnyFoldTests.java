/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * The reduction of {@link NestedAnyFold} over the results a body gives for the elements of each row. The bodies are the smallest
 * ones that give the shapes the reduction reads: a body that hands back the results it is given, one that compares a child field
 * so a missing field makes the result {@code null}, and one that reads no field at all.
 */
public class NestedAnyFoldTests extends ComputeTestCase {
    /** A single {@code true} element result. */
    private static final List<Boolean> TRUE = List.of(true);
    private static final List<Boolean> FALSE = List.of(false);
    /** No value, as a body over a missing child field gives. */
    private static final List<Boolean> NULL = List.of();
    private static final List<Boolean> MULTIVALUED = List.of(true, false);
    private static final List<Boolean> MULTIVALUED_FALSE = List.of(false, false);

    public void testATrueElementWinsOverAnUnknownOne() {
        assertFold(List.of(List.of(NULL, TRUE)), Arrays.asList(true));
        assertFold(List.of(List.of(MULTIVALUED, TRUE)), Arrays.asList(true));
    }

    public void testAnUnknownElementWithoutATrueOneIsNull() {
        assertFold(List.of(List.of(FALSE, NULL)), Arrays.asList((Boolean) null));
    }

    /** Several values are unknown whatever they are, so a multivalued result without a true is not false either. */
    public void testAMultivaluedElementResultIsUnknown() {
        assertFold(List.of(List.of(FALSE, MULTIVALUED)), Arrays.asList((Boolean) null));
        assertFold(List.of(List.of(FALSE, MULTIVALUED_FALSE)), Arrays.asList((Boolean) null));
    }

    public void testEveryElementFalseIsFalse() {
        assertFold(List.of(List.of(FALSE, FALSE, FALSE)), Arrays.asList(false));
    }

    public void testARowWithoutElementsIsFalse() {
        assertFold(List.of(List.of()), Arrays.asList(false));
    }

    public void testATrueLastElementIsRead() {
        assertFold(List.of(List.of(FALSE, FALSE, TRUE)), Arrays.asList(true));
    }

    public void testSeveralRowsInOneCall() {
        assertFold(
            List.of(List.of(FALSE, TRUE), List.of(), List.of(NULL), List.of(FALSE), List.of(MULTIVALUED, TRUE)),
            Arrays.asList(true, false, null, false, true)
        );
    }

    public void testAnEmptyBatch() {
        assertFold(List.of(), List.of());
    }

    /** A null list and an empty list both reach the fold as a row of no elements, so both are false. */
    public void testANullListIsFalse() {
        assertFold(List.of(List.of(), List.of(TRUE)), Arrays.asList(false, true));
    }

    /** The fold reads a body's result, so a child field that is missing makes the row unknown rather than false. */
    public void testAMissingChildFieldIsUnknown() {
        BlockFactory blockFactory = blockFactory();
        int[] elementsPerRow = { 3, 2, 1 };
        try (
            LongBlock prices = prices(blockFactory, Arrays.asList(1L, null, 2L, 1L, 2L, 7L));
            ExpressionEvaluator body = new PriceAbove(blockFactory, 5L);
            BooleanBlock folded = NestedAnyFold.fold(blockFactory, body, new Page(prices), elementsPerRow)
        ) {
            assertThat(booleans(folded), equalTo(Arrays.asList(null, false, true)));
        }
    }

    public void testABodyThatReadsNoFieldIsEvaluatedOnce() {
        for (List<Boolean> shape : List.of(TRUE, FALSE, NULL, MULTIVALUED)) {
            Boolean expected = shape.size() == 1 ? shape.getFirst() : null;
            BlockFactory blockFactory = blockFactory();
            int[] elementsPerRow = { 2, 0, 1 };
            Constant body = new Constant(blockFactory, shape);
            try (BooleanBlock folded = NestedAnyFold.fold(blockFactory, body, new Page(3), elementsPerRow)) {
                assertThat(booleans(folded), equalTo(Arrays.asList(expected, false, expected)));
            } finally {
                body.close();
            }
            assertThat("a constant body is evaluated once per batch", body.calls, equalTo(1));
        }
    }

    public void testABodyThatReadsNoFieldIsNotEvaluatedForAnEmptyBatch() {
        BlockFactory blockFactory = blockFactory();
        Constant body = new Constant(blockFactory, TRUE);
        try (BooleanBlock folded = NestedAnyFold.fold(blockFactory, body, new Page(0), new int[] { 0, 0 })) {
            assertThat(booleans(folded), equalTo(Arrays.asList(false, false)));
        } finally {
            body.close();
        }
        assertThat(body.calls, equalTo(0));
    }

    public void testElementsThatDoNotAddUpToTheBatchAreRefused() {
        BlockFactory blockFactory = blockFactory();
        try (BooleanBlock results = results(blockFactory, List.of(TRUE, TRUE)); ExpressionEvaluator body = new HandBack()) {
            Page elements = new Page(results);
            IllegalArgumentException tooFew = expectThrows(
                IllegalArgumentException.class,
                () -> NestedAnyFold.fold(blockFactory, body, elements, new int[] { 1 })
            );
            assertThat(tooFew.getMessage(), equalTo("NESTED_ANY got [2] elements for rows holding [1]"));

            IllegalArgumentException tooMany = expectThrows(
                IllegalArgumentException.class,
                () -> NestedAnyFold.fold(blockFactory, body, elements, new int[] { 2, 1 })
            );
            assertThat(tooMany.getMessage(), equalTo("NESTED_ANY got [2] elements for rows holding [3]"));
        }
    }

    public void testElementCountsThatOverflowAnIntAreRefused() {
        BlockFactory blockFactory = blockFactory();
        try (BooleanBlock results = results(blockFactory, List.of(TRUE)); ExpressionEvaluator body = new HandBack()) {
            Page elements = new Page(results);
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedAnyFold.fold(blockFactory, body, elements, new int[] { Integer.MAX_VALUE, Integer.MAX_VALUE, 3 })
            );
            assertThat(e.getMessage(), equalTo("NESTED_ANY got [1] elements for rows holding [4294967297]"));
        }
    }

    public void testARowOfFewerThanNoElementsIsRefused() {
        BlockFactory blockFactory = blockFactory();
        try (BooleanBlock results = results(blockFactory, List.of(TRUE)); ExpressionEvaluator body = new HandBack()) {
            Page elements = new Page(results);
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedAnyFold.fold(blockFactory, body, elements, new int[] { 2, -1 })
            );
            assertThat(e.getMessage(), equalTo("NESTED_ANY got [-1] elements for row [1]"));
        }
    }

    /**
     * The same rows through the batch entry point and through the reduction the index path drives, which reads the elements of
     * several rows in pages and gives each element's row position, must give the same block.
     */
    public void testTheBatchAndTheIndexPathReduceTheSameWay() {
        List<List<List<Boolean>>> rows = randomRows();
        BlockFactory blockFactory = blockFactory();
        List<List<Boolean>> elements = rows.stream().flatMap(List::stream).toList();
        int[] elementsPerRow = rows.stream().mapToInt(List::size).toArray();
        try (
            BooleanBlock all = results(blockFactory, elements);
            ExpressionEvaluator body = new HandBack();
            BooleanBlock batch = NestedAnyFold.fold(blockFactory, body, new Page(all), elementsPerRow);
            BooleanBlock paged = paged(blockFactory, body, rows)
        ) {
            assertThat(booleans(paged), equalTo(booleans(batch)));
        }
    }

    public void testNothingIsHeldAfterABodyFails() {
        BlockFactory blockFactory = blockFactory();
        try (BooleanBlock results = results(blockFactory, List.of(TRUE, FALSE)); ExpressionEvaluator body = new Failing()) {
            Page elements = new Page(results);
            expectThrows(ArithmeticException.class, () -> NestedAnyFold.fold(blockFactory, body, elements, new int[] { 1, 1 }));
        }
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    public void testNothingIsHeldWhenTheBreakerTrips() {
        testWithCrankyBlockFactory(blockFactory -> {
            List<List<Boolean>> elements = List.of(TRUE, NULL, FALSE, MULTIVALUED);
            try (BooleanBlock results = results(blockFactory, elements); ExpressionEvaluator body = new HandBack()) {
                try (BooleanBlock folded = NestedAnyFold.fold(blockFactory, body, new Page(results), new int[] { 2, 1, 1 })) {
                    assertThat(booleans(folded), equalTo(Arrays.asList(true, false, null)));
                }
            }
        });
    }

    /** As {@link #testNothingIsHeldWhenTheBreakerTrips}, with a body whose own block the fold has to release. */
    public void testNothingIsHeldWhenTheBreakerTripsOnABodyThatAllocates() {
        testWithCrankyBlockFactory(blockFactory -> {
            try (
                LongBlock prices = prices(blockFactory, Arrays.asList(1L, null, 7L));
                ExpressionEvaluator body = new PriceAbove(blockFactory, 5L)
            ) {
                try (BooleanBlock folded = NestedAnyFold.fold(blockFactory, body, new Page(prices), new int[] { 2, 1 })) {
                    assertThat(booleans(folded), equalTo(Arrays.asList(null, true)));
                }
            }
        });
    }

    /** Reduces {@code rows} as the index path does: in pages of elements carrying the row position of each element. */
    private BooleanBlock paged(BlockFactory blockFactory, ExpressionEvaluator body, List<List<List<Boolean>>> rows) {
        NestedAnyFold fold = new NestedAnyFold(blockFactory, rows.size());
        List<List<Boolean>> page = new ArrayList<>();
        List<Integer> positions = new ArrayList<>();
        int pageSize = between(1, 8);
        for (int row = 0; row < rows.size(); row++) {
            for (List<Boolean> element : rows.get(row)) {
                if (fold.needsMoreElements(row) == false) {
                    continue;
                }
                page.add(element);
                positions.add(row);
                if (page.size() == pageSize) {
                    add(blockFactory, body, fold, page, positions);
                    page.clear();
                    positions.clear();
                }
            }
        }
        if (page.isEmpty() == false) {
            add(blockFactory, body, fold, page, positions);
        }
        return fold.build();
    }

    private void add(
        BlockFactory blockFactory,
        ExpressionEvaluator body,
        NestedAnyFold fold,
        List<List<Boolean>> page,
        List<Integer> positions
    ) {
        try (
            BooleanBlock results = results(blockFactory, page);
            IntVector rows = blockFactory.newIntArrayVector(positions.stream().mapToInt(Integer::intValue).toArray(), positions.size())
        ) {
            Page elements = new Page(results);
            fold.add(body, elements, rows);
        }
    }

    private List<List<List<Boolean>>> randomRows() {
        List<List<Boolean>> shapes = List.of(TRUE, FALSE, NULL, MULTIVALUED, MULTIVALUED_FALSE);
        List<List<List<Boolean>>> rows = new ArrayList<>();
        int rowCount = between(0, 20);
        for (int row = 0; row < rowCount; row++) {
            List<List<Boolean>> elements = new ArrayList<>();
            int elementCount = between(0, 5);
            for (int element = 0; element < elementCount; element++) {
                elements.add(randomFrom(shapes));
            }
            rows.add(elements);
        }
        return rows;
    }

    private void assertFold(List<List<List<Boolean>>> rows, List<Boolean> expected) {
        BlockFactory blockFactory = blockFactory();
        List<List<Boolean>> elements = rows.stream().flatMap(List::stream).toList();
        int[] elementsPerRow = rows.stream().mapToInt(List::size).toArray();
        try (
            BooleanBlock results = results(blockFactory, elements);
            ExpressionEvaluator body = new HandBack();
            BooleanBlock folded = NestedAnyFold.fold(blockFactory, body, new Page(elements.size(), results), elementsPerRow)
        ) {
            assertThat(booleans(folded), equalTo(expected));
        }
    }

    private static List<Boolean> booleans(BooleanBlock block) {
        List<Boolean> values = new ArrayList<>(block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            assertThat(block.getValueCount(position), equalTo(block.isNull(position) ? 0 : 1));
            values.add(block.isNull(position) ? null : block.getBoolean(block.getFirstValueIndex(position)));
        }
        return values;
    }

    /** One position per element, with no value where the element's result is {@link #NULL} and several where it is multivalued. */
    private static BooleanBlock results(BlockFactory blockFactory, List<List<Boolean>> elements) {
        try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(elements.size())) {
            for (List<Boolean> element : elements) {
                if (element.isEmpty()) {
                    builder.appendNull();
                } else if (element.size() == 1) {
                    builder.appendBoolean(element.getFirst());
                } else {
                    builder.beginPositionEntry();
                    for (Boolean value : element) {
                        builder.appendBoolean(value);
                    }
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    private static LongBlock prices(BlockFactory blockFactory, List<Long> elements) {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(elements.size())) {
            for (Long element : elements) {
                if (element == null) {
                    builder.appendNull();
                } else {
                    builder.appendLong(element);
                }
            }
            return builder.build();
        }
    }

    /** A body that is the element's result itself, so a test writes the shapes the reduction reads straight into the page. */
    private static class HandBack implements ExpressionEvaluator {
        @Override
        public Block eval(Page page) {
            Block block = page.getBlock(0);
            block.incRef();
            return block;
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    /** A body over one child field, which gives {@code null} for an element the field is missing from. */
    private static class PriceAbove implements ExpressionEvaluator {
        private final BlockFactory blockFactory;
        private final long bound;

        PriceAbove(BlockFactory blockFactory, long bound) {
            this.blockFactory = blockFactory;
            this.bound = bound;
        }

        @Override
        public Block eval(Page page) {
            LongBlock prices = page.getBlock(0);
            try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(prices.getPositionCount())) {
                for (int position = 0; position < prices.getPositionCount(); position++) {
                    if (prices.getValueCount(position) != 1) {
                        builder.appendNull();
                    } else {
                        builder.appendBoolean(prices.getLong(prices.getFirstValueIndex(position)) > bound);
                    }
                }
                return builder.build();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    /** A body that reads no field, which the fold evaluates on a page of one position. */
    private static class Constant implements ExpressionEvaluator {
        private final BlockFactory blockFactory;
        private final List<Boolean> value;
        private int calls;

        Constant(BlockFactory blockFactory, List<Boolean> value) {
            this.blockFactory = blockFactory;
            this.value = value;
        }

        @Override
        public Block eval(Page page) {
            assertThat(page.getPositionCount(), equalTo(1));
            calls++;
            return results(blockFactory, List.of(value));
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    private static class Failing implements ExpressionEvaluator {
        @Override
        public Block eval(Page page) {
            throw new ArithmeticException("body failed");
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }
}
