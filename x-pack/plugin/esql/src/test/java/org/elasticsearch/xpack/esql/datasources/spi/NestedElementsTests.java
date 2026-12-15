/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.CompositeBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Packs element blocks the way a reader would from a model of parent rows, unpacks them, and compares with the model.
 * A model row is {@code null} for a null list, empty for an empty list, and otherwise one {@code Object[]} per element
 * holding that element's field values, {@code null} where the field is null.
 */
public class NestedElementsTests extends ComputeTestCase {

    private static final BytesRef A = new BytesRef("a");
    private static final BytesRef B = new BytesRef("b");
    private static final BytesRef C = new BytesRef("c");

    /** Rows A to E: three elements, two, one with a null qty, a null list and an empty list. */
    public void testUnpackGivesOneValuePerElement() {
        List<List<Object[]>> rows = Arrays.asList(
            List.of(new Object[] { A, 3 }, new Object[] { B, 1 }, new Object[] { C, 2 }),
            List.of(new Object[] { A, 1 }, new Object[] { B, 5 }),
            List.<Object[]>of(new Object[] { A, null }),
            null,
            List.of()
        );
        ElementType[] types = { ElementType.BYTES_REF, ElementType.INT };
        BlockFactory factory = blockFactory();
        try (Block block = pack(factory, rows, types, new boolean[2], false)) {
            assertTrue(NestedElements.hasElements("items", block));
            assertThat(NestedElements.fieldCount(block), equalTo(2));
            int[] counts = new int[rows.size()];
            for (int r = 0; r < rows.size(); r++) {
                counts[r] = NestedElements.count(block, r);
            }
            assertArrayEquals(new int[] { 3, 2, 1, 0, 0 }, counts);
            try (NestedElements.Elements elements = NestedElements.unpack(block, types, new int[] { 0, 1 }, factory)) {
                assertArrayEquals(new int[] { 0, 3, 5, 6, 6, 6 }, elements.firstElement());
                assertThat(values(elements.fields()[0]), equalTo(Arrays.asList(A, B, C, A, B, A)));
                assertThat(values(elements.fields()[1]), equalTo(Arrays.asList(3, 1, 2, 1, 5, null)));
            }
        }
    }

    /** Null fields at the first, middle and last ordinals keep their elements, and the values around them stay in order. */
    public void testNullFieldKeepsItsElement() {
        List<List<Object[]>> rows = Arrays.asList(
            List.of(new Object[] { null }, new Object[] { 10L }, new Object[] { null }, new Object[] { 11L }, new Object[] { null }),
            null,
            List.of(new Object[] { 12L }, new Object[] { null }, new Object[] { null }, new Object[] { 13L }),
            List.<Object[]>of(new Object[] { null }),
            List.of()
        );
        ElementType[] types = { ElementType.LONG };
        BlockFactory factory = blockFactory();
        try (
            Block block = pack(factory, rows, types, new boolean[1], false);
            NestedElements.Elements elements = NestedElements.unpack(block, types, new int[] { 0 }, factory)
        ) {
            assertArrayEquals(new int[] { 0, 5, 5, 9, 10, 10 }, elements.firstElement());
            assertThat(values(elements.fields()[0]), equalTo(Arrays.asList(null, 10L, null, 11L, null, 12L, null, null, 13L, null)));
        }
    }

    /** Every supported element type, two fields of it, over enough rows that every row shape occurs many times. */
    public void testRandomRoundTripEveryType() {
        for (ElementType type : NestedElements.SUPPORTED_TYPES) {
            ElementType[] types = { type, type };
            List<List<Object[]>> rows = randomRows(types);
            BlockFactory factory = blockFactory();
            boolean[] ordinalChoices = type == ElementType.BYTES_REF ? new boolean[] { false, true } : new boolean[] { false };
            for (boolean ordinals : ordinalChoices) {
                try (Block block = pack(factory, rows, types, new boolean[2], ordinals)) {
                    assertUnpacksTo(block, rows, types, new int[] { 0, 1 }, factory);
                    assertUnpacksTo(block, rows, new ElementType[] { type }, new int[] { 1 }, factory);
                }
            }
        }
    }

    public void testFilterAndSliceKeepRowsWithTheirElements() {
        ElementType[] types = { ElementType.DOUBLE, ElementType.BYTES_REF };
        List<List<Object[]>> rows = randomRows(types);
        BlockFactory factory = blockFactory();
        try (Block block = pack(factory, rows, types, new boolean[2], false)) {
            int[] positions = new int[between(rows.size(), rows.size() * 2)];
            for (int i = 0; i < positions.length; i++) {
                positions[i] = between(0, rows.size() - 1);
            }
            positions[0] = positions[positions.length - 1];
            List<List<Object[]>> filteredRows = new ArrayList<>();
            for (int p : positions) {
                filteredRows.add(rows.get(p));
            }
            try (Block filtered = block.filter(true, positions)) {
                assertUnpacksTo(filtered, filteredRows, types, new int[] { 0, 1 }, factory);
            }
            int begin = between(1, rows.size() / 2);
            int end = between(begin + 1, rows.size() - 1);
            try (Block sliced = block.slice(begin, end)) {
                assertUnpacksTo(sliced, rows.subList(begin, end), types, new int[] { 0, 1 }, factory);
            }
        }
    }

    public void testSurvivesPageSerialization() throws IOException {
        ElementType[] types = { ElementType.INT, ElementType.BOOLEAN };
        List<List<Object[]>> rows = randomRows(types);
        BlockFactory factory = blockFactory();
        try (Page page = new Page(pack(factory, rows, types, new boolean[] { false, true }, false))) {
            BytesStreamOutput out = new BytesStreamOutput();
            page.writeTo(out);
            try (BlockStreamInput in = new BlockStreamInput(out.bytes().streamInput(), factory); Page read = new Page(in)) {
                Block block = read.getBlock(0);
                assertTrue(block instanceof CompositeBlock);
                List<List<Object[]>> expected = withAbsentField(rows, 1);
                assertUnpacksTo(block, expected, types, new int[] { 0, 1 }, factory);
            }
        }
    }

    public void testConstantNullBlockHasNoElements() {
        BlockFactory factory = blockFactory();
        int rows = between(10, 100);
        try (Block block = factory.newConstantNullBlock(rows)) {
            assertFalse(NestedElements.hasElements("items", block));
            assertThat(NestedElements.fieldCount(block), equalTo(0));
            assertThat(NestedElements.count(block, between(0, rows - 1)), equalTo(0));
            ElementType[] types = { ElementType.LONG, ElementType.BYTES_REF };
            try (NestedElements.Elements elements = NestedElements.unpack(block, types, new int[] { 0, 1 }, factory)) {
                assertArrayEquals(new int[rows + 1], elements.firstElement());
                for (int f = 0; f < types.length; f++) {
                    assertThat(elements.fields()[f].getPositionCount(), equalTo(0));
                    assertThat(elements.fields()[f].elementType(), equalTo(types[f]));
                }
            }
        }
    }

    public void testAbsentFieldIsNullForEveryElement() {
        ElementType[] types = { ElementType.LONG, ElementType.FLOAT };
        List<List<Object[]>> rows = randomRows(types);
        BlockFactory factory = blockFactory();
        try (Block block = pack(factory, rows, types, new boolean[] { false, true }, false)) {
            assertUnpacksTo(block, withAbsentField(rows, 1), types, new int[] { 0, 1 }, factory);
            try (NestedElements.Elements elements = NestedElements.unpack(block, types, new int[] { 0, 1 }, factory)) {
                assertThat("not one null per element", elements.fields()[1].elementType(), equalTo(ElementType.NULL));
            }
        }
    }

    /** No child requested: the block carries counts only, which is all an expand that reads no child needs. */
    public void testZeroFields() {
        List<List<Object[]>> rows = randomRows(new ElementType[0]);
        BlockFactory factory = blockFactory();
        try (Block block = pack(factory, rows, new ElementType[0], new boolean[0], false)) {
            assertTrue(NestedElements.hasElements("items", block));
            assertThat(NestedElements.fieldCount(block), equalTo(0));
            assertUnpacksTo(block, rows, new ElementType[0], new int[0], factory);
        }
    }

    /**
     * A file can hold the column as a list of scalars, which reads as a multivalued block. That is a user's file, not a
     * broken invariant, so it must refuse with a request error naming the column, not an internal one.
     */
    public void testAnotherShapeIsARequestError() {
        BlockFactory factory = blockFactory();
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(3)) {
            builder.beginPositionEntry().appendInt(1).appendInt(2).endPositionEntry();
            builder.appendNull();
            builder.appendInt(3);
            try (Block block = builder.build()) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> NestedElements.hasElements("items", block));
                assertThat(e.getMessage(), containsString("[items]"));
                assertThat(e.getMessage(), containsString("[INT]"));
            }
        }
    }

    /** A row whose values and null ordinals do not add up to its count is corrupt, never silently realigned. */
    public void testMismatchedCountIsRefused() {
        BlockFactory factory = blockFactory();
        IntBlock counts = factory.newIntArrayVector(new int[] { 3 }, 1).asBlock();
        Block values = factory.newIntArrayVector(new int[] { 7 }, 1).asBlock();
        Block nullOrdinals = factory.newIntArrayVector(new int[] { 0 }, 1).asBlock();
        try (Block block = NestedElements.pack(counts, new Block[] { values }, new Block[] { nullOrdinals })) {
            ElementType[] types = { ElementType.INT };
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> NestedElements.unpack(block, types, new int[] { 0 }, factory)
            );
            assertThat(e.getMessage(), containsString("[3] elements but [1] values and [1] nulls"));
        }
    }

    /** {@code pack} owns its arguments: a refused pack releases them, which the breaker check after each test enforces. */
    public void testRefusedPackReleasesItsArguments() {
        BlockFactory factory = blockFactory();
        IntBlock counts = factory.newIntArrayVector(new int[] { 1, 0 }, 2).asBlock();
        Block values = factory.newConstantNullBlock(2);
        expectThrows(IllegalArgumentException.class, () -> NestedElements.pack(counts, new Block[] { values }, new Block[0]));
        assertTrue(counts.isReleased());
        assertTrue(values.isReleased());

        IntBlock nullCounts = (IntBlock) factory.newConstantNullBlock(2);
        Block nullValues = factory.newConstantNullBlock(2);
        Block nullOrdinals = factory.newConstantNullBlock(2);
        expectThrows(
            IllegalArgumentException.class,
            () -> NestedElements.pack(nullCounts, new Block[] { nullValues }, new Block[] { nullOrdinals })
        );
        assertTrue(nullCounts.isReleased());
        assertTrue(nullValues.isReleased());
        assertTrue(nullOrdinals.isReleased());
    }

    public void testRefusedPackForNegativeCountReleasesItsArguments() {
        BlockFactory factory = blockFactory();
        IntBlock counts = factory.newIntArrayVector(new int[] { 1, -1 }, 2).asBlock();
        Block values = factory.newConstantNullBlock(2);
        Block nullOrdinals = factory.newConstantNullBlock(2);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> NestedElements.pack(counts, new Block[] { values }, new Block[] { nullOrdinals })
        );
        assertThat(e.getMessage(), containsString("element count of row [1] must not be negative, got [-1]"));
        assertTrue(counts.isReleased());
        assertTrue(values.isReleased());
        assertTrue(nullOrdinals.isReleased());
    }

    public void testRefusedPackForNonIntNullOrdinalsReleasesItsArguments() {
        BlockFactory factory = blockFactory();
        IntBlock counts = factory.newIntArrayVector(new int[] { 1 }, 1).asBlock();
        Block values = factory.newConstantNullBlock(1);
        Block nullOrdinals = factory.newLongArrayVector(new long[] { 0 }, 1).asBlock();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> NestedElements.pack(counts, new Block[] { values }, new Block[] { nullOrdinals })
        );
        assertThat(e.getMessage(), containsString("null ordinals of child [0] must be [INT], got [LONG]"));
        assertTrue(counts.isReleased());
        assertTrue(values.isReleased());
        assertTrue(nullOrdinals.isReleased());
    }

    /** Null ordinals of one row, {@code [2, 0]} on three elements with one value, are not ascending. */
    public void testDescendingNullOrdinalsAreRefused() {
        assertNullOrdinalsRefused(3, new int[] { 2, 0 }, "null ordinal [0] out of order");
    }

    public void testDuplicatedNullOrdinalsAreRefused() {
        assertNullOrdinalsRefused(3, new int[] { 1, 1 }, "null ordinal [1] out of order");
    }

    public void testNullOrdinalBeyondTheCountIsRefused() {
        assertNullOrdinalsRefused(2, new int[] { 5 }, "null ordinal [5] out of order");
    }

    /** Packs one row of {@code count} elements, one INT value and the given null ordinals, and expects unpacking to refuse it. */
    private void assertNullOrdinalsRefused(int count, int[] ordinals, String message) {
        BlockFactory factory = blockFactory();
        IntBlock counts = factory.newIntArrayVector(new int[] { count }, 1).asBlock();
        Block values = factory.newIntArrayVector(new int[] { 7 }, 1).asBlock();
        Block nullOrdinals;
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(1)) {
            builder.beginPositionEntry();
            for (int ordinal : ordinals) {
                builder.appendInt(ordinal);
            }
            builder.endPositionEntry();
            nullOrdinals = builder.build();
        }
        try (Block block = NestedElements.pack(counts, new Block[] { values }, new Block[] { nullOrdinals })) {
            ElementType[] types = { ElementType.INT };
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> NestedElements.unpack(block, types, new int[] { 0 }, factory)
            );
            assertThat(e.getMessage(), containsString(message));
        }
    }

    public void testUnsupportedTypeIsRefused() {
        BlockFactory factory = blockFactory();
        try (Block block = oneIntPerField(factory, 1)) {
            ElementType[] types = { ElementType.LONG_RANGE };
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedElements.unpack(block, types, new int[] { 0 }, factory)
            );
            assertThat(e.getMessage(), containsString("cannot unpack children of type [LONG_RANGE]"));
        }
    }

    public void testValuesOfAnotherTypeAreRefused() {
        BlockFactory factory = blockFactory();
        try (Block block = oneIntPerField(factory, 1)) {
            ElementType[] types = { ElementType.LONG };
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedElements.unpack(block, types, new int[] { 0 }, factory)
            );
            assertThat(e.getMessage(), containsString("child [0] holds [INT], not [LONG]"));
        }
    }

    public void testSlotBeyondTheFieldsIsRefused() {
        BlockFactory factory = blockFactory();
        try (Block block = oneIntPerField(factory, 1)) {
            ElementType[] types = { ElementType.INT };
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedElements.unpack(block, types, new int[] { 1 }, factory)
            );
            assertThat(e.getMessage(), containsString("no child [1] among [1]"));
        }
    }

    /** The first field is built before the second fails; the breaker check after each test sees it if it is not released. */
    public void testRefusedUnpackReleasesTheFieldsItBuilt() {
        BlockFactory factory = blockFactory();
        try (Block block = oneIntPerField(factory, 2)) {
            ElementType[] types = { ElementType.INT, ElementType.LONG };
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedElements.unpack(block, types, new int[] { 0, 1 }, factory)
            );
            assertThat(e.getMessage(), containsString("child [1] holds [INT], not [LONG]"));
        }
    }

    /** One row of one element, whose every field holds one INT value. */
    private static Block oneIntPerField(BlockFactory factory, int fields) {
        Block[] values = new Block[fields];
        Block[] nullOrdinals = new Block[fields];
        for (int f = 0; f < fields; f++) {
            values[f] = factory.newIntArrayVector(new int[] { f }, 1).asBlock();
            nullOrdinals[f] = factory.newConstantNullBlock(1);
        }
        return NestedElements.pack(factory.newIntArrayVector(new int[] { 1 }, 1).asBlock(), values, nullOrdinals);
    }

    private static List<List<Object[]>> randomRows(ElementType[] types) {
        int rowCount = between(100, 300);
        List<List<Object[]>> rows = new ArrayList<>(rowCount);
        for (int r = 0; r < rowCount; r++) {
            // The first rows force every shape: a null list, an empty list, an element with every field null, and a long list.
            int shape = r < 4 ? r : between(0, 9);
            switch (shape) {
                case 0 -> rows.add(null);
                case 1 -> rows.add(List.of());
                case 2 -> rows.add(List.<Object[]>of(new Object[types.length]));
                default -> {
                    int elementCount = shape == 3 ? 12 : between(1, 6);
                    List<Object[]> elements = new ArrayList<>(elementCount);
                    for (int e = 0; e < elementCount; e++) {
                        Object[] element = new Object[types.length];
                        for (int f = 0; f < types.length; f++) {
                            element[f] = randomInt(3) == 0 ? null : BlockTestUtils.randomValue(types[f]);
                        }
                        elements.add(element);
                    }
                    rows.add(elements);
                }
            }
        }
        return rows;
    }

    private static List<List<Object[]>> withAbsentField(List<List<Object[]>> rows, int field) {
        List<List<Object[]>> result = new ArrayList<>(rows.size());
        for (List<Object[]> row : rows) {
            if (row == null) {
                result.add(null);
                continue;
            }
            List<Object[]> elements = new ArrayList<>(row.size());
            for (Object[] element : row) {
                Object[] copy = element.clone();
                copy[field] = null;
                elements.add(copy);
            }
            result.add(elements);
        }
        return result;
    }

    /** Packs {@code rows} as a reader would; a field marked absent is packed as two constant-null blocks. */
    private static Block pack(BlockFactory factory, List<List<Object[]>> rows, ElementType[] types, boolean[] absent, boolean ordinals) {
        int rowCount = rows.size();
        int[] counts = new int[rowCount];
        for (int r = 0; r < rowCount; r++) {
            counts[r] = rows.get(r) == null ? 0 : rows.get(r).size();
        }
        Block[] values = new Block[types.length];
        Block[] nullOrdinals = new Block[types.length];
        for (int f = 0; f < types.length; f++) {
            if (absent[f]) {
                values[f] = factory.newConstantNullBlock(rowCount);
                nullOrdinals[f] = factory.newConstantNullBlock(rowCount);
                continue;
            }
            try (
                Block.Builder valuesBuilder = types[f].newBlockBuilder(rowCount, factory);
                Block.Builder nullsBuilder = ElementType.INT.newBlockBuilder(rowCount, factory)
            ) {
                for (List<Object[]> row : rows) {
                    List<Object> rowValues = new ArrayList<>();
                    List<Object> rowNulls = new ArrayList<>();
                    for (int e = 0; row != null && e < row.size(); e++) {
                        if (row.get(e)[f] == null) {
                            rowNulls.add(e);
                        } else {
                            rowValues.add(row.get(e)[f]);
                        }
                    }
                    BlockTestUtils.append(valuesBuilder, rowValues);
                    BlockTestUtils.append(nullsBuilder, rowNulls);
                }
                values[f] = valuesBuilder.build();
                nullOrdinals[f] = nullsBuilder.build();
            }
            if (ordinals) {
                try (Page converted = BlockTestUtils.convertBytesRefsToOrdinals(new Page(values[f]))) {
                    values[f] = converted.getBlock(0);
                    values[f].incRef();
                }
            }
        }
        return NestedElements.pack(factory.newIntArrayVector(counts, rowCount).asBlock(), values, nullOrdinals);
    }

    private static void assertUnpacksTo(
        Block block,
        List<List<Object[]>> rows,
        ElementType[] types,
        int[] fieldSlots,
        BlockFactory factory
    ) {
        try (NestedElements.Elements elements = NestedElements.unpack(block, types, fieldSlots, factory)) {
            int[] first = elements.firstElement();
            assertThat(first.length, equalTo(rows.size() + 1));
            for (int r = 0; r < rows.size(); r++) {
                int expectedCount = rows.get(r) == null ? 0 : rows.get(r).size();
                assertThat("count of row " + r, first[r + 1] - first[r], equalTo(expectedCount));
                assertThat(NestedElements.count(block, r), equalTo(expectedCount));
            }
            for (int f = 0; f < fieldSlots.length; f++) {
                Block field = elements.fields()[f];
                if (field.areAllValuesNull() == false) {
                    assertThat(field.elementType(), equalTo(types[f]));
                }
                assertThat(field.getPositionCount(), equalTo(first[rows.size()]));
                List<Object> actual = values(field);
                for (int r = 0; r < rows.size(); r++) {
                    List<Object[]> row = rows.get(r);
                    int expectedCount = row == null ? 0 : row.size();
                    for (int e = 0; e < expectedCount; e++) {
                        assertThat("row " + r + " element " + e, actual.get(first[r] + e), equalTo(row.get(e)[fieldSlots[f]]));
                    }
                }
            }
        }
    }

    /** One entry per position: the single value, or {@code null}; a multivalued position fails the test. */
    private static List<Object> values(Block block) {
        List<Object> result = new ArrayList<>(block.getPositionCount());
        for (int p = 0; p < block.getPositionCount(); p++) {
            List<Object> v = BlockTestUtils.valuesAtPosition(block, p, false);
            if (v == null) {
                result.add(null);
            } else {
                assertThat("position " + p + " holds one value", v.size(), equalTo(1));
                result.add(v.get(0));
            }
        }
        return result;
    }
}
