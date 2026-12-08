/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class NestedElementColumnsTests extends ESTestCase {

    private final LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();

    @After
    public void assertReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The worked example: three elements with a null qty, a row without elements, and a row of two (its null element
     * having been dropped by the reader). sku has one value per element everywhere, so it needs no counts.
     */
    public void testFoldTheWorkedExample() {
        Block[] folded = fold(
            new int[] { 0, 0, 0, 3, 3 },
            4,
            List.of(
                block(ElementType.BYTES_REF, ref("a"), ref("b"), ref("c"), ref("d"), ref("e")),
                block(ElementType.INT, 1, null, 3, 4, 5)
            )
        );
        try {
            assertThat(values(folded[0]), equalTo(Arrays.asList(3, 0, 0, 2)));
            assertThat(
                values(folded[1]),
                equalTo(Arrays.asList(List.of(ref("a"), ref("b"), ref("c")), null, null, List.of(ref("d"), ref("e"))))
            );
            assertThat(values(folded[2]), equalTo(Arrays.asList(null, null, null, null)));
            assertThat(values(folded[3]), equalTo(Arrays.asList(List.of(1, 3), null, null, List.of(4, 5))));
            assertThat(values(folded[4]), equalTo(Arrays.asList(List.of(1, 0, 1), null, null, null)));
            assertThat(
                unfoldedRows(folded, 2, 4),
                equalTo(
                    List.of(
                        List.of(0, ref("a"), 1),
                        Arrays.asList(0, ref("b"), null),
                        List.of(0, ref("c"), 3),
                        List.of(3, ref("d"), 4),
                        List.of(3, ref("e"), 5)
                    )
                )
            );
        } finally {
            Releasables.closeExpectNoException(folded);
        }
    }

    /** A list inside the element contributes all its values, and its count says how many. */
    public void testFoldInnerList() {
        Block[] folded = fold(
            new int[] { 0, 0, 0, 1 },
            2,
            List.of(block(ElementType.BYTES_REF, ref("x"), List.of(ref("y"), ref("z")), null, ref("w")))
        );
        try {
            assertThat(values(folded[1]), equalTo(Arrays.asList(List.of(ref("x"), ref("y"), ref("z")), ref("w"))));
            assertThat(values(folded[2]), equalTo(Arrays.asList(List.of(1, 2, 0), null)));
            assertThat(
                unfoldedRows(folded, 1, 2),
                equalTo(
                    List.of(List.of(0, ref("x")), List.of(0, List.of(ref("y"), ref("z"))), Arrays.asList(0, null), List.of(1, ref("w")))
                )
            );
        } finally {
            Releasables.closeExpectNoException(folded);
        }
    }

    /**
     * A leaf null on every element of a row: no values, and explicit zero counts, since a null counts position would claim
     * one value per element. A constant-null leaf, as a reader emits for a leaf its file lacks, folds the same way.
     */
    public void testFoldAllNullLeafHasExplicitZeroCounts() {
        Block[] folded = fold(
            new int[] { 0, 0, 1 },
            2,
            List.of(block(ElementType.LONG, null, null, 7L), blockFactory.newConstantNullBlock(3))
        );
        try {
            assertThat(values(folded[1]), equalTo(Arrays.asList(null, 7L)));
            assertThat(values(folded[2]), equalTo(Arrays.asList(List.of(0, 0), null)));
            assertThat(values(folded[3]), equalTo(Arrays.asList(null, null)));
            assertThat(values(folded[4]), equalTo(Arrays.asList(List.of(0, 0), 0)));
            assertThat(
                unfoldedRows(folded, 2, 2),
                equalTo(List.of(Arrays.asList(0, null, null), Arrays.asList(0, null, null), Arrays.asList(1, 7L, null)))
            );
        } finally {
            Releasables.closeExpectNoException(folded);
        }
    }

    /** A read of no leaves only counts the elements. */
    public void testFoldWithoutLeaves() {
        Block[] folded = fold(new int[] { 1, 1, 1 }, 3, List.of());
        try {
            assertThat(folded.length, equalTo(1));
            assertThat(values(folded[0]), equalTo(Arrays.asList(0, 3, 0)));
            assertThat(unfoldedRows(folded, 0, 3), equalTo(List.of(List.of(1), List.of(1), List.of(1))));
        } finally {
            Releasables.closeExpectNoException(folded);
        }
    }

    public void testFoldRejectsElementsOutOfOrderOrRange() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> fold(new int[] { 1, 0 }, 2, List.of()));
        assertThat(e.getMessage(), containsString("out of order"));
        e = expectThrows(IllegalArgumentException.class, () -> fold(new int[] { 0, 2 }, 2, List.of()));
        assertThat(e.getMessage(), containsString("outside [0, 2)"));
        e = expectThrows(IllegalArgumentException.class, () -> fold(new int[] { 0, 1 }, 2, List.of(block(ElementType.INT, 1))));
        assertThat(e.getMessage(), containsString("[1] positions for [2] elements"));
    }

    /** A null element count reads as no elements, as {@code 0} does. */
    public void testNullElementCountIsNoElements() {
        Block[] blocks = new Block[] {
            block(ElementType.INT, null, 0, 1),
            block(ElementType.LONG, null, null, 5L),
            blockFactory.newConstantNullBlock(3) };
        try {
            assertThat(unfoldedRows(blocks, 1, 3), equalTo(List.of(List.of(2, 5L))));
        } finally {
            Releasables.closeExpectNoException(blocks);
        }
    }

    /**
     * A null counts position is only valid when the row's values number its elements. A constant-null counts block beside
     * two values for three elements would otherwise read the third element's value from the next row.
     */
    public void testDenseShortcutWithTooFewValuesThrows() {
        Block[] blocks = new Block[] {
            block(ElementType.INT, 3, 1),
            block(ElementType.INT, List.of(1, 3), 9),
            blockFactory.newConstantNullBlock(2) };
        try {
            NestedElementColumns.Cursor cursor = NestedElementColumnsFixture.cursor(blocks, 0, 1);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> cursor.row(0));
            assertThat(e.getMessage(), containsString("2 values for 3 elements without counts"));
            assertThat(cursor.row(1), equalTo(1));
        } finally {
            Releasables.closeExpectNoException(blocks);
        }
    }

    /** Counts that disagree with the elements or with the values are refused rather than guessed at. */
    public void testCountsThatDisagreeThrow() {
        Block[] blocks = new Block[] {
            block(ElementType.INT, 2, 2, 2, 0),
            block(ElementType.INT, List.of(1, 2), List.of(1, 2), List.of(1, 2), 4),
            block(ElementType.INT, List.of(1, 1, 0), List.of(2, 1), List.of(-1, 3), null) };
        try {
            NestedElementColumns.Cursor cursor = NestedElementColumnsFixture.cursor(blocks, 0, 1);
            assertThat(
                expectThrows(IllegalStateException.class, () -> cursor.row(0)).getMessage(),
                containsString("3 counts for 2 elements")
            );
            assertThat(
                expectThrows(IllegalStateException.class, () -> cursor.row(1)).getMessage(),
                containsString("counts summing to 3 for 2 values")
            );
            assertThat(expectThrows(IllegalStateException.class, () -> cursor.row(2)).getMessage(), containsString("a negative count"));
            assertThat(
                expectThrows(IllegalStateException.class, () -> cursor.row(3)).getMessage(),
                containsString("1 values for 0 elements")
            );
        } finally {
            Releasables.closeExpectNoException(blocks);
        }
    }

    /**
     * Blocks that went through an operator between the reader and the expansion, which filters and rebuilds them in
     * whatever form it likes, read the same as the rows they kept.
     */
    public void testCursorReadsFilteredBlocks() {
        int rows = between(2, 50);
        Block[] elementValues = null;
        Block[] folded = null;
        Block[] filtered = new Block[0];
        try (IntVector parents = randomParents(rows)) {
            elementValues = randomLeaves(parents.getPositionCount());
            folded = NestedElementColumns.fold(parents, elementValues, rows, blockFactory);
            List<List<Object>> all = unfoldedRows(folded, elementValues.length, rows);
            int[] kept = randomSubsetOf(between(1, rows), allRows(rows)).stream().mapToInt(Integer::intValue).sorted().toArray();
            filtered = new Block[folded.length];
            for (int b = 0; b < folded.length; b++) {
                filtered[b] = folded[b].filter(randomBoolean(), kept);
            }
            List<List<Object>> expected = new ArrayList<>();
            for (int k = 0; k < kept.length; k++) {
                for (List<Object> row : all) {
                    if ((Integer) row.get(0) == kept[k]) {
                        List<Object> renumbered = new ArrayList<>(row);
                        renumbered.set(0, k);
                        expected.add(renumbered);
                    }
                }
            }
            assertThat(unfoldedRows(filtered, elementValues.length, kept.length), equalTo(expected));
        } finally {
            Releasables.closeExpectNoException(elementValues);
            Releasables.closeExpectNoException(folded);
            Releasables.closeExpectNoException(filtered);
        }
    }

    /** Folding then unfolding gives back every element, its row and its values, for every element type a leaf can have. */
    public void testRoundTrip() {
        int rows = between(0, 100);
        Block[] elementValues = null;
        Block[] folded = null;
        try (IntVector parents = randomParents(rows)) {
            elementValues = randomLeaves(parents.getPositionCount());
            folded = NestedElementColumns.fold(parents, elementValues, rows, blockFactory);
            assertThat(folded.length, equalTo(NestedElementColumns.blocks(elementValues.length)));
            for (Block block : folded) {
                assertThat(block.getPositionCount(), equalTo(rows));
            }
            try (
                NestedElementColumnsFixture.Unfolded unfolded = NestedElementColumnsFixture.unfold(
                    folded,
                    0,
                    elementValues.length,
                    rows,
                    blockFactory
                )
            ) {
                assertThat(unfolded.elementParents(), equalTo(parents));
                for (int l = 0; l < elementValues.length; l++) {
                    assertThat(values(unfolded.elementValues()[l]), equalTo(values(elementValues[l])));
                }
            }
        } finally {
            Releasables.closeExpectNoException(elementValues);
            Releasables.closeExpectNoException(folded);
        }
    }

    /** The layout read at an offset in a wider page, after the row's own columns. */
    public void testCursorAtAnOffset() {
        Block[] blocks = new Block[] {
            block(ElementType.LONG, 10L, 11L),
            block(ElementType.INT, 1, 2),
            block(ElementType.DOUBLE, 1.5, List.of(2.5, 3.5)),
            blockFactory.newConstantNullBlock(2) };
        try {
            assertThat(unfoldedRows(blocks, 1, 1, 2), equalTo(List.of(List.of(0, 1.5), List.of(1, 2.5), List.of(1, 3.5))));
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedElementColumnsFixture.cursor(blocks, 2, 1)
            );
            assertThat(e.getMessage(), containsString("does not fit"));
        } finally {
            Releasables.closeExpectNoException(blocks);
        }
    }

    public void testCursorOffAnElementThrows() {
        Block[] blocks = new Block[] { block(ElementType.INT, 0) };
        try {
            NestedElementColumns.Cursor cursor = NestedElementColumnsFixture.cursor(blocks, 0, 0);
            expectThrows(IllegalStateException.class, cursor::nextElement);
            assertThat(cursor.row(0), equalTo(0));
            expectThrows(IllegalStateException.class, cursor::nextElement);
        } finally {
            Releasables.closeExpectNoException(blocks);
        }
    }

    private Block[] fold(int[] parents, int rows, List<Block> leaves) {
        try (IntVector parentVector = blockFactory.newIntArrayVector(parents, parents.length)) {
            return NestedElementColumns.fold(parentVector, leaves.toArray(Block[]::new), rows, blockFactory);
        } finally {
            Releasables.closeExpectNoException(leaves.toArray(Block[]::new));
        }
    }

    /** Every element of the layout as {@code [row, leaf values...]}, through {@link NestedElementColumnsFixture#unfold}. */
    private List<List<Object>> unfoldedRows(Block[] blocks, int leaves, int rows) {
        return unfoldedRows(blocks, 0, leaves, rows);
    }

    private List<List<Object>> unfoldedRows(Block[] blocks, int offset, int leaves, int rows) {
        List<List<Object>> result = new ArrayList<>();
        try (
            NestedElementColumnsFixture.Unfolded unfolded = NestedElementColumnsFixture.unfold(blocks, offset, leaves, rows, blockFactory)
        ) {
            for (int e = 0; e < unfolded.elementParents().getPositionCount(); e++) {
                List<Object> element = new ArrayList<>();
                element.add(unfolded.elementParents().getInt(e));
                for (Block leaf : unfolded.elementValues()) {
                    element.add(BlockUtils.toJavaObject(leaf, e));
                }
                result.add(element);
            }
        }
        return result;
    }

    private static List<Object> values(Block block) {
        List<Object> values = new ArrayList<>();
        for (int p = 0; p < block.getPositionCount(); p++) {
            values.add(BlockUtils.toJavaObject(block, p));
        }
        return values;
    }

    /** A block of {@code type}, one position per value: {@code null} for a null, a list for a multivalue. */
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

    private IntVector randomParents(int rows) {
        List<Integer> parents = new ArrayList<>();
        for (int r = 0; r < rows; r++) {
            int elements = randomBoolean() ? 0 : between(1, 5);
            for (int e = 0; e < elements; e++) {
                parents.add(r);
            }
        }
        return blockFactory.newIntArrayVector(parents.stream().mapToInt(Integer::intValue).toArray(), parents.size());
    }

    private Block[] randomLeaves(int elements) {
        Block[] leaves = new Block[between(0, 4)];
        try {
            for (int l = 0; l < leaves.length; l++) {
                if (rarely()) {
                    leaves[l] = blockFactory.newConstantNullBlock(elements);
                    continue;
                }
                ElementType type = randomFrom(
                    ElementType.BOOLEAN,
                    ElementType.INT,
                    ElementType.LONG,
                    ElementType.DOUBLE,
                    ElementType.BYTES_REF
                );
                Object[] positions = new Object[elements];
                for (int e = 0; e < elements; e++) {
                    int count = randomBoolean() ? 1 : between(0, 3);
                    if (count == 0) {
                        positions[e] = null;
                    } else if (count == 1) {
                        positions[e] = randomValue(type);
                    } else {
                        List<Object> values = new ArrayList<>();
                        for (int v = 0; v < count; v++) {
                            values.add(randomValue(type));
                        }
                        positions[e] = values;
                    }
                }
                leaves[l] = block(type, positions);
            }
            return leaves;
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(leaves);
            throw e;
        }
    }

    private static Object randomValue(ElementType type) {
        return switch (type) {
            case BOOLEAN -> randomBoolean();
            case INT -> randomInt();
            case LONG -> randomLong();
            case DOUBLE -> randomDouble();
            case BYTES_REF -> new BytesRef(randomAlphaOfLength(between(0, 5)));
            default -> throw new AssertionError(type);
        };
    }

    private static List<Integer> allRows(int rows) {
        List<Integer> all = new ArrayList<>();
        for (int r = 0; r < rows; r++) {
            all.add(r);
        }
        return all;
    }

    private static BytesRef ref(String value) {
        return new BytesRef(value);
    }
}
