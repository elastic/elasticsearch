/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.arrow.BytesRefArrowBufBlock;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.RandomBlock;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class RowRepeaterTests extends ComputeTestCase {

    private static final List<ElementType> TYPES = List.of(
        ElementType.BOOLEAN,
        ElementType.INT,
        ElementType.LONG,
        ElementType.FLOAT,
        ElementType.DOUBLE,
        ElementType.BYTES_REF,
        ElementType.NULL
    );

    public void testMatchesFilterForEveryType() {
        testMatchesFilterForEveryType(blockFactory());
    }

    public void testBreakerTripReleasesEverything() {
        testWithCrankyBlockFactory(this::testMatchesFilterForEveryType);
    }

    private void testMatchesFilterForEveryType(BlockFactory factory) {
        int rowCount = between(1, 200);
        for (ElementType type : TYPES) {
            for (boolean nulls : type == ElementType.NULL ? new boolean[] { true } : new boolean[] { false, true }) {
                for (int maxValues : new int[] { 1, 3 }) {
                    int[] rows = randomRows(rowCount);
                    Block random = RandomBlock.randomBlock(factory, type, rowCount, nulls, 1, maxValues, 0, 0).block();
                    try (random; RowRepeater repeater = new RowRepeater(factory, rows, rowCount)) {
                        assertMatchesFilter(repeater, random, rows);
                    }
                }
            }
        }
    }

    /** An Arrow block's vector does not keep its buffers, so the result must not point into them. */
    public void testArrowStringsOutliveTheirBlock() {
        BlockFactory factory = blockFactory();
        try (RootAllocator allocator = new RootAllocator(); VarCharVector arrow = new VarCharVector("strings", allocator)) {
            arrow.allocateNew();
            arrow.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
            arrow.setSafe(1, "bb".getBytes(StandardCharsets.UTF_8));
            arrow.setValueCount(2);
            // Enough rows for the two strings to be kept as a dictionary, were the vector one that keeps them.
            int[] rows = { 0, 0, 0, 0, 0, 1, 1, 1, 1, 1 };
            BytesRefBlock repeated;
            try (BytesRefBlock block = BytesRefArrowBufBlock.of(arrow, factory); RowRepeater repeater = new RowRepeater(factory, rows, 2)) {
                repeated = (BytesRefBlock) repeater.repeat(block);
            }
            arrow.clear();
            try (repeated) {
                BytesRef scratch = new BytesRef();
                for (int i = 0; i < rows.length; i++) {
                    assertThat(repeated.getBytesRef(i, scratch).utf8ToString(), equalTo(rows[i] == 0 ? "a" : "bb"));
                }
            }
        }
    }

    public void testDictionaryIsShared() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 0, 0, 0, 1, 1, 1, 2, 2, 2, 2, 2 };
        try (
            BytesRefBlock dictionary = strings(factory, "a", "b");
            IntVector ordinals = factory.newIntArrayVector(new int[] { 1, 0, 1 }, 3);
            RowRepeater repeater = new RowRepeater(factory, rows, 3)
        ) {
            ordinals.incRef();
            dictionary.asVector().incRef();
            try (
                Block block = new OrdinalBytesRefBlock(ordinals.asBlock(), dictionary.asVector());
                Block repeated = repeater.repeat(block)
            ) {
                assertThat(((OrdinalBytesRefBlock) repeated).getDictionaryVector(), sameInstance(dictionary.asVector()));
                assertMatchesFilter(repeater, block, rows);
            }
        }
    }

    public void testPlainStringsAreNotCopied() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 0, 0, 0, 1, 1, 1, 2, 2, 2, 2, 2 };
        try (
            BytesRefBlock first = strings(factory, "a", "b", "c");
            BytesRefBlock second = strings(factory, "x", "y", "x");
            RowRepeater repeater = new RowRepeater(factory, rows, 3);
            Block repeatedFirst = repeater.repeat(first);
            Block repeatedSecond = repeater.repeat(second)
        ) {
            assertThat(((OrdinalBytesRefBlock) repeatedFirst).getDictionaryVector(), sameInstance(first.asVector()));
            assertThat(((OrdinalBytesRefBlock) repeatedSecond).getDictionaryVector(), sameInstance(second.asVector()));
            assertThat(
                "the columns share their ordinals",
                ((OrdinalBytesRefBlock) repeatedFirst).getOrdinalsBlock().asVector(),
                sameInstance(((OrdinalBytesRefBlock) repeatedSecond).getOrdinalsBlock().asVector())
            );
            assertMatchesFilter(repeater, first, rows);
            assertMatchesFilter(repeater, second, rows);
        }
    }

    /**
     * A dictionary is kept only when the output uses it densely, as the reader of a filtered dictionary column decides: what
     * groups or evaluates by dictionary entry does work for every entry, used or not.
     */
    public void testSparseSelectionCopiesItsStrings() {
        BlockFactory factory = blockFactory();
        String[] values = new String[40];
        int[] identity = new int[40];
        for (int i = 0; i < 40; i++) {
            values[i] = "v" + i;
            identity[i] = i;
        }
        // Twice the dictionary's size is dense, one row less is not.
        for (int outputs : new int[] { 79, 80 }) {
            int[] rows = new int[outputs];
            for (int i = 0; i < outputs; i++) {
                rows[i] = i % 40;
            }
            Arrays.sort(rows);
            try (
                BytesRefBlock dictionary = strings(factory, values);
                IntVector ordinals = factory.newIntArrayVector(identity.clone(), 40);
                BytesRefBlock plain = strings(factory, values);
                RowRepeater repeater = new RowRepeater(factory, rows, 40)
            ) {
                ordinals.incRef();
                dictionary.asVector().incRef();
                try (
                    Block block = new OrdinalBytesRefBlock(ordinals.asBlock(), dictionary.asVector());
                    Block repeated = repeater.repeat(block);
                    Block repeatedPlain = repeater.repeat(plain)
                ) {
                    boolean dense = outputs == 80;
                    assertEquals(dense, repeated instanceof OrdinalBytesRefBlock o && o.getDictionaryVector() == dictionary.asVector());
                    assertEquals(dense, repeatedPlain instanceof OrdinalBytesRefBlock o && o.getDictionaryVector() == plain.asVector());
                    assertMatchesFilter(repeater, block, rows);
                    assertMatchesFilter(repeater, plain, rows);
                }
            }
        }
    }

    /** An optional dictionary-encoded column has null rows, and a list of strings several values in one. */
    public void testDictionaryWithNullRows() {
        BlockFactory factory = blockFactory();
        int[] rows = IntStream.range(0, 16).map(i -> i / 4).toArray();
        try (
            BytesRefBlock dictionary = strings(factory, "a", "b");
            IntBlock.Builder ordinals = factory.newIntBlockBuilder(4);
            RowRepeater repeater = new RowRepeater(factory, rows, 4)
        ) {
            ordinals.appendInt(1).appendNull().appendInt(0).appendInt(1);
            dictionary.asVector().incRef();
            try (Block block = new OrdinalBytesRefBlock(ordinals.build(), dictionary.asVector()); Block repeated = repeater.repeat(block)) {
                assertThat(((OrdinalBytesRefBlock) repeated).getDictionaryVector(), sameInstance(dictionary.asVector()));
                assertMatchesFilter(repeater, block, rows);
            }
        }
    }

    /**
     * A row holding two ordinals of the same string would be grouped twice under one key if its dictionary were kept, so a
     * multivalued dictionary is repeated by copying the strings.
     */
    public void testMultiValuedDictionaryIsCopied() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 0, 0, 0, 0, 1, 1, 1, 1, 1 };
        try (
            BytesRefBlock dictionary = strings(factory, "a", "a");
            IntBlock.Builder ordinals = factory.newIntBlockBuilder(2);
            RowRepeater repeater = new RowRepeater(factory, rows, 2)
        ) {
            ordinals.beginPositionEntry().appendInt(0).appendInt(1).endPositionEntry().appendInt(0);
            dictionary.asVector().incRef();
            try (Block block = new OrdinalBytesRefBlock(ordinals.build(), dictionary.asVector()); Block repeated = repeater.repeat(block)) {
                assertThat(((BytesRefBlock) repeated).asOrdinals(), nullValue());
                assertMatchesFilter(repeater, block, rows);
            }
        }
    }

    /** When every row is kept once, a dictionary column with one value in each row is returned as it was read. */
    public void testUnchangedDictionaryIsShared() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 1, 2 };
        try (
            BytesRefBlock dictionary = strings(factory, "a", "b");
            IntBlock.Builder ordinals = factory.newIntBlockBuilder(3);
            RowRepeater repeater = new RowRepeater(factory, rows, 3)
        ) {
            ordinals.appendInt(0).appendNull().appendInt(1);
            dictionary.asVector().incRef();
            try (Block block = new OrdinalBytesRefBlock(ordinals.build(), dictionary.asVector()); Block repeated = repeater.repeat(block)) {
                assertSame(block, repeated);
            }
        }
    }

    /** Even when every row is kept once, a multivalued dictionary column is copied, as it would be by a filter. */
    public void testUnchangedMultiValuedDictionaryIsCopied() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 1 };
        try (
            BytesRefBlock dictionary = strings(factory, "a", "a");
            IntBlock.Builder ordinals = factory.newIntBlockBuilder(2);
            RowRepeater repeater = new RowRepeater(factory, rows, 2)
        ) {
            ordinals.beginPositionEntry().appendInt(0).appendInt(1).endPositionEntry().appendInt(0);
            dictionary.asVector().incRef();
            try (Block block = new OrdinalBytesRefBlock(ordinals.build(), dictionary.asVector()); Block repeated = repeater.repeat(block)) {
                assertThat(((BytesRefBlock) repeated).asOrdinals(), nullValue());
                assertMatchesFilter(repeater, block, rows);
            }
        }
    }

    /** The source's vector is the result's dictionary, and stays after the source is closed. */
    public void testRepeatedBlockOutlivesItsSource() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 0, 0, 0, 0, 1, 1, 1, 1, 1 };
        Block repeated;
        try (BytesRefBlock source = strings(factory, "a", "b"); RowRepeater repeater = new RowRepeater(factory, rows, 2)) {
            repeated = repeater.repeat(source);
        }
        try (repeated) {
            assertThat(repeated, instanceOf(OrdinalBytesRefBlock.class));
            for (int i = 0; i < rows.length; i++) {
                assertThat(BlockTestUtils.valuesAtPositions(repeated, i, i + 1), equalTo(List.of(ref(rows[i] == 0 ? "a" : "b"))));
            }
        }
    }

    /** Density counts values, not rows: nulls give a dictionary nothing to do, and a row can hold several values. */
    public void testDensityCountsValues() {
        BlockFactory factory = blockFactory();
        // Twenty output rows over five entries, but two values: copied.
        int[] nullRows = IntStream.range(0, 20).map(i -> i / 2).toArray();
        try (
            BytesRefBlock dictionary = strings(factory, "a", "b", "c", "d", "e");
            IntBlock.Builder ordinals = factory.newIntBlockBuilder(10);
            RowRepeater repeater = new RowRepeater(factory, nullRows, 10)
        ) {
            for (int row = 0; row < 9; row++) {
                ordinals.appendNull();
            }
            ordinals.appendInt(0);
            dictionary.asVector().incRef();
            try (Block block = new OrdinalBytesRefBlock(ordinals.build(), dictionary.asVector()); Block repeated = repeater.repeat(block)) {
                assertThat(repeated, not(instanceOf(OrdinalBytesRefBlock.class)));
                assertMatchesFilter(repeater, block, nullRows);
            }
        }
    }

    public void testOneEntryPerRowReturnsTheSameBlock() {
        BlockFactory factory = blockFactory();
        int rowCount = between(1, 50);
        int[] rows = IntStream.range(0, rowCount).toArray();
        for (ElementType type : TYPES) {
            try (
                Block block = RandomBlock.randomBlock(factory, type, rowCount, true, 1, 3, 0, 0).block();
                RowRepeater repeater = new RowRepeater(factory, rows, rowCount);
                Block repeated = repeater.repeat(block)
            ) {
                assertThat(repeated, sameInstance(block));
            }
        }
    }

    /** A partition column is one value for the whole batch, and stays that when it is repeated. */
    public void testConstantStaysConstant() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 0, 1, 2, 2 };
        try (
            Block number = factory.newConstantLongBlockWith(7L, 3);
            Block string = factory.newConstantBytesRefBlockWith(new BytesRef("p"), 3);
            RowRepeater repeater = new RowRepeater(factory, rows, 3)
        ) {
            for (Block constant : List.of(number, string)) {
                assertMatchesFilter(repeater, constant, rows);
                try (Block repeated = repeater.repeat(constant)) {
                    assertTrue(repeated.asVector().isConstant());
                    assertFalse("no dictionary for one value", repeated instanceof OrdinalBytesRefBlock);
                }
            }
        }
    }

    /** As many output rows as input rows, but not the same ones. */
    public void testSameLengthWithOtherRowsIsNotPassedThrough() {
        BlockFactory factory = blockFactory();
        int[] rows = { 0, 0, 2 };
        try (BytesRefBlock block = strings(factory, "a", "b", "c"); RowRepeater repeater = new RowRepeater(factory, rows, 3)) {
            assertMatchesFilter(repeater, block, rows);
        }
    }

    /** Equal strings in different rows are different dictionary entries, and must still be one group. */
    public void testRepeatedStringsGroupOnce() {
        BlockFactory factory = blockFactory();
        int[] rows = IntStream.range(0, 40).map(i -> i / 10).toArray();
        try (
            BytesRefBlock block = strings(factory, "a", "b", "a", "b", "unused");
            RowRepeater repeater = new RowRepeater(factory, rows, 5);
            Block repeated = repeater.repeat(block);
            BlockHash hash = BlockHash.build(List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF)), factory, 1000, false)
        ) {
            assertTrue(((OrdinalBytesRefBlock) repeated).isDense());
            hash.add(new Page(repeated), new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    throw new AssertionError("expected a vector");
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    throw new AssertionError("expected a vector");
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    for (int p = 0; p < groupIds.getPositionCount(); p++) {
                        int row = rows[positionOffset + p];
                        assertThat(groupIds.getInt(p), equalTo(groupIds.getInt(row % 2 * 10)));
                    }
                    assertNotEquals(groupIds.getInt(0), groupIds.getInt(10));
                }

                @Override
                public void close() {}
            });
            assertThat(hash.numKeys(), equalTo(2));
        }
    }

    public void testSurvivesSerialization() throws IOException {
        BlockFactory factory = blockFactory();
        for (int perRow : new int[] { 1, 10 }) {
            // Row 4 is left out, so that one entry per row is still a change.
            int[] rows = IntStream.range(0, 4 * perRow).map(i -> i / perRow).toArray();
            try (
                BytesRefBlock block = strings(factory, "a", "b", "a", "d", "e");
                RowRepeater repeater = new RowRepeater(factory, rows, 5);
                Block repeated = repeater.repeat(block);
                BytesStreamOutput out = new BytesStreamOutput()
            ) {
                // One entry per row uses the strings too thinly for a dictionary, so they are copied.
                assertThat(repeated instanceof OrdinalBytesRefBlock ordinal && ordinal.isDense(), equalTo(perRow == 10));
                Block.writeTypedBlock(repeated, out);
                try (
                    BlockStreamInput in = new BlockStreamInput(out.bytes().streamInput(), factory);
                    Block read = Block.readTypedBlock(in)
                ) {
                    assertThat(read, equalTo(repeated));
                }
            }
        }
    }

    private static void assertMatchesFilter(RowRepeater repeater, Block block, int[] rows) {
        try (Block repeated = repeater.repeat(block); Block expected = block.filter(true, rows)) {
            assertThat(repeated, equalTo(expected));
            assertThat(repeated.elementType(), equalTo(expected.elementType()));
        }
    }

    /** Rows in order, each taken zero to four times. */
    private int[] randomRows(int rowCount) {
        return IntStream.range(0, rowCount).flatMap(row -> IntStream.generate(() -> row).limit(between(0, 4))).toArray();
    }

    private static BytesRefBlock strings(BlockFactory factory, String... values) {
        try (BytesRefBlock.Builder builder = factory.newBytesRefBlockBuilder(values.length)) {
            Arrays.stream(values).forEach(value -> builder.appendBytesRef(new BytesRef(value)));
            return builder.build();
        }
    }

    private static List<Object> ref(String value) {
        return List.of(new BytesRef(value));
    }
}
