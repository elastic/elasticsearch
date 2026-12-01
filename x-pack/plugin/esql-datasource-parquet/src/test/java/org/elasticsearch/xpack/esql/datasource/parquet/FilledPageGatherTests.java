/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Unit coverage for {@link FilledPageGather}: a filled page copies each surviving row once, keeps
 * ordinal and constant shapes where the windows allow it, and leaves every input with its window
 * when an allocation fails.
 */
public class FilledPageGatherTests extends ESTestCase {

    /**
     * Counts {@code BytesRef} builders, so a test can tell one gather pass (one builder) from
     * compact-then-concatenate (one builder per window plus one for the concatenation). Used
     * instead of a mock because the real factory does the allocation and breaker accounting.
     */
    private static final class CountingBlockFactory extends BlockFactory {
        int bytesRefBuilders;

        CountingBlockFactory(CircuitBreaker breaker) {
            super(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        }

        @Override
        public BytesRefBlock.Builder newBytesRefBlockBuilder(int estimatedSize) {
            bytesRefBuilders++;
            return super.newBytesRefBlockBuilder(estimatedSize);
        }

        @Override
        public BytesRefBlock.Builder newBytesRefBlockBuilder(int estimatedSize, long byteHint) {
            bytesRefBuilders++;
            return super.newBytesRefBlockBuilder(estimatedSize, byteHint);
        }

        @Override
        public BytesRefVector.Builder newBytesRefVectorBuilder(int estimatedSize) {
            bytesRefBuilders++;
            return super.newBytesRefVectorBuilder(estimatedSize);
        }
    }

    private CircuitBreaker breaker;
    private CountingBlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        blockFactory = new CountingBlockFactory(breaker);
    }

    @After
    public void assertBreakerReleased() {
        assertThat("every block must be released", breaker.getUsed(), equalTo(0L));
    }

    public void testSingleCompactedWindowIsHandedOver() {
        Block block = longs(1, 2, 3);
        List<FilledPageGather.Window> windows = List.of(FilledPageGather.Window.compacted(new Block[] { block }, 3));
        Block result = FilledPageGather.gatherColumn(windows, 0, 3, blockFactory);
        assertThat(result, sameInstance(block));
        assertThat(windows.get(0).block(0), nullValue());
        result.close();
    }

    public void testSingleUncompactedWindowIsFilteredOnce() {
        Block block = longs(10, 11, 12, 13, 14);
        FilledPageGather.Window window = uncompacted(block, 2, 1, 4);
        Block result = FilledPageGather.gatherColumn(List.of(window), 0, 2, blockFactory);
        assertLongs(result, 11L, 14L);
        assertTrue(block.isReleased());
        result.close();
    }

    /** Three windows, two of them still at full source width: one builder, so each survivor is copied once. */
    public void testGatherCopiesEachSurvivorOnce() {
        Block first = strings("a", "b", "c", "d", "e", "f", "g", "h", "i", "j");
        Block second = strings("k", "l");
        Block third = strings("m", "n", "o", "p", "q");
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 3, 1, 2, 7),
            FilledPageGather.Window.compacted(new Block[] { second }, 2),
            uncompacted(third, 2, 0, 4)
        );
        blockFactory.bytesRefBuilders = 0;
        Block result = FilledPageGather.gatherColumn(windows, 0, 7, blockFactory);
        assertThat("one gather pass, no per-window compaction", blockFactory.bytesRefBuilders, equalTo(1));
        assertStrings(result, "b", "c", "h", "k", "l", "m", "q");
        assertTrue(first.isReleased() && second.isReleased() && third.isReleased());
        result.close();
    }

    public void testRandomLongWindowsMatchReference() {
        int windowCount = between(2, 6);
        List<FilledPageGather.Window> windows = new ArrayList<>();
        List<Long> expected = new ArrayList<>();
        int total = 0;
        for (int w = 0; w < windowCount; w++) {
            int sourceRows = between(1, 40);
            Long[] values = new Long[sourceRows];
            try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(sourceRows)) {
                for (int i = 0; i < sourceRows; i++) {
                    if (randomBoolean() && randomBoolean()) {
                        builder.appendNull();
                    } else {
                        values[i] = randomLong();
                        builder.appendLong(values[i]);
                    }
                }
                Block block = builder.build();
                if (randomBoolean()) {
                    windows.add(FilledPageGather.Window.compacted(new Block[] { block }, sourceRows));
                    expected.addAll(Arrays.asList(values));
                    total += sourceRows;
                } else {
                    int[] positions = randomSurvivors(sourceRows);
                    windows.add(uncompacted(block, positions.length, positions));
                    for (int p : positions) {
                        expected.add(values[p]);
                    }
                    total += positions.length;
                }
            }
        }
        Block result = FilledPageGather.gatherColumn(windows, 0, total, blockFactory);
        assertThat(result.getPositionCount(), equalTo(total));
        LongBlock longs = (LongBlock) result;
        for (int i = 0; i < total; i++) {
            if (expected.get(i) == null) {
                assertTrue("position " + i, longs.isNull(i));
            } else {
                assertThat("position " + i, longs.getLong(longs.getFirstValueIndex(i)), equalTo(expected.get(i)));
            }
        }
        result.close();
    }

    public void testMixedNullAndValueWindows() {
        List<FilledPageGather.Window> windows = List.of(
            FilledPageGather.Window.compacted(new Block[] { blockFactory.newConstantNullBlock(2) }, 2),
            uncompacted(longs(5, 6, 7), 2, 0, 2),
            uncompacted(blockFactory.newConstantNullBlock(4), 1, 3)
        );
        Block result = FilledPageGather.gatherColumn(windows, 0, 5, blockFactory);
        LongBlock longs = (LongBlock) result;
        assertTrue(longs.isNull(0));
        assertTrue(longs.isNull(1));
        assertThat(longs.getLong(longs.getFirstValueIndex(2)), equalTo(5L));
        assertThat(longs.getLong(longs.getFirstValueIndex(3)), equalTo(7L));
        assertTrue(longs.isNull(4));
        result.close();
    }

    public void testAllNullWindowsStayConstantNull() {
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(blockFactory.newConstantNullBlock(6), 2, 1, 5),
            FilledPageGather.Window.compacted(new Block[] { blockFactory.newConstantNullBlock(3) }, 3)
        );
        Block result = FilledPageGather.gatherColumn(windows, 0, 5, blockFactory);
        assertThat(result.elementType(), equalTo(ElementType.NULL));
        assertThat(result.getPositionCount(), equalTo(5));
        result.close();
    }

    /** One dictionary instance and a dense page: only ordinals are copied and the dictionary is shared. */
    public void testOrdinalsKeptOverSameDictionary() {
        BytesRefVector dictionary = dictionary("x", "y");
        dictionary.incRef();
        Block first = ordinals(dictionary, 0, 1, 0, 1, 0, 1, 0, 1);
        Block second = ordinals(dictionary, 1, 0, 1, 1, 0, 1);
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 4, 1, 3, 4, 7),
            FilledPageGather.Window.compacted(new Block[] { second }, 6)
        );
        blockFactory.bytesRefBuilders = 0;
        Block result = FilledPageGather.gatherColumn(windows, 0, 10, blockFactory);
        OrdinalBytesRefBlock ordinal = ((BytesRefBlock) result).asOrdinals();
        assertNotNull("windows over one dictionary must stay ordinal", ordinal);
        assertThat(ordinal.getDictionaryVector(), sameInstance(dictionary));
        assertThat("no values copied", blockFactory.bytesRefBuilders, equalTo(0));
        assertStrings(result, "y", "y", "x", "y", "y", "x", "y", "y", "x", "y");
        result.close();
    }

    public void testSameOrdinalBecomesConstant() {
        BytesRefVector dictionary = dictionary("x", "y");
        dictionary.incRef();
        Block first = ordinals(dictionary, 0, 1, 1, 0, 1, 1, 1, 1);
        Block second = ordinals(dictionary, 1, 1, 1, 1);
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 6, 1, 2, 4, 5, 6, 7),
            FilledPageGather.Window.compacted(new Block[] { second }, 4)
        );
        Block result = FilledPageGather.gatherColumn(windows, 0, 10, blockFactory);
        BytesRefVector vector = ((BytesRefBlock) result).asVector();
        assertNotNull(vector);
        assertTrue("one ordinal survives everywhere", vector.isConstant());
        assertThat(vector.getBytesRef(0, new BytesRef()), equalTo(new BytesRef("y")));
        result.close();
    }

    /**
     * A page sparse over the dictionary is copied value by value, as {@code PageColumnReader.filterBlock}
     * does for one window, so it does not keep the whole dictionary alive.
     */
    public void testValuesCopiedWhenSparse() {
        String[] entries = new String[64];
        for (int i = 0; i < entries.length; i++) {
            entries[i] = "v" + i;
        }
        BytesRefVector dictionary = dictionary(entries);
        dictionary.incRef();
        Block first = ordinals(dictionary, 3, 9, 27, 63);
        Block second = ordinals(dictionary, 1, 2);
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 2, 1, 3),
            FilledPageGather.Window.compacted(new Block[] { second }, 2)
        );
        Block result = FilledPageGather.gatherColumn(windows, 0, 4, blockFactory);
        assertNull("a sparse page must not keep the dictionary", ((BytesRefBlock) result).asOrdinals());
        assertStrings(result, "v9", "v63", "v1", "v2");
        result.close();
    }

    /** Equal contents but separate instances: identity only, so values are copied. */
    public void testOrdinalsCopiedWhenDictionariesDiffer() {
        BytesRefVector a = dictionary("x", "y");
        BytesRefVector b = dictionary("x", "y");
        Block first = ordinals(a, 0, 1, 0, 1, 0, 1);
        Block second = ordinals(b, 1, 0, 1, 0, 1, 0);
        List<FilledPageGather.Window> windows = List.of(
            FilledPageGather.Window.compacted(new Block[] { first }, 6),
            FilledPageGather.Window.compacted(new Block[] { second }, 6)
        );
        Block result = FilledPageGather.gatherColumn(windows, 0, 12, blockFactory);
        assertThat(((BytesRefBlock) result).asOrdinals(), nullValue());
        assertStrings(result, "x", "y", "x", "y", "x", "y", "y", "x", "y", "x", "y", "x");
        result.close();
    }

    public void testSameConstantStaysConstant() {
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(blockFactory.newConstantBytesRefBlockWith(new BytesRef("REJECT"), 10), 3, 2, 5, 9),
            FilledPageGather.Window.compacted(new Block[] { blockFactory.newConstantBytesRefBlockWith(new BytesRef("REJECT"), 4) }, 4)
        );
        blockFactory.bytesRefBuilders = 0;
        Block result = FilledPageGather.gatherColumn(windows, 0, 7, blockFactory);
        BytesRefVector vector = ((BytesRefBlock) result).asVector();
        assertNotNull(vector);
        assertTrue(vector.isConstant());
        assertThat(result.getPositionCount(), equalTo(7));
        assertThat(vector.getBytesRef(0, new BytesRef()), equalTo(new BytesRef("REJECT")));
        assertThat(blockFactory.bytesRefBuilders, equalTo(0));
        result.close();
    }

    public void testDifferentConstantsAreCopied() {
        List<FilledPageGather.Window> windows = List.of(
            FilledPageGather.Window.compacted(new Block[] { blockFactory.newConstantBytesRefBlockWith(new BytesRef("a"), 2) }, 2),
            FilledPageGather.Window.compacted(new Block[] { blockFactory.newConstantBytesRefBlockWith(new BytesRef("b"), 1) }, 1)
        );
        Block result = FilledPageGather.gatherColumn(windows, 0, 3, blockFactory);
        assertStrings(result, "a", "a", "b");
        result.close();
    }

    /** A breaker trip while gathering leaves every input with its window, which then closes it once. */
    public void testBreakerTripLeavesInputsWithWindows() {
        Block first = strings("a", "b", "c");
        Block second = strings("d", "e");
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 2, 0, 2),
            FilledPageGather.Window.compacted(new Block[] { second }, 2)
        );
        BlockFactory tripping = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new LimitedBreaker("tripping", ByteSizeValue.ofBytes(0)))
            .build();
        expectThrows(CircuitBreakingException.class, () -> FilledPageGather.gatherColumn(windows, 0, 4, tripping));
        assertFalse(first.isReleased());
        assertFalse(second.isReleased());
        assertThat(windows.get(0).block(0), sameInstance(first));
        Releasables.closeExpectNoException(windows);
        assertTrue(first.isReleased() && second.isReleased());
        // Closing again must not release anything twice.
        Releasables.closeExpectNoException(windows);
    }

    /** A breaker trip on the ordinal path leaves the shared dictionary referenced only by the inputs. */
    public void testBreakerTripOnOrdinalPathKeepsDictionaryRefs() {
        BytesRefVector dictionary = dictionary("x", "y");
        dictionary.incRef();
        Block first = ordinals(dictionary, 0, 1, 0, 1, 0, 1, 0, 1);
        Block second = ordinals(dictionary, 1, 0, 1, 1);
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 6, 0, 1, 2, 3, 4, 5),
            FilledPageGather.Window.compacted(new Block[] { second }, 4)
        );
        BlockFactory tripping = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new LimitedBreaker("tripping", ByteSizeValue.ofBytes(0)))
            .build();
        expectThrows(CircuitBreakingException.class, () -> FilledPageGather.gatherColumn(windows, 0, 10, tripping));
        assertFalse(first.isReleased());
        assertFalse(second.isReleased());
        Releasables.closeExpectNoException(windows);
        assertTrue("both inputs released, so the dictionary is too", dictionary.isReleased());
    }

    /** Multivalued positions, including a run of consecutive positions, keep their values and ordering flag. */
    public void testMultivaluedPositionsAndOrdering() {
        LongBlock first;
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(4)) {
            builder.beginPositionEntry().appendLong(1).appendLong(2).endPositionEntry();
            builder.appendLong(3);
            builder.beginPositionEntry().appendLong(4).appendLong(5).appendLong(6).endPositionEntry();
            builder.appendNull();
            first = builder.mvOrdering(Block.MvOrdering.SORTED_ASCENDING).build();
        }
        LongBlock second;
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(1)) {
            builder.beginPositionEntry().appendLong(7).appendLong(8).endPositionEntry();
            second = builder.mvOrdering(Block.MvOrdering.SORTED_ASCENDING).build();
        }
        List<FilledPageGather.Window> windows = List.of(
            uncompacted(first, 3, 1, 2, 3),
            FilledPageGather.Window.compacted(new Block[] { second }, 1)
        );
        LongBlock result = (LongBlock) FilledPageGather.gatherColumn(windows, 0, 4, blockFactory);
        assertThat(result.getPositionCount(), equalTo(4));
        assertThat(result.mvOrdering(), equalTo(Block.MvOrdering.SORTED_ASCENDING));
        assertThat(result.getValueCount(0), equalTo(1));
        assertThat(result.getLong(result.getFirstValueIndex(0)), equalTo(3L));
        assertThat(result.getValueCount(1), equalTo(3));
        assertThat(result.getLong(result.getFirstValueIndex(1) + 2), equalTo(6L));
        assertTrue(result.isNull(2));
        assertThat(result.getValueCount(3), equalTo(2));
        assertThat(result.getLong(result.getFirstValueIndex(3) + 1), equalTo(8L));
        result.close();
    }

    /** A window may flag only some columns as uncompacted; each column takes its own shape. */
    public void testMultiColumnWindowMixesFlaggedAndCompactedColumns() {
        // Column 0 is held at full width (5 source rows), column 1 already holds the 2 survivors.
        FilledPageGather.Window first = FilledPageGather.Window.withUncompacted(
            new Block[] { longs(10, 11, 12, 13, 14), strings("b", "e") },
            2,
            new int[] { 1, 4 },
            new boolean[] { true, false }
        );
        FilledPageGather.Window second = FilledPageGather.Window.compacted(new Block[] { longs(20), strings("z") }, 1);
        List<FilledPageGather.Window> windows = List.of(first, second);
        Block ids = FilledPageGather.gatherColumn(windows, 0, 3, blockFactory);
        Block names = FilledPageGather.gatherColumn(windows, 1, 3, blockFactory);
        assertLongs(ids, 11L, 14L, 20L);
        assertStrings(names, "b", "e", "z");
        Releasables.closeExpectNoException(ids, names);
    }

    /** Runs of a sparse decode are gathered in one pass alongside a full-width window. */
    public void testRunsGatheredInOnePass() {
        Block full = strings("a", "b", "c", "d");
        Block[] runs = { strings("e"), strings("f", "g"), strings("h") };
        List<FilledPageGather.Window> windows = List.of(uncompacted(full, 2, 0, 3), runsWindow(runs));
        blockFactory.bytesRefBuilders = 0;
        Block result = FilledPageGather.gatherColumn(windows, 0, 6, blockFactory);
        assertThat("one gather pass", blockFactory.bytesRefBuilders, equalTo(1));
        assertStrings(result, "a", "d", "e", "f", "g", "h");
        assertTrue(full.isReleased());
        for (Block run : runs) {
            assertTrue(run.isReleased());
        }
        result.close();
    }

    /** One window of ordinal runs over one dictionary: dense, so only ordinals are copied. */
    public void testSingleWindowOfOrdinalRunsStaysOrdinalWhenDense() {
        BytesRefVector dictionary = dictionary("x", "y");
        dictionary.incRef();
        dictionary.incRef();
        Block[] runs = { ordinals(dictionary, 0, 1, 1, 0, 1), ordinals(dictionary, 1), ordinals(dictionary, 0, 0, 1, 1) };
        blockFactory.bytesRefBuilders = 0;
        Block result = FilledPageGather.gatherColumn(List.of(runsWindow(runs)), 0, 10, blockFactory);
        assertNotNull(((BytesRefBlock) result).asOrdinals());
        assertThat(blockFactory.bytesRefBuilders, equalTo(0));
        assertStrings(result, "x", "y", "y", "x", "y", "y", "x", "x", "y", "y");
        result.close();
        assertTrue(dictionary.isReleased());
    }

    /** One window of ordinal runs sparse over a large dictionary must not keep it: values are copied. */
    public void testSingleWindowOfOrdinalRunsCopiedWhenSparse() {
        String[] entries = new String[64];
        for (int i = 0; i < entries.length; i++) {
            entries[i] = "v" + i;
        }
        BytesRefVector dictionary = dictionary(entries);
        dictionary.incRef();
        Block[] runs = { ordinals(dictionary, 7), ordinals(dictionary, 42, 3) };
        Block result = FilledPageGather.gatherColumn(List.of(runsWindow(runs)), 0, 3, blockFactory);
        assertNull(((BytesRefBlock) result).asOrdinals());
        assertStrings(result, "v7", "v42", "v3");
        result.close();
        assertTrue(dictionary.isReleased());
    }

    /** A single ordinal run sparse over its dictionary is copied, not handed over with the dictionary. */
    public void testSingleSparseOrdinalRunIsCopied() {
        String[] entries = new String[64];
        for (int i = 0; i < entries.length; i++) {
            entries[i] = "v" + i;
        }
        BytesRefVector dictionary = dictionary(entries);
        Block run = ordinals(dictionary, 5, 9, 11);
        Block result = FilledPageGather.gatherColumn(List.of(runsWindow(run)), 0, 3, blockFactory);
        assertNull(((BytesRefBlock) result).asOrdinals());
        assertStrings(result, "v5", "v9", "v11");
        assertTrue(run.isReleased());
        assertTrue(dictionary.isReleased());
        result.close();
    }

    /** The density gate counts non-null values: dense by positions, sparse by values, so values are copied. */
    public void testNullPositionsDoNotCountTowardsDensity() {
        BytesRefVector dictionary = dictionary("a", "b", "c", "d", "e", "f");
        dictionary.incRef();
        Block[] runs = { ordinals(dictionary, 0, 1, 2), blockFactory.newConstantNullBlock(6), ordinals(dictionary, 3, 4, 5) };
        Block result = FilledPageGather.gatherColumn(List.of(runsWindow(runs)), 0, 12, blockFactory);
        assertNull("6 values over 6 entries is sparse", ((BytesRefBlock) result).asOrdinals());
        assertThat(result.getPositionCount(), equalTo(12));
        assertTrue(result.isNull(3) && result.isNull(8));
        result.close();
        assertTrue(dictionary.isReleased());
    }

    /** A breaker trip leaves runs with their window; closing it releases each run once. */
    public void testBreakerTripLeavesRunsWithWindow() {
        Block[] runs = { strings("a"), strings("b", "c") };
        FilledPageGather.Window window = runsWindow(runs);
        List<FilledPageGather.Window> windows = List.of(window, FilledPageGather.Window.compacted(new Block[] { strings("d") }, 1));
        BlockFactory tripping = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new LimitedBreaker("tripping", ByteSizeValue.ofBytes(0)))
            .build();
        expectThrows(CircuitBreakingException.class, () -> FilledPageGather.gatherColumn(windows, 0, 4, tripping));
        for (Block run : runs) {
            assertFalse(run.isReleased());
        }
        Releasables.closeExpectNoException(windows);
        for (Block run : runs) {
            assertTrue(run.isReleased());
        }
        Releasables.closeExpectNoException(windows);
    }

    private static FilledPageGather.Window runsWindow(Block... runs) {
        int rows = 0;
        for (Block run : runs) {
            rows += run.getPositionCount();
        }
        return FilledPageGather.Window.of(new Block[1], new Block[][] { runs }, rows, null, null);
    }

    private FilledPageGather.Window uncompacted(Block block, int rows, int... positions) {
        return FilledPageGather.Window.withUncompacted(new Block[] { block }, rows, positions, new boolean[] { true });
    }

    private static int[] randomSurvivors(int sourceRows) {
        List<Integer> kept = new ArrayList<>();
        for (int i = 0; i < sourceRows; i++) {
            if (randomBoolean()) {
                kept.add(i);
            }
        }
        if (kept.isEmpty()) {
            kept.add(between(0, sourceRows - 1));
        }
        return kept.stream().mapToInt(Integer::intValue).toArray();
    }

    private Block longs(long... values) {
        return blockFactory.newLongArrayVector(values, values.length).asBlock();
    }

    private Block strings(String... values) {
        try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(values.length)) {
            for (String value : values) {
                builder.appendBytesRef(new BytesRef(value));
            }
            return builder.build().asBlock();
        }
    }

    /** A dictionary vector owning one reference; callers incRef once per extra block that shares it. */
    private BytesRefVector dictionary(String... entries) {
        BytesRefArray array = new BytesRefArray(entries.length, blockFactory.bigArrays());
        for (String entry : entries) {
            array.append(new BytesRef(entry));
        }
        return blockFactory.newBytesRefArrayVector(array, entries.length);
    }

    /** Takes over one reference of {@code dictionary}. */
    private Block ordinals(BytesRefVector dictionary, int... ordinals) {
        IntBlock ords = blockFactory.newIntArrayVector(ordinals, ordinals.length).asBlock();
        return new OrdinalBytesRefBlock(ords, dictionary);
    }

    private static void assertLongs(Block block, long... expected) {
        LongBlock longs = (LongBlock) block;
        assertThat(longs.getPositionCount(), equalTo(expected.length));
        for (int i = 0; i < expected.length; i++) {
            assertThat(longs.getLong(longs.getFirstValueIndex(i)), equalTo(expected[i]));
        }
    }

    private static void assertStrings(Block block, String... expected) {
        BytesRefBlock bytes = (BytesRefBlock) block;
        assertThat(bytes.getPositionCount(), equalTo(expected.length));
        BytesRef scratch = new BytesRef();
        for (int i = 0; i < expected.length; i++) {
            assertThat("position " + i, bytes.getBytesRef(bytes.getFirstValueIndex(i), scratch), equalTo(new BytesRef(expected[i])));
        }
    }
}
