/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.CountingBreaker;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

/**
 * Unit coverage for {@link BlockChunks#concat}, the shared null-safe concatenation helper used by
 * the sparse decode paths. The randomized test builds an arbitrary sequence of chunks for one
 * element type, randomly replacing whole chunks with {@code ConstantNullBlock}s (the shape the
 * decoder emits for an all-null run), and asserts the concatenated output equals a reference block
 * assembled by appending every chunk's positions in order.
 *
 * <p>Directly reproduces the null-leading-run crash (#152592): before the fix, resolving the
 * builder element type from the first chunk turned a leading all-null run into a
 * {@code ConstantNullBlock.Builder}, which then rejected the next non-null chunk's {@code copyFrom}.
 */
public class BlockChunksTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * Explicit regression for the reported crash: the first surviving run is all-null, a later run
     * has values. Pre-fix this threw "can't append non-null values to a null block".
     */
    public void testNullLeadingRun() {
        for (ElementType type : List.of(
            ElementType.INT,
            ElementType.LONG,
            ElementType.DOUBLE,
            ElementType.BOOLEAN,
            ElementType.BYTES_REF
        )) {
            List<Object[]> expected = new ArrayList<>();
            List<Block> chunks = new ArrayList<>();
            chunks.add(nullChunk(2, expected));
            chunks.add(valueChunk(type, 3, false, expected));
            assertConcatMatches(type, chunks, expected);
        }
    }

    public void testRandom() {
        int iters = scaledRandomIntBetween(50, 300);
        for (int iter = 0; iter < iters; iter++) {
            ElementType type = randomFrom(
                ElementType.INT,
                ElementType.LONG,
                ElementType.DOUBLE,
                ElementType.BOOLEAN,
                ElementType.BYTES_REF
            );
            int numChunks = between(1, 6);
            List<Object[]> expected = new ArrayList<>();
            List<Block> chunks = new ArrayList<>(numChunks);
            for (int c = 0; c < numChunks; c++) {
                int positions = between(1, 8);
                if (randomBoolean()) {
                    // Whole all-null run, as ConstantNullBlock — the shape the decoder emits.
                    chunks.add(nullChunk(positions, expected));
                } else {
                    // Typed chunk, possibly carrying interior nulls of its own.
                    chunks.add(valueChunk(type, positions, randomBoolean(), expected));
                }
            }
            assertConcatMatches(type, chunks, expected);
        }
    }

    /**
     * Ownership contract on the failure path: when concat throws (here via the mixed-element-type
     * fail-fast assert) it must NOT close any input chunk — the caller's catch/finally owns their
     * release. Verifies the chunks are still live after the throw, then releases them.
     */
    public void testThrowLeavesChunksForCaller() {
        List<Object[]> ignored = new ArrayList<>();
        Block a = valueChunk(ElementType.INT, 3, false, ignored);
        Block b = valueChunk(ElementType.LONG, 2, false, ignored);
        List<Block> chunks = List.of(a, b);
        // Two genuinely different non-NULL element types trip the fail-fast type-agreement assert.
        AssertionError e = expectThrows(AssertionError.class, () -> BlockChunks.concat(chunks, blockFactory));
        assertTrue(e.getMessage().contains("mixed element types"));
        assertFalse("chunk must be left open on throw", a.isReleased());
        assertFalse("chunk must be left open on throw", b.isReleased());
        Releasables.closeExpectNoException(a, b);
    }

    /**
     * All-null branch failure contract: if {@code newConstantNullBlock} trips the breaker, concat
     * must not have closed any chunk (it allocates the result before closing). A zero-limit breaker
     * forces the trip; the input chunks (built on an unbounded factory) must survive for the caller.
     */
    public void testAllNullBranchBreakerTripLeavesChunksForCaller() {
        List<Object[]> ignored = new ArrayList<>();
        Block a = nullChunk(2, ignored);
        Block b = nullChunk(3, ignored);
        List<Block> chunks = List.of(a, b);
        BlockFactory tripping = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new LimitedBreaker("test", ByteSizeValue.ofBytes(0)))
            .build();
        expectThrows(CircuitBreakingException.class, () -> BlockChunks.concat(chunks, tripping));
        assertFalse("chunk must be left open when the all-null allocation trips", a.isReleased());
        assertFalse("chunk must be left open when the all-null allocation trips", b.isReleased());
        Releasables.closeExpectNoException(a, b);
    }

    public void testAllNullYieldsConstantNullBlock() {
        int numChunks = between(1, 5);
        List<Object[]> expected = new ArrayList<>();
        List<Block> chunks = new ArrayList<>(numChunks);
        for (int c = 0; c < numChunks; c++) {
            chunks.add(nullChunk(between(1, 6), expected));
        }
        Block[] snapshot = chunks.toArray(Block[]::new);
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            assertEquals(ElementType.NULL, result.elementType());
            assertEquals(expected.size(), result.getPositionCount());
            assertTrue(result.areAllValuesNull());
            for (Block c : snapshot) {
                assertTrue("all-null input chunk must be released", c == result || c.isReleased());
            }
        } finally {
            result.close();
        }
    }

    /**
     * A single chunk is handed back as is: nothing is copied and ownership moves to the caller.
     */
    public void testSingleChunkIsReturnedAsIs() {
        List<Object[]> expected = new ArrayList<>();
        Block only = randomBoolean()
            ? nullChunk(between(1, 4), expected)
            : valueChunk(ElementType.BYTES_REF, between(1, 4), true, expected);
        Block result = BlockChunks.concat(List.of(only), blockFactory);
        try {
            assertSame(only, result);
            assertFalse(result.isReleased());
        } finally {
            result.close();
        }
    }

    /**
     * Ordinal chunks over one dictionary vector (one column chunk's batches) and all-null runs,
     * dense over the dictionary, merge into an ordinal block over that same vector. The chunks are
     * released and the merged block holds the only remaining dictionary ref; only the merged
     * ordinals are charged to the breaker.
     */
    public void testSharedDictionaryChunksStayOrdinal() {
        CountingBreaker breaker = new CountingBreaker();
        BlockFactory counting = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        BytesRefVector dictionary = dictionary("a", "b", "c");
        List<Object[]> expected = new ArrayList<>();
        List<Block> chunks = new ArrayList<>();
        chunks.add(ordinalChunk(dictionary, expected, 2, 0, 1, 0, 2, 1));
        chunks.add(nullChunk(2, expected));
        chunks.add(ordinalChunk(dictionary, expected, 1, 0, 2, 2, 1));
        dictionary.decRef();
        Block[] snapshot = chunks.toArray(Block[]::new);
        Block result = BlockChunks.concat(chunks, counting);
        try {
            OrdinalBytesRefBlock ordinal = ((BytesRefBlock) result).asOrdinals();
            assertNotNull("dense shared-dictionary chunks must stay ordinal", ordinal);
            assertSame(dictionary, ordinal.getDictionaryVector());
            assertEquals("only the merged ordinals are charged", ordinal.getOrdinalsBlock().ramBytesUsed(), breaker.getUsed());
            assertValues(result, expected);
            for (Block c : snapshot) {
                assertTrue("input chunk must be released after concat", c.isReleased());
            }
            assertFalse("the merged block keeps the dictionary alive", dictionary.isReleased());
        } finally {
            result.close();
        }
        assertTrue("the merged block held the last dictionary ref", dictionary.isReleased());
        assertEquals(0, breaker.getUsed());
    }

    /**
     * Random ordinal chunks over one dictionary, with nulls, multivalued positions and whole
     * all-null runs, merge to the same values in order. A trailing ten-row chunk without nulls keeps
     * the merge dense over the (at most four entry) dictionary.
     */
    public void testSharedDictionaryRandom() {
        int dictSize = between(1, 4);
        String[] terms = new String[dictSize];
        for (int i = 0; i < dictSize; i++) {
            terms[i] = "term-" + i;
        }
        BytesRefVector dictionary = dictionary(terms);
        List<List<BytesRef>> expected = new ArrayList<>();
        List<Block> chunks = new ArrayList<>();
        int extraChunks = between(0, 5);
        for (int c = 0; c < extraChunks; c++) {
            int positions = between(0, 8);
            if (randomBoolean()) {
                chunks.add(blockFactory.newConstantNullBlock(positions));
                for (int p = 0; p < positions; p++) {
                    expected.add(null);
                }
            } else {
                chunks.add(randomOrdinalChunk(dictionary, terms, positions, true, expected));
            }
        }
        chunks.add(randomOrdinalChunk(dictionary, terms, 10, false, expected));
        dictionary.decRef();
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            OrdinalBytesRefBlock ordinal = ((BytesRefBlock) result).asOrdinals();
            assertNotNull(ordinal);
            assertSame(dictionary, ordinal.getDictionaryVector());
            assertEquals(expected, valuesOf(ordinal));
        } finally {
            result.close();
        }
        assertTrue(dictionary.isReleased());
    }

    /**
     * The multivalue ordering survives when every ordinal chunk agrees on it and degrades to
     * {@link Block.MvOrdering#UNORDERED} otherwise.
     */
    public void testSharedDictionaryMvOrdering() {
        BytesRefVector dictionary = dictionary("a", "b", "c");
        boolean agree = randomBoolean();
        List<Block> chunks = new ArrayList<>();
        chunks.add(sortedMultivalueChunk(dictionary, Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING));
        chunks.add(sortedMultivalueChunk(dictionary, Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING));
        chunks.add(blockFactory.newConstantNullBlock(8));
        chunks.add(sortedMultivalueChunk(dictionary, Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING));
        // Density counts values, not null positions: 12 values over 3 entries keeps the merge ordinal.
        chunks.add(
            sortedMultivalueChunk(dictionary, agree ? Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING : Block.MvOrdering.UNORDERED)
        );
        dictionary.decRef();
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            assertNotNull(((BytesRefBlock) result).asOrdinals());
            Block.MvOrdering expected = agree ? Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING : Block.MvOrdering.UNORDERED;
            assertEquals(expected, result.mvOrdering());
        } finally {
            result.close();
        }
        assertTrue(dictionary.isReleased());
    }

    /**
     * A merge that would be sparse over a large dictionary is copied, so a small page does not
     * carry the whole chunk dictionary to consumers that do per-entry work. This trips the second
     * density clause: at least ten positions, but fewer than twice the dictionary size.
     */
    public void testSparseSharedDictionaryChunksAreCopied() {
        BytesRefVector dictionary = dictionary("a", "b", "c", "d", "e", "f", "g", "h");
        List<Object[]> expected = new ArrayList<>();
        List<Block> chunks = new ArrayList<>();
        chunks.add(ordinalChunk(dictionary, expected, 0, 1, 2, 3, 4, 5));
        chunks.add(ordinalChunk(dictionary, expected, 6, 7, 0, 1, 2, 3));
        dictionary.decRef();
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            assertNull("12 positions over 8 entries is not dense: copy", ((BytesRefBlock) result).asOrdinals());
            assertValues(result, expected);
        } finally {
            result.close();
        }
        assertTrue(dictionary.isReleased());
    }

    /**
     * Null positions give a dictionary fast path nothing to work on, so they don't count toward
     * density: 15 positions over 3 entries, but only 5 of them values, is copied.
     */
    public void testNullsDoNotCountTowardDensity() {
        BytesRefVector dictionary = dictionary("a", "b", "c");
        List<Object[]> expected = new ArrayList<>();
        List<Block> chunks = new ArrayList<>();
        chunks.add(ordinalChunk(dictionary, expected, 0, 1, 2));
        chunks.add(nullChunk(10, expected));
        chunks.add(ordinalChunk(dictionary, expected, 2, 1));
        dictionary.decRef();
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            assertNull("5 values over 3 entries is not dense: copy", ((BytesRefBlock) result).asOrdinals());
            assertValues(result, expected);
        } finally {
            result.close();
        }
        assertTrue(dictionary.isReleased());
    }

    /**
     * Fallback: chunks over different dictionary instances (even with equal contents), or mixed
     * with a non-ordinal keyword chunk (a PLAIN page or a constant run), are copied value by value
     * into a regular block. The chunks are dense, so only the shape forces the copy.
     */
    public void testChunksWithoutSharedDictionaryAreCopied() {
        BytesRefVector first = dictionary("a", "b");
        BytesRefVector second = null;
        List<Object[]> expected = new ArrayList<>();
        List<Block> chunks = new ArrayList<>();
        chunks.add(ordinalChunk(first, expected, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0));
        switch (between(0, 2)) {
            case 0 -> {
                second = dictionary("a", "b");
                chunks.add(ordinalChunk(second, expected, 0, 1));
                second.decRef();
            }
            case 1 -> chunks.add(valueChunk(ElementType.BYTES_REF, between(1, 3), false, expected));
            case 2 -> {
                chunks.add(blockFactory.newConstantBytesRefBlockWith(new BytesRef("a"), 2));
                expected.add(new Object[] { new BytesRef("a") });
                expected.add(new Object[] { new BytesRef("a") });
            }
            default -> throw new AssertionError("unexpected case");
        }
        first.decRef();
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            assertNull("no shared dictionary: values are copied", ((BytesRefBlock) result).asOrdinals());
            assertValues(result, expected);
        } finally {
            result.close();
        }
        assertTrue(first.isReleased());
        assertTrue(second == null || second.isReleased());
    }

    /**
     * Ordinal-path failure contract: a breaker trip while building the merged ordinals must leave
     * every chunk, and the dictionary refs they hold, to the caller.
     */
    public void testSharedDictionaryBreakerTripLeavesChunksForCaller() {
        BytesRefVector dictionary = dictionary("a", "b");
        List<Object[]> ignored = new ArrayList<>();
        Block a = ordinalChunk(dictionary, ignored, 0, 1, 0, 1, 0, 1);
        Block b = ordinalChunk(dictionary, ignored, 1, 0, 1, 0, 1, 0);
        dictionary.decRef();
        BlockFactory tripping = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new LimitedBreaker("test", ByteSizeValue.ofBytes(0)))
            .build();
        expectThrows(CircuitBreakingException.class, () -> BlockChunks.concat(List.of(a, b), tripping));
        assertFalse("chunk must be left open when the ordinal merge trips", a.isReleased());
        assertFalse("chunk must be left open when the ordinal merge trips", b.isReleased());
        Releasables.closeExpectNoException(a, b);
        assertTrue("no dictionary ref may leak from the failed merge", dictionary.isReleased());
    }

    private BytesRefVector dictionary(String... terms) {
        try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(terms.length)) {
            for (String term : terms) {
                builder.appendBytesRef(new BytesRef(term));
            }
            return builder.build();
        }
    }

    /** Builds an ordinal chunk over {@code dictionary}, taking its own dictionary ref. */
    private Block ordinalChunk(BytesRefVector dictionary, List<Object[]> expected, int... ordinals) {
        BytesRef scratch = new BytesRef();
        for (int ord : ordinals) {
            expected.add(new Object[] { BytesRef.deepCopyOf(dictionary.getBytesRef(ord, scratch)) });
        }
        IntBlock ordinalsBlock = blockFactory.newIntArrayVector(ordinals, ordinals.length).asBlock();
        dictionary.incRef();
        return new OrdinalBytesRefBlock(ordinalsBlock, dictionary);
    }

    private Block randomOrdinalChunk(
        BytesRefVector dictionary,
        String[] terms,
        int positions,
        boolean withNulls,
        List<List<BytesRef>> expected
    ) {
        IntBlock ordinals;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(positions)) {
            for (int p = 0; p < positions; p++) {
                int valueCount = between(withNulls ? 0 : 1, 3);
                if (valueCount == 0) {
                    builder.appendNull();
                    expected.add(null);
                    continue;
                }
                List<BytesRef> values = new ArrayList<>(valueCount);
                if (valueCount > 1) {
                    builder.beginPositionEntry();
                }
                for (int v = 0; v < valueCount; v++) {
                    int ord = between(0, terms.length - 1);
                    builder.appendInt(ord);
                    values.add(new BytesRef(terms[ord]));
                }
                if (valueCount > 1) {
                    builder.endPositionEntry();
                }
                expected.add(values);
            }
            ordinals = builder.build();
        }
        dictionary.incRef();
        return new OrdinalBytesRefBlock(ordinals, dictionary);
    }

    /** Two positions, {@code [a, c]} and {@code [b]}, over {@code dictionary} with the given ordering. */
    private Block sortedMultivalueChunk(BytesRefVector dictionary, Block.MvOrdering ordering) {
        IntBlock ordinals;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(3)) {
            builder.beginPositionEntry();
            builder.appendInt(0);
            builder.appendInt(2);
            builder.endPositionEntry();
            builder.appendInt(1);
            ordinals = builder.mvOrdering(ordering).build();
        }
        dictionary.incRef();
        return new OrdinalBytesRefBlock(ordinals, dictionary);
    }

    private static List<List<BytesRef>> valuesOf(BytesRefBlock block) {
        List<List<BytesRef>> values = new ArrayList<>(block.getPositionCount());
        BytesRef scratch = new BytesRef();
        for (int p = 0; p < block.getPositionCount(); p++) {
            if (block.isNull(p)) {
                values.add(null);
                continue;
            }
            int first = block.getFirstValueIndex(p);
            List<BytesRef> position = new ArrayList<>(block.getValueCount(p));
            for (int i = first; i < first + block.getValueCount(p); i++) {
                position.add(BytesRef.deepCopyOf(block.getBytesRef(i, scratch)));
            }
            values.add(position);
        }
        return values;
    }

    private static void assertValues(Block result, List<Object[]> expected) {
        assertEquals(expected.size(), result.getPositionCount());
        for (int i = 0; i < expected.size(); i++) {
            Object[] cell = expected.get(i);
            if (cell == null) {
                assertTrue("position " + i + " should be null", result.isNull(i));
            } else {
                assertFalse("position " + i + " should be non-null", result.isNull(i));
                assertValueEquals(ElementType.BYTES_REF, result, i, cell[0]);
            }
        }
    }

    private void assertConcatMatches(ElementType type, List<Block> chunks, List<Object[]> expected) {
        Block[] snapshot = chunks.toArray(Block[]::new);
        Block result = BlockChunks.concat(chunks, blockFactory);
        try {
            assertEquals(expected.size(), result.getPositionCount());
            for (int i = 0; i < expected.size(); i++) {
                Object[] cell = expected.get(i);
                if (cell == null) {
                    assertTrue("position " + i + " should be null", result.isNull(i));
                    continue;
                }
                assertFalse("position " + i + " should be non-null", result.isNull(i));
                assertValueEquals(type, result, i, cell[0]);
            }
            for (Block c : snapshot) {
                assertTrue("input chunk must be released after concat", c == result || c.isReleased());
            }
        } finally {
            result.close();
        }
    }

    private static void assertValueEquals(ElementType type, Block block, int pos, Object expected) {
        switch (type) {
            case INT -> assertEquals(expected, ((IntBlock) block).getInt(block.getFirstValueIndex(pos)));
            case LONG -> assertEquals(expected, ((LongBlock) block).getLong(block.getFirstValueIndex(pos)));
            case DOUBLE -> assertEquals((double) expected, ((DoubleBlock) block).getDouble(block.getFirstValueIndex(pos)), 0.0);
            case BOOLEAN -> assertEquals(expected, ((BooleanBlock) block).getBoolean(block.getFirstValueIndex(pos)));
            case BYTES_REF -> assertEquals(expected, ((BytesRefBlock) block).getBytesRef(block.getFirstValueIndex(pos), new BytesRef()));
            default -> throw new AssertionError("unexpected element type " + type);
        }
    }

    private Block nullChunk(int positions, List<Object[]> expected) {
        for (int i = 0; i < positions; i++) {
            expected.add(null);
        }
        return blockFactory.newConstantNullBlock(positions);
    }

    private Block valueChunk(ElementType type, int positions, boolean withNulls, List<Object[]> expected) {
        try (Block.Builder builder = type.newBlockBuilder(positions, blockFactory)) {
            for (int i = 0; i < positions; i++) {
                if (withNulls && randomBoolean()) {
                    builder.appendNull();
                    expected.add(null);
                } else {
                    Object value = appendRandomValue(type, builder);
                    expected.add(new Object[] { value });
                }
            }
            return builder.build();
        }
    }

    private Object appendRandomValue(ElementType type, Block.Builder builder) {
        switch (type) {
            case INT -> {
                int v = randomInt();
                ((IntBlock.Builder) builder).appendInt(v);
                return v;
            }
            case LONG -> {
                long v = randomLong();
                ((LongBlock.Builder) builder).appendLong(v);
                return v;
            }
            case DOUBLE -> {
                double v = randomDouble();
                ((DoubleBlock.Builder) builder).appendDouble(v);
                return v;
            }
            case BOOLEAN -> {
                boolean v = randomBoolean();
                ((BooleanBlock.Builder) builder).appendBoolean(v);
                return v;
            }
            case BYTES_REF -> {
                BytesRef v = new BytesRef(randomAlphaOfLengthBetween(0, 12));
                ((BytesRefBlock.Builder) builder).appendBytesRef(v);
                return v;
            }
            default -> throw new AssertionError("unexpected element type " + type);
        }
    }
}
