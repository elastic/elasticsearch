/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.columnar.substrate.ColumnIterator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;

import static org.elasticsearch.columnar.ColumnarTestUtils.randomValidBlockSize;
import static org.hamcrest.Matchers.greaterThan;

/** Which bound closes a chunk of which stream, and that a column cut either way reads back the same. */
public class StringColumnChunkBoundsTests extends ColumnarStringTestCase {

    private static final int SMALL_CHUNK = 32;
    private static final int LARGE_CHUNK = 1024 * 1024;

    /** A plain column's values are cut by the plain bound; nothing else it is given cuts them. */
    public void testPlainValuesAreCutByThePlainBound() throws IOException {
        final BytesRef[][] docSlots = mixedDocSlots(200);
        // Small enough that the column is several blocks: a chunk closes only on a block boundary, so a
        // column of one block is one chunk whatever it is told.
        final int blockSize = randomFrom(128, 256);
        assertEquals(
            plainChunks(docSlots, blockSize, ChunkBounds.ofBytes(LARGE_CHUNK), ChunkBounds.ofBytes(LARGE_CHUNK)),
            plainChunks(docSlots, blockSize, ChunkBounds.ofBytes(LARGE_CHUNK), ChunkBounds.ofBytes(SMALL_CHUNK))
        );
        assertThat(
            "a small byte target cuts the values into more chunks than a large one",
            plainChunks(docSlots, blockSize, ChunkBounds.ofBytes(SMALL_CHUNK), ChunkBounds.ofBytes(LARGE_CHUNK)),
            greaterThan(plainChunks(docSlots, blockSize, ChunkBounds.ofBytes(LARGE_CHUNK), ChunkBounds.ofBytes(LARGE_CHUNK)))
        );
    }

    /**
     * A value bound cuts a plain column the byte target never would, and it is a maximum: a chunk takes
     * whole blocks while they fit under it.
     */
    public void testPlainValuesAreCutByTheValueBound() throws IOException {
        final BytesRef[][] docSlots = mixedDocSlots(400);
        for (int blockSize : new int[] { 128, 256 }) {
            for (int maxValues : new int[] { 128, 200, 512, 1000 }) {
                withColumn(
                    docSlots,
                    options(DictionaryPolicy.NONE, blockSize, new ChunkBounds(LARGE_CHUNK, maxValues), ChunkBounds.ofBytes(LARGE_CHUNK)),
                    (metadata, reader) -> assertEquals(
                        "blockSize=" + blockSize + " maxValues=" + maxValues,
                        expectedChunks(plainOf(metadata).values().numValues(), blockSize, maxValues),
                        plainOf(metadata).values().chunks().numChunks()
                    )
                );
            }
        }
    }

    /** Every value still reads back byte for byte when the value bound is what cut the column. */
    public void testAColumnCutByValuesReadsBack() throws IOException {
        final BytesRef[][] docSlots = mixedDocSlots(1000);
        for (int maxValues : new int[] { 1, 100, 128, 1024 }) {
            for (DictionaryPolicy policy : new DictionaryPolicy[] { DictionaryPolicy.NONE, StringColumnOptions.DEFAULT_DICTIONARY }) {
                final ChunkBounds bounds = new ChunkBounds(LARGE_CHUNK, maxValues);
                withColumn(
                    docSlots,
                    options(policy, randomValidBlockSize(), bounds, bounds),
                    (metadata, reader) -> assertValuesReadBack(docSlots, reader)
                );
            }
        }
    }

    /** The values no term names are cut by the escape bound, in bytes and in values alike. */
    public void testEscapesAreCutByTheEscapeBound() throws IOException {
        final BytesRef[][] docSlots = mostlyRepeatedDocSlots(4000, 600);
        final int blockSize = 128;
        assertEscapeChunks(docSlots, blockSize, ChunkBounds.ofBytes(LARGE_CHUNK), Integer.MAX_VALUE);
        assertEscapeChunks(docSlots, blockSize, new ChunkBounds(LARGE_CHUNK, blockSize), blockSize);
        assertEscapeChunks(docSlots, blockSize, new ChunkBounds(LARGE_CHUNK, 3 * blockSize), 3 * blockSize);
    }

    /**
     * The dictionary's own terms are cut by neither of the bounds a caller chooses. They are stored as they
     * are and read where each one lies, so nothing about how the values are cut reaches them.
     */
    public void testTheTermsAreCutByNeitherBound() throws IOException {
        final BytesRef[][] docSlots = mostlyRepeatedDocSlots(4000, 600);
        final int blockSize = randomFrom(128, 256);
        final int loose = termChunks(docSlots, blockSize, ChunkBounds.ofBytes(LARGE_CHUNK), ChunkBounds.ofBytes(LARGE_CHUNK));
        assertEquals(
            "a small plain bound does not reach the terms",
            loose,
            termChunks(docSlots, blockSize, new ChunkBounds(SMALL_CHUNK, 1), ChunkBounds.ofBytes(LARGE_CHUNK))
        );
        assertEquals(
            "a small escape bound does not reach the terms",
            loose,
            termChunks(docSlots, blockSize, ChunkBounds.ofBytes(LARGE_CHUNK), new ChunkBounds(SMALL_CHUNK, 1))
        );
    }

    /**
     * Blocks taken whole into a chunk while they fit under {@code maxValues}, which is the rule the writer
     * follows. The last block holds the remainder, so it can join a chunk a full one would have started.
     */
    private static int expectedChunks(long values, int blockSize, int maxValues) {
        int chunks = 0;
        int inChunk = 0;
        for (long first = 0; first < values; first += blockSize) {
            final int inBlock = (int) Math.min(blockSize, values - first);
            if (inChunk > 0 && inChunk + inBlock > maxValues) {
                chunks++;
                inChunk = 0;
            }
            inChunk += inBlock;
        }
        return inChunk > 0 ? chunks + 1 : chunks;
    }

    /**
     * A chunk is cut wherever the byte bound falls, so a column takes exactly as many chunks as the bound
     * divides its bytes into, whatever the block size is.
     */
    public void testAColumnIsCutIntoChunksOfTheByteBound() throws IOException {
        final BytesRef[][] docSlots = mixedDocSlots(400);
        for (int blockSize : new int[] { 128, 256 }) {
            for (int target : new int[] { 64, 512, 4096 }) {
                final int[] seen = new int[2];
                withColumn(
                    docSlots,
                    options(DictionaryPolicy.NONE, blockSize, ChunkBounds.ofBytes(target), ChunkBounds.ofBytes(LARGE_CHUNK)),
                    (metadata, reader) -> {
                        seen[0] = plainOf(metadata).values().chunks().numChunks();
                        seen[1] = Math.toIntExact(plainOf(metadata).values().chunks().uncompressedLength());
                    }
                );
                assertEquals("blockSize=" + blockSize + " target=" + target, (seen[1] + target - 1) / target, seen[0]);
            }
        }
    }

    /**
     * A value larger than a whole chunk is spread over as many as it takes rather than growing one to fit,
     * and still reads back whole — which is the read that has to put the pieces together again.
     */
    public void testAValueLargerThanAChunkReadsBack() throws IOException {
        final int target = 1024;
        for (int valueLength : new int[] { 1500, 8192, 40_000 }) {
            final BytesRef[][] docSlots = new BytesRef[40][];
            for (int doc = 0; doc < docSlots.length; doc++) {
                docSlots[doc] = doc == 17
                    ? new BytesRef[] { new BytesRef(randomAlphaOfLength(valueLength)) }
                    : new BytesRef[] { new BytesRef("ordinary-value-" + doc), null };
            }
            for (int blockSize : new int[] { 128, 256 }) {
                withColumn(
                    docSlots,
                    options(DictionaryPolicy.NONE, blockSize, ChunkBounds.ofBytes(target), ChunkBounds.ofBytes(target)),
                    (metadata, reader) -> {
                        assertThat(
                            "the oversized value is spread over several chunks",
                            plainOf(metadata).values().chunks().numChunks(),
                            greaterThan(valueLength / target)
                        );
                        assertValuesReadBack(docSlots, reader);
                    }
                );
            }
        }
    }

    public void testAChunkTargetCutsBothCompressedStreamsAndKeepsTheCapOnValues() throws IOException {
        final BytesRef[][] withEscapes = mostlyRepeatedDocSlots(4000, 600);
        final StringColumnOptions dictionary = StringColumnOptions.DEFAULT;
        assertThat(
            "escape chunks at a small target",
            escapeChunkCount(withEscapes, withTarget(dictionary, 256)),
            greaterThan(escapeChunkCount(withEscapes, withTarget(dictionary, 16 * LARGE_CHUNK)))
        );

        final BytesRef[][] plain = mixedDocSlots(4000);
        final StringColumnOptions plainOptions = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE);
        assertThat(
            "plain chunks at a small target",
            plainChunkCount(plain, withTarget(plainOptions, 256)),
            greaterThan(plainChunkCount(plain, withTarget(plainOptions, 16 * LARGE_CHUNK)))
        );

        final int values = StringColumnOptions.DEFAULT_MAX_VALUES_PER_CHUNK * 2 + 1000;
        final BytesRef[][] manySmallValues = new BytesRef[values][];
        for (int doc = 0; doc < values; doc++) {
            manySmallValues[doc] = new BytesRef[] { new BytesRef("v" + doc) };
        }
        final int[] observed = new int[2];
        withColumn(manySmallValues, withTarget(plainOptions, 16 * LARGE_CHUNK), (metadata, reader) -> {
            observed[0] = plainOf(metadata).values().chunks().numChunks();
            observed[1] = Math.toIntExact(plainOf(metadata).values().numValues());
        });
        assertEquals(
            "the cap on values cuts a column the byte target would leave whole",
            expectedChunks(observed[1], StringColumnOptions.DEFAULT_VALUES_PER_BLOCK, StringColumnOptions.DEFAULT_MAX_VALUES_PER_CHUNK),
            observed[0]
        );
        assertThat("the column is not one chunk, so only the cap can have cut it", observed[0], greaterThan(1));
    }

    // NOTE: this asserts that the level is used, not that a higher level is smaller
    public void testTheLevelReachesTheCompressedStreamsAndNotTheOrdinals() throws IOException {
        final StringColumnOptions zstd = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE);
        final BytesRef[][] prose = proseDocSlots(1500, 0);
        final long[] plain = new long[3];
        for (int i = 0; i < plain.length; i++) {
            plain[i] = columnBytes(prose, zstd.withCompressionLevel(new int[] { 1, 3, 9 }[i]));
        }
        assertPairwiseDifferent("plain column bytes at levels 1, 3 and 9", plain);

        final BytesRef[][] withEscapes = proseDocSlots(3000, 10);
        final StringColumnOptions dictionary = StringColumnOptions.DEFAULT.withPolicies(
            StringColumnOptions.DEFAULT_DICTIONARY,
            SummaryPolicy.NONE
        );
        withColumn(withEscapes, dictionary, (metadata, reader) -> assertTrue("shape escapes", dictionaryOf(metadata).hasEscapes()));
        assertNotEquals(
            "escape column bytes at levels 1 and 9",
            columnBytes(withEscapes, dictionary.withCompressionLevel(1)),
            columnBytes(withEscapes, dictionary.withCompressionLevel(9))
        );

        final BytesRef[][] noEscapes = proseDocSlots(3000, 0);
        withColumn(noEscapes, dictionary, (metadata, reader) -> {
            assertFalse("shape has no escapes", dictionaryOf(metadata).hasEscapes());
            assertEquals("shape is a dictionary", StringColumnLayout.DICTIONARY, metadata.layout());
        });
        assertEquals(
            "a dictionary column without escapes does not depend on the level",
            columnBytes(noEscapes, dictionary.withCompressionLevel(1)),
            columnBytes(noEscapes, dictionary.withCompressionLevel(9))
        );
    }

    public void testEveryLayoutReadsBackAtEveryLevelAndTarget() throws IOException {
        final BytesRef[][] plain = proseDocSlots(1200, 0);
        final BytesRef[][] dictionary = proseDocSlots(1200, 0);
        final BytesRef[][] escapes = proseDocSlots(1200, 10);
        for (int round = 0; round < 6; round++) {
            final int level = between(ChunkCodec.MIN_COMPRESSION_LEVEL, ChunkCodec.MAX_COMPRESSION_LEVEL);
            final int target = randomTargetChunkBytes();
            final StringColumnOptions base = withTarget(StringColumnOptions.DEFAULT, target).withCompressionLevel(level);
            final String config = "level=" + level + " target=" + target;

            withColumn(plain, base.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE), (metadata, reader) -> {
                plainOf(metadata);
                assertValuesReadBack(plain, reader);
            });
            withColumn(dictionary, base, (metadata, reader) -> {
                assertFalse(config, dictionaryOf(metadata).hasEscapes());
                assertValuesReadBack(dictionary, reader);
            });
            withColumn(escapes, base, (metadata, reader) -> {
                assertTrue(config, dictionaryOf(metadata).hasEscapes());
                assertValuesReadBack(escapes, reader);
            });
        }
    }

    private static StringColumnOptions withTarget(StringColumnOptions options, int targetBytes) {
        return options.withSizes(options.sizes().withChunkTargetBytes(targetBytes));
    }

    private int plainChunkCount(BytesRef[][] docSlots, StringColumnOptions options) throws IOException {
        final int[] chunks = new int[1];
        withColumn(docSlots, options, (metadata, reader) -> chunks[0] = plainOf(metadata).values().chunks().numChunks());
        return chunks[0];
    }

    private int escapeChunkCount(BytesRef[][] docSlots, StringColumnOptions options) throws IOException {
        final int[] chunks = new int[1];
        withColumn(docSlots, options, (metadata, reader) -> {
            assertTrue("the shape has to escape something", dictionaryOf(metadata).hasEscapes());
            chunks[0] = dictionaryOf(metadata).escapes().chunks().numChunks();
        });
        return chunks[0];
    }

    private long columnBytes(BytesRef[][] docSlots, StringColumnOptions options) throws IOException {
        final long[] bytes = new long[1];
        withColumnAndSkipIndex(docSlots, options, dir -> {
            try {
                for (String file : dir.listAll()) {
                    bytes[0] += dir.fileLength(file);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return dir;
        }, (metadata, reader, skipIndex) -> {});
        assertThat("the column wrote nothing", bytes[0], greaterThan(0L));
        return bytes[0];
    }

    private static void assertPairwiseDifferent(String what, long[] values) {
        for (int i = 0; i < values.length; i++) {
            for (int j = i + 1; j < values.length; j++) {
                assertNotEquals(what + ": " + Arrays.toString(values), values[i], values[j]);
            }
        }
    }

    private BytesRef[][] proseDocSlots(int numDocs, int escapeEvery) {
        final String[] vocabulary = new String[300];
        for (int i = 0; i < vocabulary.length; i++) {
            vocabulary[i] = randomAlphaOfLengthBetween(3, 9);
        }
        final BytesRef[][] docSlots = new BytesRef[numDocs][];
        for (int doc = 0; doc < numDocs; doc++) {
            final BytesRef repeated = new BytesRef("term-" + (doc % 40));
            if (escapeEvery != 0 && doc % escapeEvery == 0) {
                final StringBuilder prose = new StringBuilder();
                for (int word = 0; word < 12; word++) {
                    prose.append(vocabulary[between(0, vocabulary.length - 1)]).append(' ');
                }
                docSlots[doc] = new BytesRef[] { repeated, new BytesRef(prose) };
            } else if (doc % 17 == 5) {
                docSlots[doc] = new BytesRef[] { new BytesRef(""), null, repeated };
            } else if (doc % 29 == 3) {
                docSlots[doc] = new BytesRef[] { null };
            } else {
                docSlots[doc] = new BytesRef[] { repeated };
            }
        }
        return docSlots;
    }

    /** Every slot of every document, read forwards and then at random so no read leans on the one before it. */
    private static void assertValuesReadBack(BytesRef[][] docSlots, StringColumnReader reader) throws IOException {
        final long[] addresses = new long[(int) numValues(docSlots)];
        final BytesRef[] expected = new BytesRef[addresses.length];
        int slot = 0;
        final ColumnIterator iterator = reader.iterator();
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            final long first = reader.firstValueAddress(iterator.rank());
            for (int i = 0; i < docSlots[doc].length; i++) {
                addresses[slot] = first + i;
                expected[slot] = docSlots[doc][i];
                assertSlot(reader, addresses[slot], expected[slot], "doc " + doc + " slot " + i);
                slot++;
            }
        }
        assertEquals("slots read", addresses.length, slot);
        for (int probe = 0; probe < 200; probe++) {
            final int at = between(0, addresses.length - 1);
            assertSlot(reader, addresses[at], expected[at], "random read of slot " + at);
        }
    }

    private static void assertSlot(StringColumnReader reader, long address, BytesRef expected, String what) throws IOException {
        if (expected == null) {
            assertTrue(what + " is null", reader.isNullSlot(address));
        } else {
            assertFalse(what + " is a value", reader.isNullSlot(address));
            assertEquals(what, expected, reader.valueAt(address));
        }
    }

    /** Documents holding one value, several values, a null among them, and nothing but a null. */
    private static BytesRef[][] mixedDocSlots(int numDocs) {
        final BytesRef[][] docSlots = new BytesRef[numDocs][];
        for (int doc = 0; doc < numDocs; doc++) {
            docSlots[doc] = switch (doc % 4) {
                case 0 -> new BytesRef[] { new BytesRef("unique-value-padded-to-fill-chunks-" + doc) };
                case 1 -> new BytesRef[] {
                    new BytesRef("first-of-doc-" + doc),
                    new BytesRef("second-of-doc-" + doc),
                    new BytesRef("third-of-doc-" + doc) };
                case 2 -> new BytesRef[] { new BytesRef("before-null-" + doc), null, new BytesRef("after-null-" + doc) };
                default -> new BytesRef[] { null };
            };
        }
        return docSlots;
    }

    /**
     * {@code distinct} terms repeated, plus values seen once that no dictionary would keep, over documents
     * holding one slot, several, and a null among them.
     */
    private static BytesRef[][] mostlyRepeatedDocSlots(int numDocs, int distinct) {
        final BytesRef[][] docSlots = new BytesRef[numDocs][];
        for (int doc = 0; doc < numDocs; doc++) {
            final BytesRef repeated = new BytesRef("dictionary-term-padded-to-carry-the-column-" + (doc % distinct));
            final BytesRef other = new BytesRef("dictionary-term-padded-to-carry-the-column-" + ((doc + 1) % distinct));
            // Longer than the small byte target, so a block of them is always past it.
            final BytesRef once = new BytesRef("escaping-value-seen-once-and-longer-than-a-small-chunk-" + doc);
            // NOTE: one value in fourteen escapes, inside the coverage the policy asks of a dictionary. A
            // column it turns down is written plain, and a plain column has no terms or escapes to cut.
            docSlots[doc] = switch (doc % 10) {
                case 0, 1, 2, 3 -> new BytesRef[] { repeated };
                case 4, 5, 6 -> new BytesRef[] { repeated, other };
                case 7, 8 -> new BytesRef[] { repeated, null };
                case 9 -> new BytesRef[] { repeated, once };
                default -> throw new AssertionError("unreachable remainder " + doc % 10);
            };
        }
        return docSlots;
    }

    private static StringColumnOptions options(DictionaryPolicy policy, int valuesPerBlock, ChunkBounds plain, ChunkBounds escapes) {
        return new StringColumnOptions(
            policy,
            StringColumnOptions.DEFAULT_SUMMARY,
            // What cuts a chunk is the same whatever compresses it, so the codec is free to vary.
            randomChunkCodec(),
            ChunkCodec.DEFAULT_COMPRESSION_LEVEL,
            new StringColumnOptions.Sizes(
                valuesPerBlock,
                plain,
                escapes,
                StringColumnOptions.DEFAULT_PACKED_ORDINAL_BLOCK_SIZE,
                StringColumnOptions.DEFAULT_COMPRESSED_ORDINAL_BLOCK_SIZE,
                StringColumnOptions.DEFAULT_ESCAPE_RANK_BLOCK_SIZE,
                StringColumnOptions.DEFAULT_SLOT_COUNTS_BLOCK_SIZE,
                Math.max(StringColumnOptions.DEFAULT_LENGTH_BLOCK_SIZE, valuesPerBlock)
            ),
            StringColumnOptions.DEFAULT_SINGLE_VALUED,
            StringColumnOptions.DEFAULT_ENABLE_SKIP_INDEX,
            StringColumnOptions.DEFAULT_ENABLE_PLAIN_SKIP_INDEX
        );
    }

    private int plainChunks(BytesRef[][] docSlots, int valuesPerBlock, ChunkBounds plain, ChunkBounds escapes) throws IOException {
        final int[] chunks = new int[1];
        withColumn(
            docSlots,
            options(DictionaryPolicy.NONE, valuesPerBlock, plain, escapes),
            (metadata, reader) -> chunks[0] = plainOf(metadata).values().chunks().numChunks()
        );
        return chunks[0];
    }

    private int termChunks(BytesRef[][] docSlots, int valuesPerBlock, ChunkBounds plain, ChunkBounds escapes) throws IOException {
        final int[] chunks = new int[1];
        withColumn(
            docSlots,
            options(StringColumnOptions.DEFAULT_DICTIONARY, valuesPerBlock, plain, escapes),
            (metadata, reader) -> chunks[0] = dictionaryOf(metadata).dictionary().chunks().numChunks()
        );
        return chunks[0];
    }

    /** Asserts the escapes were cut into the chunks {@code maxValues} calls for, over however many escaped. */
    private void assertEscapeChunks(BytesRef[][] docSlots, int valuesPerBlock, ChunkBounds escapes, int maxValues) throws IOException {
        withColumn(
            docSlots,
            options(StringColumnOptions.DEFAULT_DICTIONARY, valuesPerBlock, ChunkBounds.ofBytes(LARGE_CHUNK), escapes),
            (metadata, reader) -> {
                final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
                assertTrue("the shape has to escape something to say how the escapes were cut", dictionary.hasEscapes());
                assertEquals(
                    "escape chunks under " + escapes,
                    expectedChunks(dictionary.escapes().numValues(), valuesPerBlock, maxValues),
                    dictionary.escapes().chunks().numChunks()
                );
            }
        );
    }
}
