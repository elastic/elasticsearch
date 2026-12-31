/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.substrate.BlockWindows;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.columnar.substrate.ColumnTestFiles;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The byte sequence a string column stores its values in, on its own: whatever is written reads back, at
 * every block layout and every bit width a packed length takes.
 */
public class ValueStreamTests extends ESTestCase {

    private static final String FILE = "stream";
    private static final byte[] SEGMENT_ID = new byte[16];

    /** Values short enough that a block keeps each length beside its own value. */
    public void testInlineLengths() throws IOException {
        assertRoundTrip(values(between(200, 2000), 0, 20));
    }

    /** Values of length 0 and 1, so the packed header is 1 bit per value. */
    public void testPackedOneBit() throws IOException {
        assertRoundTrip(values(between(200, 2000), 0, 1));
    }

    /** Values up to 255 bytes, so the packed header is at most 8 bits per value. */
    public void testPackedEightBits() throws IOException {
        assertRoundTrip(values(between(200, 1500), 40, 255));
    }

    /** Values up to 4095 bytes, so the packed header is at most 12 bits per value. */
    public void testPackedTwelveBits() throws IOException {
        assertRoundTrip(values(between(100, 600), 300, 4000));
    }

    /** Values whose length needs 17 bits, past what two bytes could hold. */
    public void testPackedSeventeenBits() throws IOException {
        assertRoundTrip(values(between(4, 20), 66_000, 66_500));
    }

    /**
     * Values all of one short length. The lengths pack to a single width whatever the mean is, so these
     * blocks take the packed layout that a mean this short would otherwise have kept inline.
     */
    public void testUniformShortLengths() throws IOException {
        final int length = between(1, 31);
        assertRoundTrip(values(between(200, 2000), length, length));
    }

    /**
     * One short length but for the occasional longer value, so whether a block is of a single length —
     * and with it which layout the block takes — differs from one block to the next.
     */
    public void testMostlyUniformShortLengths() throws IOException {
        final List<BytesRef> values = new ArrayList<>();
        for (int i = 0, count = between(500, 3000); i < count; i++) {
            values.add(new BytesRef(randomAlphaOfLength(rarely() ? between(40, 90) : 16)));
        }
        assertRoundTrip(values);
    }

    /** A column that mixes them, so the layout differs from one block to the next. */
    public void testLayoutVariesBetweenBlocks() throws IOException {
        final List<BytesRef> values = new ArrayList<>();
        for (int i = 0, count = between(500, 3000); i < count; i++) {
            values.add(new BytesRef(randomAlphaOfLengthBetween(1, randomBoolean() ? 8 : 400)));
        }
        assertRoundTrip(values);
    }

    /** Nothing written at all. */
    public void testEmptyStream() throws IOException {
        assertRoundTrip(List.of());
    }

    /** Every value empty, so the stream holds no bytes and every read is a read of nothing. */
    public void testAllValuesEmpty() throws IOException {
        final List<BytesRef> values = new ArrayList<>();
        for (int i = 0, count = between(1, 500); i < count; i++) {
            values.add(new BytesRef(""));
        }
        assertRoundTrip(values);
    }

    /** Empty values among others, where a length of zero has to be told apart from the value beside it. */
    public void testEmptyValuesAmongOthers() throws IOException {
        final List<BytesRef> values = new ArrayList<>();
        for (int i = 0, count = between(200, 2000); i < count; i++) {
            values.add(randomBoolean() ? new BytesRef("") : new BytesRef(randomAlphaOfLengthBetween(1, 50)));
        }
        assertRoundTrip(values);
    }

    /** A value larger than the bytes a chunk holds, which a chunk has to grow past rather than split. */
    public void testValueLargerThanAChunk() throws IOException {
        final List<BytesRef> values = values(between(4, 30), 600, 1200);
        assertRoundTrip(values, randomFrom(8, 32, 128), randomChunkCodec(), 256);
    }

    public void testRunsBlockBufferIsKeptWhileBlocksAreLargeThenReleased() throws IOException {
        assertBlockBufferFollowsTheBlocks(true);
    }

    public void testPackedBlockBufferIsKeptWhileBlocksAreLargeThenReleased() throws IOException {
        assertBlockBufferFollowsTheBlocks(false);
    }

    private void assertBlockBufferFollowsTheBlocks(boolean runs) throws IOException {
        final int perBlock = 8;
        final long bound = ValueStream.RETAINED_BLOCK_BYTES;
        final List<BytesRef> first = outlierBlock(perBlock, runs);
        final List<BytesRef> second = outlierBlock(perBlock, runs);
        final List<BytesRef> small = values(perBlock, 1, 20);
        final List<BytesRef> all = new ArrayList<>(first);
        all.addAll(second);
        all.addAll(small);

        try (Directory dir = newDirectory()) {
            final ValueStream.Metadata metadata;
            try (ColumnTestFiles.Outputs out = ColumnTestFiles.create(dir, FILE, SEGMENT_ID)) {
                final ValueStream.Writer writer = new ValueStream.Writer(
                    randomChunkCodec(),
                    ChunkBounds.ofBytes(64 * 1024),
                    BlockWindows.NONE,
                    perBlock,
                    out.outputs()
                );
                for (BytesRef value : first.subList(0, perBlock - 1)) {
                    writer.add(value);
                }
                assertThat("the block is buffered whole", writer.retainedBytes(), greaterThan(bound));
                writer.add(first.get(perBlock - 1));
                assertThat("kept for the next block, which may be as large", writer.retainedBytes(), greaterThan(bound));
                for (BytesRef value : second) {
                    writer.add(value);
                }
                assertThat("kept while blocks stay large", writer.retainedBytes(), greaterThan(bound));
                for (BytesRef value : small) {
                    writer.add(value);
                }
                assertThat("let go after a small block", writer.retainedBytes(), lessThanOrEqualTo(bound));
                metadata = writer.finish();
            }
            assertReadsBack(dir, metadata, all);
        }
    }

    public void testRunsBlocksAcrossWindowStarts() throws IOException {
        final BlockWindows windows = BlockWindows.of(randomFrom(4, 16, 64));
        final List<BytesRef> values = new ArrayList<>();
        while (values.size() < 2000) {
            final BytesRef value = new BytesRef(randomAlphaOfLengthBetween(0, 40));
            for (int r = between(1, 100); r > 0; r--) {
                values.add(value);
            }
        }
        try (Directory dir = newDirectory()) {
            final ValueStream.Metadata metadata;
            try (ColumnTestFiles.Outputs out = ColumnTestFiles.create(dir, FILE, SEGMENT_ID)) {
                final ValueStream.Writer writer = new ValueStream.Writer(
                    randomChunkCodec(),
                    ChunkBounds.ofBytes(randomFrom(64, 512)),
                    windows,
                    randomFrom(8, 32),
                    out.outputs()
                );
                for (int doc = 0; doc < values.size(); doc++) {
                    writer.startDoc(doc);
                    writer.add(values.get(doc));
                }
                metadata = writer.finish();
            }
            assertReadsBack(dir, metadata, values);
        }
    }

    /** Values that fill a block with outsized values: two runs of equal ones when {@code runs}, otherwise all distinct. */
    private static List<BytesRef> outlierBlock(int perBlock, boolean runs) {
        final int valuesPerRun = runs ? perBlock / 2 : 1;
        final List<BytesRef> block = new ArrayList<>();
        for (int i = 0; i < perBlock; i += valuesPerRun) {
            final BytesRef value = new BytesRef(Character.toString((char) ('a' + i)).repeat(between(300_000, 400_000)));
            for (int r = 0; r < valuesPerRun; r++) {
                block.add(value);
            }
        }
        return block;
    }

    private static void assertReadsBack(Directory dir, ValueStream.Metadata metadata, List<BytesRef> expected) throws IOException {
        try (ColumnTestFiles.Inputs in = ColumnTestFiles.open(dir, FILE, SEGMENT_ID)) {
            final ValueStream.Reader reader = metadata.open(in.inputs());
            final BytesRef read = new BytesRef();
            for (int i = 0; i < expected.size(); i++) {
                reader.get(i, read);
                assertEquals("at " + i, expected.get(i), read);
            }
        }
    }

    private static List<BytesRef> values(int count, int minLength, int maxLength) {
        final List<BytesRef> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            values.add(new BytesRef(minLength == 0 && maxLength == 0 ? "" : randomAlphaOfLengthBetween(Math.max(minLength, 1), maxLength)));
        }
        return values;
    }

    private static ChunkCodec randomChunkCodec() {
        return randomFrom(ChunkCodec.IDENTITY, ChunkCodec.ZSTD);
    }

    private void assertRoundTrip(List<BytesRef> values) throws IOException {
        assertRoundTrip(values, randomFrom(8, 32, 128, 512), randomChunkCodec(), randomFrom(64, 512, 4096, 64 * 1024));
    }

    /** Writes the values, reads every one back in order, backwards, and at random. */
    private void assertRoundTrip(List<BytesRef> values, int valuesPerBlock, ChunkCodec codec, int targetChunkBytes) throws IOException {
        assertRoundTrip(values, valuesPerBlock, codec, targetChunkBytes, false);
    }

    private void assertRoundTrip(List<BytesRef> values, int valuesPerBlock, ChunkCodec codec, int targetChunkBytes, boolean frontCoded)
        throws IOException {
        final String label = "codec=" + codec + " perBlock=" + valuesPerBlock + " chunk=" + targetChunkBytes + " n=" + values.size();
        try (Directory dir = newDirectory()) {
            final ValueStream.Metadata metadata;
            try (ColumnTestFiles.Outputs out = ColumnTestFiles.create(dir, FILE, SEGMENT_ID)) {
                final ValueStream.Writer writer = new ValueStream.Writer(
                    codec,
                    ChunkBounds.ofBytes(targetChunkBytes),
                    BlockWindows.NONE,
                    valuesPerBlock,
                    out.outputs(),
                    frontCoded
                );
                for (BytesRef value : values) {
                    writer.add(value);
                }
                metadata = writer.finish();

            }
            assertEquals(label + " numValues", values.size(), metadata.numValues());
            long valueBytes = 0;
            for (BytesRef value : values) {
                valueBytes += value.length;
            }
            assertEquals(label + " valueBytes", valueBytes, metadata.valueBytes());

            try (ColumnTestFiles.Inputs in = ColumnTestFiles.open(dir, FILE, SEGMENT_ID)) {
                final ValueStream.Reader reader = metadata.open(in.inputs());
                final BytesRef read = new BytesRef();

                for (int i = 0; i < values.size(); i++) {
                    reader.get(i, read);
                    assertEquals(label + " in order at " + i, values.get(i), read);
                }
                // Backwards, so every read re-enters a block the reader has already left.
                for (int i = values.size() - 1; i >= 0; i--) {
                    reader.get(i, read);
                    assertEquals(label + " backwards at " + i, values.get(i), read);
                }
                for (int probe = 0; probe < Math.min(200, values.size()); probe++) {
                    final int i = between(0, values.size() - 1);
                    reader.get(i, read);
                    assertEquals(label + " random at " + i, values.get(i), read);
                }
            }
        }
    }

    public void testFrontCodedSortedValues() throws IOException {
        final int size = between(1, 3000);
        final List<BytesRef> values = new ArrayList<>(size);
        final String prefix = randomAlphaOfLengthBetween(0, 12);
        for (int i = 0; i < size; i++) {
            values.add(new BytesRef(prefix + randomAlphaOfLengthBetween(0, 20)));
        }
        values.sort(BytesRef::compareTo);
        assertRoundTrip(values, randomFrom(1, 2, 16, 64), randomChunkCodec(), randomFrom(64, 512, 4096, 64 * 1024), true);
    }

    public void testFrontCodedValuesOfOneLength() throws IOException {
        final int size = between(1, 3000);
        final int length = between(0, 24);
        final String prefix = randomAlphaOfLength(randomBoolean() ? 0 : length / 2);
        final List<BytesRef> values = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            values.add(new BytesRef(prefix + randomAlphaOfLength(length - prefix.length())));
        }
        values.sort(BytesRef::compareTo);
        assertRoundTrip(values, randomFrom(1, 2, 16, 64), randomChunkCodec(), randomFrom(64, 512, 4096, 64 * 1024), true);
    }

    public void testFrontCodedValuesOfOneLengthWithLongSharedPrefixes() throws IOException {
        final int size = between(1, 3000);
        final String prefix = randomAlphaOfLength(between(16, 30));
        final List<BytesRef> values = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            values.add(new BytesRef(prefix + randomAlphaOfLength(2)));
        }
        values.sort(BytesRef::compareTo);
        assertRoundTrip(values, randomFrom(2, 16, 64), randomChunkCodec(), randomFrom(64, 4096), true);
    }

    public void testFrontCodedValuesThatStepFromOneToTheNext() throws IOException {
        final int length = between(1, 20);
        final int size = between(1, 3000);
        final byte[] prefix = randomByteArrayOfLength(length);
        long counter = randomLongBetween(0, 1L << 20);
        final List<BytesRef> values = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            values.add(counterValue(prefix, counter));
            counter += randomFrom(1L, 1L, 1L, 1L, 2L, 257L, 65281L, randomLongBetween(1, 1L << 30));
        }
        values.sort(BytesRef::compareTo);
        assertRoundTrip(values, randomFrom(1, 2, 16, 64), randomChunkCodec(), randomFrom(64, 4096), true);
    }

    public void testFrontCodedStepsThatCarryOutOfTheirBytes() throws IOException {
        final int length = between(8, 20);
        final int size = between(2, 3000);
        final byte[] prefix = randomByteArrayOfLength(length);
        // Counters that run across the boundary of the seven bytes a step is added to, and across smaller ones.
        long counter = randomFrom(1L << 56, 1L << 48, 1L << 32, 1L << 8) - between(1, size);
        final List<BytesRef> values = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            values.add(counterValue(prefix, counter++));
        }
        values.sort(BytesRef::compareTo);
        assertRoundTrip(values, randomFrom(2, 16, 64), randomChunkCodec(), randomFrom(64, 4096), true);
    }

    private static BytesRef counterValue(byte[] prefix, long counter) {
        final byte[] bytes = prefix.clone();
        for (int b = 0; b < Math.min(8, bytes.length); b++) {
            bytes[bytes.length - 1 - b] = (byte) (counter >>> (8 * b));
        }
        return new BytesRef(bytes);
    }

    public void testFrontCodedBinaryValuesWithRepeatsAndEmptyOnes() throws IOException {
        final int size = between(1, 500);
        final List<BytesRef> values = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            final byte[] bytes = new byte[between(0, 6)];
            for (int b = 0; b < bytes.length; b++) {
                bytes[b] = randomFrom((byte) 0, (byte) 1, (byte) 255);
            }
            values.add(new BytesRef(bytes));
        }
        values.sort(BytesRef::compareTo);
        assertRoundTrip(values, randomFrom(1, 4, 16), randomChunkCodec(), randomFrom(64, 4096), true);
    }

    /** Every value a block's first byte may take; anything else is a corrupt index. */
    public void testUnknownLayoutMarkersAreNotAccepted() {
        for (ValueStream.BlockLayout layout : ValueStream.BlockLayout.values()) {
            assertSame("id " + layout.id + " round-trips to " + layout, layout, ValueStream.BlockLayout.fromId(layout.id));
        }
        for (byte marker : new byte[] { 4, 5, 6, 42, -1, Byte.MIN_VALUE, Byte.MAX_VALUE }) {
            assertNull("marker " + marker + " names no known layout", ValueStream.BlockLayout.fromId(marker));
        }
    }
}
