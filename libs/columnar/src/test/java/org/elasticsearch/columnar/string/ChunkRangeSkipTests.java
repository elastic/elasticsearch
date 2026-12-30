/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexOutput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class ChunkRangeSkipTests extends ESTestCase {

    private static final String SKIP_FILE = "skip";

    private record Column(BytesRef[] values, int[] chunkOfSlot) {}

    public void testTheLongestBoundTheWriterCutsFitsTheFormat() {
        assertTrue(ChunkRangeSkip.MAX_SHARED_BYTES + ChunkRangeSkip.BOUND_BYTES <= ChunkRangeSkip.MAX_BOUND_LENGTH);
    }

    public void testAnEntryIsExcludedOnlyWhenNoValueItOwnsCanMatch() throws IOException {
        for (int round = 0; round < 20; round++) {
            final Column column = clusteredColumn();
            try (Directory directory = newDirectory()) {
                final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
                assertEquals(ChunkRangeSkip.ID, skipper.kind());
                try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                    final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                    int excluded = 0;
                    for (int q = 0; q < 100; q++) {
                        final PlainSkipQuery query = randomQuery(column.values);
                        for (int entry = 0; entry < reader.entryCount(); entry++) {
                            if (reader.excludes(entry, query)) {
                                excluded++;
                                for (long slot = reader.firstSlot(entry); slot < reader.endSlot(entry); slot++) {
                                    assertFalse(
                                        "entry " + entry + " excluded a match of " + query,
                                        matches(column.values[(int) slot], query)
                                    );
                                }
                            }
                            assertFalse(reader.includes(entry, query));
                        }
                    }
                    assertTrue("a clustered column rules some entry out", excluded > 0);
                }
            }
        }
    }

    public void testEveryStoredBoundIsTheCutOfTheTrueSmallestAndLargestValue() throws IOException {
        for (int round = 0; round < 20; round++) {
            final Column column = clusteredColumn();
            try (Directory directory = newDirectory()) {
                final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
                try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                    final List<List<BytesRef>> chunks = valuesByChunk(column);
                    assertEquals(chunks.size(), skipper.entryCount());
                    for (int entry = 0; entry < chunks.size(); entry++) {
                        assertStoredBounds(in, skipper, entry, chunks.get(entry));
                    }
                }
            }
        }
    }

    public void testBoundsHoldValues() throws IOException {
        for (int round = 0; round < 20; round++) {
            assertBoundsHold(clusteredColumn());
        }
        final byte[] shared = new byte[ChunkRangeSkip.MAX_SHARED_BYTES + 44];
        random().nextBytes(shared);
        assertBoundsHold(descendingChunks(12, (chunk, i) -> randomValue(shared, 30 - chunk)));
    }

    public void testLongestBound() throws IOException {
        final byte[] shared = new byte[ChunkRangeSkip.MAX_SHARED_BYTES + 44];
        random().nextBytes(shared);
        final Column column = descendingChunks(12, (chunk, i) -> {
            final byte[] tail = new byte[300];
            random().nextBytes(tail);
            final byte[] value = Arrays.copyOf(shared, shared.length + 1 + tail.length);
            value[shared.length] = (byte) (200 - chunk);
            System.arraycopy(tail, 0, value, shared.length + 1, tail.length);
            return new BytesRef(value);
        });
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            assertEquals(ChunkRangeSkip.ID, skipper.kind());
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final PlainSkipQuery term = PlainSkipQuery.range(column.values[0], true, column.values[0], true);
                assertFalse(reader.excludes(0, term));
                assertTrue(reader.excludes(1, term));
            }
        }
    }

    public void testARegionPastTheEndOfTheSkipIndexIsCorrupt() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            final List<StringColumnMetadata.Plain.Skipper> bad = List.of(
                new StringColumnMetadata.Plain.Skipper(
                    skipper.kind(),
                    skipper.dataOffset() + 1,
                    skipper.entryCount(),
                    skipper.payloadLength()
                ),
                new StringColumnMetadata.Plain.Skipper(
                    skipper.kind(),
                    skipper.dataOffset(),
                    skipper.entryCount() + 1,
                    skipper.payloadLength()
                ),
                new StringColumnMetadata.Plain.Skipper(
                    skipper.kind(),
                    skipper.dataOffset(),
                    skipper.entryCount(),
                    skipper.payloadLength() + 1
                ),
                new StringColumnMetadata.Plain.Skipper(skipper.kind(), -1, skipper.entryCount(), skipper.payloadLength())
            );
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                for (StringColumnMetadata.Plain.Skipper region : bad) {
                    expectThrows(CorruptIndexException.class, () -> ChunkRangeSkip.INSTANCE.newReader(region, column.values.length, in));
                }
            }
        }
    }

    public void testEntriesTileTheSlotsExactly() throws IOException {
        final Column column = clusteredColumn();
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                long expected = 0;
                for (int entry = 0; entry < reader.entryCount(); entry++) {
                    assertEquals(expected, reader.firstSlot(entry));
                    assertEquals(expected, reader.firstDoc(entry));
                    expected = reader.endSlot(entry);
                    for (long slot = reader.firstSlot(entry); slot < reader.endSlot(entry); slot++) {
                        assertEquals(entry, reader.entryOf(slot));
                        assertEquals(column.chunkOfSlot[(int) reader.firstSlot(entry)], column.chunkOfSlot[(int) slot]);
                    }
                }
                assertEquals(column.values.length, expected);
            }
        }
    }

    public void testAnUpperBoundThatCannotBeRoundedUpHasNoEnd() throws IOException {
        final byte[] ones = new byte[ChunkRangeSkip.BOUND_BYTES + between(1, 40)];
        Arrays.fill(ones, (byte) 0xFF);
        final Column column = descendingChunks(
            12,
            (chunk, i) -> chunk == 0 && i == 0 ? new BytesRef(ones) : new BytesRef(format(chunk) + i)
        );
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            assertEquals(ChunkRangeSkip.ID, skipper.kind());
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final BytesRef largest = new BytesRef(ones);
                assertFalse(reader.excludes(0, PlainSkipQuery.range(largest, true, largest, true)));
                assertFalse(reader.excludes(0, PlainSkipQuery.range(largest, true, null, false)));
                assertTrue(reader.excludes(1, PlainSkipQuery.range(largest, true, null, false)));

                final PlainSkipQuery term = PlainSkipQuery.range(largest, true, largest, true);
                assertFalse(reader.excludes(0, term));
                assertTrue(reader.excludes(1, term));
                final PlainSkipQuery prefix = PlainSkipQuery.prefix(new BytesRef(new byte[] { (byte) 0xFF }));
                assertFalse(reader.excludes(0, prefix));
                assertTrue(reader.excludes(1, prefix));
            }
        }
    }

    public void testAnAscendingColumnRecordsNothing() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(11 - chunk) + "-" + i));
        try (Directory directory = newDirectory()) {
            assertNull(write(directory, column));
        }
    }

    public void testAnEntryHoldsTheBoundsOfItsTrueExtremesWhateverTheOrderOfTheColumn() throws IOException {
        for (int round = 0; round < 100; round++) {
            final Column column = columnInRandomOrder();
            try (Directory directory = newDirectory()) {
                final StringColumnMetadata.Plain.Skipper skipper = write(directory, column, false);
                try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                    final List<List<BytesRef>> chunks = valuesByChunk(column);
                    assertEquals(chunks.size(), skipper.entryCount());
                    for (int entry = 0; entry < chunks.size(); entry++) {
                        assertStoredBounds(in, skipper, entry, chunks.get(entry));
                    }
                }
            }
        }
    }

    /** Values from a small alphabet, so that neighbours repeat, rising, falling, or out of order, with some nulls. */
    private Column columnInRandomOrder() {
        final int perChunk = between(1, 25);
        final int total = between(2, 12) * perChunk;
        final BytesRef[] values = new BytesRef[total];
        for (int i = 0; i < total; i++) {
            values[i] = new BytesRef(String.valueOf((char) ('a' + between(0, 5))).repeat(between(0, 3)));
        }
        Arrays.sort(values);
        switch (between(0, 3)) {
            case 0 -> {
            }
            case 1 -> Collections.reverse(Arrays.asList(values));
            case 2 -> {
                for (int swap = 0; swap < Math.max(1, total / 10); swap++) {
                    Collections.swap(Arrays.asList(values), between(0, total - 1), between(0, total - 1));
                }
            }
            case 3 -> Collections.shuffle(Arrays.asList(values), random());
            default -> throw new AssertionError();
        }
        final int[] chunkOfSlot = new int[total];
        for (int i = 0; i < total; i++) {
            chunkOfSlot[i] = i / perChunk;
            if (rarely()) {
                values[i] = null;
            }
        }
        return new Column(values, chunkOfSlot);
    }

    public void testAnAscendingColumnThatASearchCannotBisectKeepsItsBounds() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(11 - chunk) + "-" + i));
        try (Directory directory = newDirectory()) {
            assertNull("a search bisects it", write(directory, column, true));
        }
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column, false);
            assertEquals(ChunkRangeSkip.ID, skipper.kind());
            assertEquals(12, skipper.entryCount());
        }
    }

    public void testAColumnWhoseChunksAllCoverTheSameValuesStillRecordsItsBounds() throws IOException {
        final int chunks = between(1, 40);
        final Column column = descendingChunks(chunks, (chunk, i) -> new BytesRef(i % 2 == 0 ? "z" : "a"));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            assertEquals(ChunkRangeSkip.ID, skipper.kind());
            assertEquals(chunks, skipper.entryCount());
        }
    }

    public void testARepeatThatStartsAChunkBelongsToTheBoundsOfThatChunk() throws IOException {
        final BytesRef repeated = new BytesRef("00-repeated");
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        column.values[3] = repeated;
        for (int slot = 4; slot < 8; slot++) {
            column.values[slot] = repeated;
        }
        try (Directory directory = newDirectory()) {
            final ChunkRangeWriter writer = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", column.values.length);
            for (int slot = 0; slot < column.values.length; slot++) {
                if (slot >= 4 && slot < 8) {
                    writer.addRepeat(slot, slot, column.chunkOfSlot[slot], repeated);
                } else {
                    writer.add(slot, slot, column.chunkOfSlot[slot], column.values[slot], false);
                }
            }
            final StringColumnMetadata.Plain.Skipper skipper;
            try (IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
                skipper = writer.finish(out, true);
            }
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                assertFalse(reader.excludes(1, PlainSkipQuery.range(repeated, true, repeated, true)));
                assertTrue(reader.excludes(2, PlainSkipQuery.range(repeated, true, repeated, true)));
            }
        }
    }

    public void testAChunkOfNullsIsExcludedAndTheEmptyStringIsAValue() throws IOException {
        final BytesRef empty = new BytesRef("");
        final Column column = descendingChunks(12, (chunk, i) -> chunk == 1 ? null : new BytesRef(format(chunk) + i));
        column.values[8] = empty;
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final PlainSkipQuery everything = PlainSkipQuery.range(null, false, null, false);
                assertFalse(reader.excludes(0, everything));
                assertTrue(reader.excludes(1, everything));
                assertFalse(reader.excludes(2, PlainSkipQuery.range(empty, true, empty, true)));
                assertTrue(reader.excludes(0, PlainSkipQuery.range(empty, true, empty, true)));
            }
        }
    }

    public void testATermOrAnyOfQueryIsNeverRuledOutByTheBounds() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        final BytesRef outside = new BytesRef(format(99) + 0);
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                assertTrue(reader.excludes(0, PlainSkipQuery.range(outside, true, outside, true)));
                for (PlainSkipQuery query : List.of(PlainSkipQuery.term(outside), PlainSkipQuery.anyOf(List.of(outside)))) {
                    assertFalse(reader.mayExclude(query));
                    for (int entry = 0; entry < reader.entryCount(); entry++) {
                        assertFalse(reader.excludes(entry, query));
                    }
                }
            }
        }
    }

    public void testADamagedEntryIsReportedAsCorrupt() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            final byte[] file;
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                file = new byte[(int) in.length()];
                in.readBytes(file, 0, file.length);
            }
            final int field = randomFrom(
                ChunkRangeSkip.FLAGS_FIELD,
                ChunkRangeSkip.SHARED_LENGTH_FIELD,
                ChunkRangeSkip.LOWER_LENGTH_FIELD,
                ChunkRangeSkip.UPPER_LENGTH_FIELD,
                ChunkRangeSkip.OFFSET_FIELD
            );
            file[(int) skipper.dataOffset() + field] = (byte) 0x7F;
            try (IndexOutput out = directory.createOutput("damaged", IOContext.DEFAULT)) {
                out.writeBytes(file, file.length);
            }
            try (IndexInput in = directory.openInput("damaged", IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final BytesRef term = new BytesRef("m");
                expectThrows(CorruptIndexException.class, () -> reader.excludes(0, PlainSkipQuery.range(term, true, term, true)));
            }
        }
    }

    public void testANegativeLengthOrOffsetIsReportedAsCorrupt() throws IOException {
        final BytesRef term = new BytesRef("m");
        final int[][] fields = {
            { ChunkRangeSkip.SHARED_LENGTH_FIELD, Short.BYTES },
            { ChunkRangeSkip.LOWER_LENGTH_FIELD, Short.BYTES },
            { ChunkRangeSkip.UPPER_LENGTH_FIELD, Short.BYTES },
            { ChunkRangeSkip.OFFSET_FIELD, Long.BYTES } };
        for (int[] field : fields) {
            assertDamageIsCorrupt(
                0,
                field[0],
                field[1],
                (byte) 0xFF,
                reader -> reader.excludes(0, PlainSkipQuery.range(term, true, term, true))
            );
        }
    }

    public void testASlotOutsideTheColumnIsReportedAsCorrupt() throws IOException {
        assertDamageIsCorrupt(1, 0, Long.BYTES, (byte) 0xFF, reader -> reader.endSlot(0));
        assertDamageIsCorrupt(1, 0, Long.BYTES, (byte) 0x7F, reader -> reader.endSlot(0));
    }

    private void assertDamageIsCorrupt(int entry, int field, int length, byte fill, CheckedConsumer<PlainSkipKind.Reader, IOException> use)
        throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            final byte[] file;
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                file = new byte[(int) in.length()];
                in.readBytes(file, 0, file.length);
            }
            final int at = (int) skipper.dataOffset() + entry * ChunkRangeSkip.ENTRY_BYTES + field;
            Arrays.fill(file, at, at + length, fill);
            try (IndexOutput out = directory.createOutput("damaged", IOContext.DEFAULT)) {
                out.writeBytes(file, file.length);
            }
            try (IndexInput in = directory.openInput("damaged", IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                expectThrows(CorruptIndexException.class, () -> use.accept(reader));
            }
        }
    }

    public void testAFirstEntryThatDoesNotStartAtTheFirstSlotIsReportedAsCorrupt() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            final byte[] file;
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                file = new byte[(int) in.length()];
                in.readBytes(file, 0, file.length);
            }
            file[(int) skipper.dataOffset()] = 1;
            try (IndexOutput out = directory.createOutput("damaged", IOContext.DEFAULT)) {
                out.writeBytes(file, file.length);
            }
            try (IndexInput in = directory.openInput("damaged", IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                expectThrows(CorruptIndexException.class, () -> reader.firstSlot(0));
            }
        }
    }

    public void testPastItsLimitTheHeapOfTheWriterDoesNotGrowWithTheNumberOfChunks() throws IOException {
        try (Directory directory = newDirectory()) {
            final long many = heapOfWriterAfter(directory, 100_000);
            final long manyMore = heapOfWriterAfter(directory, 300_000);
            assertThat("heap after 100,000 chunks " + many + " and after 300,000 " + manyMore, manyMore - many, lessThan(64L * 1024));
        }
    }

    public void testASmallColumnCreatesNoFileAndALargeOneStagesItsEntries() throws IOException {
        try (Directory directory = newDirectory()) {
            final ChunkRangeWriter small = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", 100);
            for (int chunk = 0; chunk < 100; chunk++) {
                small.add(chunk, chunk, chunk, new BytesRef(padded(100 - chunk)), false);
            }
            assertEquals("a small column stays in memory", 0, files(directory).size());
            small.close();

            final int chunks = 60_000;
            final ChunkRangeWriter large = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", chunks);
            for (int chunk = 0; chunk < chunks; chunk++) {
                large.add(chunk, chunk, chunk, new BytesRef(padded(chunks - chunk)), false);
            }
            assertEquals("a large column is staged in a directory file and a payload file", 2, files(directory).size());
            final StringColumnMetadata.Plain.Skipper skipper;
            try (IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
                skipper = large.finish(out, true);
            }
            assertEquals(Set.of(SKIP_FILE), files(directory));
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, chunks, in);
                assertEquals(chunks, reader.entryCount());
                final int entry = between(0, chunks - 1);
                final BytesRef value = new BytesRef(padded(chunks - entry));
                final PlainSkipQuery query = PlainSkipQuery.range(value, true, value, true);
                assertFalse(reader.excludes(entry, query));
                assertTrue(reader.excludes((entry + 1) % chunks, query));
            }
        }
    }

    public void testNoStagedFileOutlivesTheWriter() throws IOException {
        for (boolean finish : new boolean[] { false, true }) {
            for (boolean ascending : new boolean[] { false, true }) {
                try (Directory directory = newDirectory()) {
                    final int chunks = randomBoolean() ? between(2, 40) : 40_000;
                    final ChunkRangeWriter writer = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", chunks);
                    for (int chunk = 0; chunk < chunks; chunk++) {
                        final int rank = ascending ? chunk : chunks - chunk;
                        writer.add(chunk, chunk, chunk, new BytesRef(padded(rank)), false);
                    }
                    if (finish) {
                        try (IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
                            assertEquals(ascending, writer.finish(out, true) == null);
                        }
                        assertEquals(Set.of(SKIP_FILE), files(directory));
                    } else {
                        writer.close();
                        assertEquals(Set.of(), files(directory));
                    }
                }
            }
        }
    }

    public void testAFailedTemporaryOutputLeavesNoFileBehind() throws IOException {
        try (Directory directory = newDirectory()) {
            final Directory failing = new FilterDirectory(directory) {
                private int created;

                @Override
                public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException {
                    if (++created == 2) {
                        throw new IOException("injected");
                    }
                    return super.createTempOutput(prefix, suffix, context);
                }
            };
            final int chunks = 40_000;
            final ChunkRangeWriter writer = new ChunkRangeWriter(failing, IOContext.DEFAULT, "test", chunks);
            expectThrows(IOException.class, () -> {
                for (int chunk = 0; chunk < chunks; chunk++) {
                    writer.add(chunk, chunk, chunk, new BytesRef(padded(chunks - chunk)), false);
                }
            });
            writer.close();
            assertEquals(Set.of(), files(directory));
        }
    }

    public void testAFailedCopyToTheSkipIndexLeavesNoStagedFile() throws IOException {
        try (Directory directory = newDirectory()) {
            final int chunks = 40_000;
            final ChunkRangeWriter writer = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", chunks);
            for (int chunk = 0; chunk < chunks; chunk++) {
                writer.add(chunk, chunk, chunk, new BytesRef(padded(chunks - chunk)), false);
            }
            assertThat("the entries were staged", files(directory).size(), greaterThan(0));
            try (IndexOutput skipIndex = new FilterIndexOutput("failing", SKIP_FILE, directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
                @Override
                public void copyBytes(DataInput input, long numBytes) throws IOException {
                    throw new IOException("injected");
                }
            }) {
                expectThrows(IOException.class, () -> writer.finish(skipIndex, true));
            }
            assertEquals(Set.of(SKIP_FILE), files(directory));
        }
    }

    /** The files of a test directory, without the extra files that the Lucene test file system adds at random. */
    private static Set<String> files(Directory directory) throws IOException {
        final Set<String> files = new HashSet<>(Arrays.asList(directory.listAll()));
        files.removeIf(name -> name.startsWith("extra"));
        return files;
    }

    /** The heap the writer holds after it took {@code chunks} chunks of one value each, without the files it stages. */
    private long heapOfWriterAfter(Directory directory, int chunks) throws IOException {
        try (ChunkRangeWriter writer = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", chunks)) {
            for (int chunk = 0; chunk < chunks; chunk++) {
                writer.add(chunk, chunk, chunk, new BytesRef(padded(chunks - chunk)), false);
            }
            return RamUsageTester.ramUsed(writer, new RamUsageTester.Accumulator() {
                @Override
                public long accumulateObject(Object o, long shallowSize, Map<Field, Object> fieldValues, Collection<Object> queue) {
                    for (Object value : fieldValues.values()) {
                        if (value instanceof Directory == false && value instanceof IndexOutput == false) {
                            queue.add(value);
                        }
                    }
                    return shallowSize;
                }
            });
        }
    }

    public void testTheWriterRefusesSlotsOutOfOrderOrMissing() throws IOException {
        try (Directory directory = newDirectory(); IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
            final ChunkRangeWriter writer = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", 4);
            writer.add(0, 0, 3, new BytesRef("a"), false);
            expectThrows(IllegalStateException.class, () -> writer.add(2, 2, 3, new BytesRef("b"), false));
            expectThrows(IllegalStateException.class, () -> writer.add(1, 1, 2, new BytesRef("b"), false));
            expectThrows(IllegalStateException.class, () -> writer.finish(out, true));
        }
    }

    public void testAQueryThatOnlyTouchesABoundExcludesTheEntryWhenThatEndIsOpen() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + "-" + i));
        final BytesRef smallest = column.values[0];
        final BytesRef largest = column.values[3];
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                assertFalse(reader.excludes(0, PlainSkipQuery.range(largest, true, null, false)));
                assertTrue(reader.excludes(0, PlainSkipQuery.range(largest, false, null, false)));
                assertFalse(reader.excludes(0, PlainSkipQuery.range(null, false, smallest, true)));
                assertTrue(reader.excludes(0, PlainSkipQuery.range(null, false, smallest, false)));
                assertFalse(reader.excludes(0, PlainSkipQuery.prefix(new BytesRef("500"))));
                assertFalse(reader.excludes(0, PlainSkipQuery.prefix(largest)));
                assertTrue(reader.excludes(0, PlainSkipQuery.prefix(new BytesRef("500-4"))));
                assertTrue(reader.excludes(0, PlainSkipQuery.prefix(new BytesRef("499"))));
            }
        }
    }

    public void testACutUpperBoundCarriesPastTrailingOnes() throws IOException {
        final byte[] largest = new byte[ChunkRangeSkip.BOUND_BYTES + 4];
        Arrays.fill(largest, (byte) 0xFF);
        largest[0] = 'z';
        largest[1] = 0x02;
        final Column column = descendingChunks(
            12,
            (chunk, i) -> chunk > 0 ? new BytesRef(format(chunk) + i)
                : i == 0 ? new BytesRef(new byte[] { 'z', 0x01 })
                : new BytesRef(largest)
        );
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final BytesRef roundedUp = new BytesRef(new byte[] { 'z', 0x03 });
                assertFalse(reader.excludes(0, PlainSkipQuery.range(new BytesRef(largest), true, null, false)));
                assertFalse(reader.excludes(0, PlainSkipQuery.range(roundedUp, true, null, false)));
                assertTrue(reader.excludes(0, PlainSkipQuery.range(roundedUp, false, null, false)));
            }
        }
    }

    private interface Values {
        BytesRef at(int chunk, int index);
    }

    /** Chunks of four values each, one document a value. */
    private static Column descendingChunks(int chunks, Values generator) {
        final int perChunk = 4;
        final BytesRef[] values = new BytesRef[chunks * perChunk];
        final int[] chunkOfSlot = new int[values.length];
        for (int slot = 0; slot < values.length; slot++) {
            chunkOfSlot[slot] = slot / perChunk;
            values[slot] = generator.at(slot / perChunk, slot % perChunk);
        }
        return new Column(values, chunkOfSlot);
    }

    /** A value that sorts like its number. */
    private static String padded(int number) {
        return String.format(java.util.Locale.ROOT, "%08d", number);
    }

    private static String format(int chunk) {
        return String.format(java.util.Locale.ROOT, "%03d", 500 - chunk);
    }

    /** Chunks that each draw from their own group of values, in a random order of groups. */
    private Column clusteredColumn() {
        final int chunks = between(16, 40);
        final List<Integer> groups = new ArrayList<>();
        for (int group = 0; group < chunks; group++) {
            groups.add(group);
        }
        Collections.shuffle(groups, random());
        final byte[] shared = new byte[randomFrom(0, 5, 40, 250, 300)];
        random().nextBytes(shared);
        final List<BytesRef> values = new ArrayList<>();
        final List<Integer> owners = new ArrayList<>();
        for (int chunk = 0; chunk < chunks; chunk++) {
            final boolean nulls = rarely();
            for (int i = 0, count = between(1, 12); i < count; i++) {
                values.add(nulls || rarely() ? null : randomValue(shared.length > 280 ? new byte[0] : shared, groups.get(chunk)));
                owners.add(chunk);
            }
        }
        return new Column(values.toArray(BytesRef[]::new), owners.stream().mapToInt(Integer::intValue).toArray());
    }

    private BytesRef randomValue(byte[] shared, int group) {
        final byte[] tail = new byte[between(0, 60)];
        random().nextBytes(tail);
        if (tail.length > 2 && rarely()) {
            Arrays.fill(tail, 1, tail.length, (byte) 0xFF);
        }
        final byte[] value = Arrays.copyOf(shared, shared.length + 1 + tail.length);
        value[shared.length] = (byte) (group * 6);
        System.arraycopy(tail, 0, value, shared.length + 1, tail.length);
        return new BytesRef(value);
    }

    private StringColumnMetadata.Plain.Skipper write(Directory directory, Column column) throws IOException {
        return write(directory, column, true);
    }

    private StringColumnMetadata.Plain.Skipper write(Directory directory, Column column, boolean searchBisects) throws IOException {
        final ChunkRangeWriter writer = new ChunkRangeWriter(directory, IOContext.DEFAULT, "test", column.values.length);
        BytesRef previous = null;
        for (int slot = 0; slot < column.values.length; slot++) {
            final BytesRef value = column.values[slot];
            final boolean repeat = value != null && value.equals(previous);
            writer.add(slot, slot, column.chunkOfSlot[slot], value == null ? null : PlainSkipTestValues.maybeOffset(value), repeat);
            previous = value;
        }
        try (IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
            return writer.finish(out, searchBisects);
        }
    }

    private static List<List<BytesRef>> valuesByChunk(Column column) {
        final List<List<BytesRef>> chunks = new ArrayList<>();
        for (int slot = 0; slot < column.values.length; slot++) {
            if (slot == 0 || column.chunkOfSlot[slot] != column.chunkOfSlot[slot - 1]) {
                chunks.add(new ArrayList<>());
            }
            if (column.values[slot] != null) {
                chunks.get(chunks.size() - 1).add(column.values[slot]);
            }
        }
        return chunks;
    }

    private record Stored(byte flags, byte[] lower, byte[] upper) {}

    /** Reads an entry the way the format documents it, without the reader. */
    private static Stored readStored(IndexInput in, StringColumnMetadata.Plain.Skipper skipper, int entry) throws IOException {
        final long at = skipper.dataOffset() + (long) entry * ChunkRangeSkip.ENTRY_BYTES;
        in.seek(at + ChunkRangeSkip.FLAGS_FIELD);
        final byte flags = in.readByte();
        if (flags == ChunkRangeSkip.NO_VALUES) {
            return new Stored(flags, null, null);
        }
        final int shared = in.readShort();
        final int lowerRest = in.readShort();
        final int upperRest = in.readShort();
        final long offset = in.readLong();
        in.seek(skipper.dataOffset() + (long) skipper.entryCount() * ChunkRangeSkip.ENTRY_BYTES + offset);
        final byte[] payload = new byte[shared + lowerRest + upperRest];
        in.readBytes(payload, 0, payload.length);
        final byte[] lower = Arrays.copyOf(payload, shared + lowerRest);
        final byte[] upper = Arrays.copyOf(payload, shared + upperRest);
        System.arraycopy(payload, shared + lowerRest, upper, shared, upperRest);
        return new Stored(flags, lower, upper);
    }

    private void assertBoundsHold(Column column) throws IOException {
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            assertEquals(ChunkRangeSkip.ID, skipper.kind());
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final List<List<BytesRef>> chunks = valuesByChunk(column);
                for (int entry = 0; entry < chunks.size(); entry++) {
                    final Stored stored = readStored(in, skipper, entry);
                    for (BytesRef value : chunks.get(entry)) {
                        final byte[] bytes = copy(value);
                        assertTrue("lower above a value of entry " + entry, Arrays.compareUnsigned(stored.lower, bytes) <= 0);
                        if (stored.flags != ChunkRangeSkip.UNBOUNDED_ABOVE) {
                            assertTrue("upper below a value of entry " + entry, Arrays.compareUnsigned(bytes, stored.upper) <= 0);
                        }
                    }
                }
            }
        }
    }

    /** Compares an entry with the values of its chunk. */
    private void assertStoredBounds(IndexInput in, StringColumnMetadata.Plain.Skipper skipper, int entry, List<BytesRef> values)
        throws IOException {
        final Stored stored = readStored(in, skipper, entry);
        final byte flags = stored.flags;
        if (values.isEmpty()) {
            assertEquals(ChunkRangeSkip.NO_VALUES, flags);
            return;
        }
        final byte[] lower = stored.lower;
        final byte[] upper = stored.upper;

        final byte[] min = copy(Collections.min(values));
        final byte[] max = copy(Collections.max(values));
        int common = 0;
        while (common < Math.min(min.length, max.length) && min[common] == max[common]) {
            common++;
        }
        final int length = Math.min(common, ChunkRangeSkip.MAX_SHARED_BYTES) + ChunkRangeSkip.BOUND_BYTES;
        assertArrayEquals(Arrays.copyOf(min, Math.min(min.length, length)), lower);
        if (max.length <= length) {
            assertEquals(0, flags);
            assertArrayEquals(max, upper);
            return;
        }
        int end = length;
        while (end > 0 && max[end - 1] == (byte) 0xFF) {
            end--;
        }
        if (end == 0) {
            assertEquals(ChunkRangeSkip.UNBOUNDED_ABOVE, flags);
            return;
        }
        final byte[] rounded = Arrays.copyOf(max, end);
        rounded[end - 1]++;
        assertEquals(0, flags);
        assertArrayEquals(rounded, upper);
    }

    private static byte[] copy(BytesRef value) {
        return Arrays.copyOfRange(value.bytes, value.offset, value.offset + value.length);
    }

    private PlainSkipQuery randomQuery(BytesRef[] values) {
        final BytesRef a = randomTerm(values);
        final BytesRef b = randomTerm(values);
        return switch (between(0, 3)) {
            case 0 -> PlainSkipQuery.range(a, true, a, true);
            case 1 -> PlainSkipQuery.prefix(new BytesRef(a.bytes, a.offset, between(0, a.length)));
            case 2 -> PlainSkipQuery.range(randomBoolean() ? null : a, randomBoolean(), randomBoolean() ? null : b, randomBoolean());
            default -> PlainSkipQuery.range(a, randomBoolean(), b, randomBoolean());
        };
    }

    private BytesRef randomTerm(BytesRef[] values) {
        final BytesRef value = values[between(0, values.length - 1)];
        if (value == null) {
            return new BytesRef(randomAlphaOfLength(between(0, 4)));
        }
        final byte[] bytes = copy(value);
        if (bytes.length > 0 && randomBoolean()) {
            bytes[between(0, bytes.length - 1)] += (byte) (randomBoolean() ? 1 : -1);
        }
        return new BytesRef(bytes, 0, randomBoolean() ? bytes.length : between(0, bytes.length));
    }

    private static boolean matches(BytesRef value, PlainSkipQuery query) {
        if (value == null) {
            return false;
        }
        if (query.prefix() != null) {
            return StringHelper.startsWith(value, query.prefix());
        }
        if (query.lower() != null) {
            final int comparison = value.compareTo(query.lower());
            if (comparison < 0 || (comparison == 0 && query.includeLower() == false)) {
                return false;
            }
        }
        if (query.upper() != null) {
            final int comparison = value.compareTo(query.upper());
            return comparison < 0 || (comparison == 0 && query.includeUpper());
        }
        return true;
    }
}
