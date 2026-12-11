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
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NavigableSet;
import java.util.TreeSet;

public class ChunkRangeSkipTests extends ESTestCase {

    private static final String SKIP_FILE = "skip";

    private record Column(BytesRef[] values, int[] chunkOfSlot) {}

    private int boundBytes;

    @Before
    public void chooseBoundBytes() {
        boundBytes = randomBoolean()
            ? AdaptivePlainSkip.DEFAULT_BOUND_BYTES
            : between(AdaptivePlainSkip.MIN_BOUND_BYTES, AdaptivePlainSkip.MAX_BOUND_BYTES);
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

    public void testValuesThatStartWithTheSameLongTextAreStillToldApart() throws IOException {
        final String shared = "p".repeat(between(boundBytes + 1, boundBytes + 200));
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(shared + format(chunk) + "-" + i));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            assertEquals(ChunkRangeSkip.ID, skipper.kind());
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final int wanted = between(0, 11);
                final BytesRef term = column.values[wanted * 4];
                final PlainSkipQuery query = PlainSkipQuery.range(term, true, term, true);
                assertEquals(wanted, reader.nextCandidate(0, query));
                assertEquals(reader.entryCount(), reader.nextCandidate(wanted + 1, query));
            }
        }
    }

    public void testValuesThatDifferOnlyPastTheLongestCutAreRejected() throws IOException {
        final String shared = "p".repeat(ChunkRangeSkip.MAX_BOUND_LENGTH + between(1, 100));
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(shared + format(chunk) + "-" + i));
        try (Directory directory = newDirectory()) {
            assertEquals(StringColumnMetadata.Plain.Skipper.REJECTION, write(directory, column));
        }
    }

    public void testAnUpperBoundThatCannotBeRoundedUpHasNoEnd() throws IOException {
        final byte[] ones = new byte[boundBytes + between(1, 40)];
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
            }
        }
    }

    public void testAnAscendingColumnRecordsNothing() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(11 - chunk) + "-" + i));
        try (Directory directory = newDirectory()) {
            assertNull(write(directory, column));
        }
    }

    public void testADescendingColumnWritesARegion() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + "-" + (9 - i)));
        try (Directory directory = newDirectory()) {
            assertEquals(ChunkRangeSkip.ID, write(directory, column).kind());
        }
    }

    public void testAColumnWhoseChunksAllCoverTheSameValuesRecordsARejection() throws IOException {
        final int chunks = between(SkipEligibility.DEFAULT.minEntriesToReject(), 40);
        final Column column = descendingChunks(chunks, (chunk, i) -> new BytesRef(i % 2 == 0 ? "z" : "a"));
        try (Directory directory = newDirectory()) {
            assertEquals(StringColumnMetadata.Plain.Skipper.REJECTION, write(directory, column));
            assertEquals(0, directory.fileLength(SKIP_FILE));
        }
    }

    public void testAColumnWithTooFewChunksToJudgeRecordsNothing() throws IOException {
        final int chunks = between(1, SkipEligibility.DEFAULT.minEntriesToReject() - 1);
        final Column column = descendingChunks(chunks, (chunk, i) -> new BytesRef(i % 2 == 0 ? "z" : "a"));
        try (Directory directory = newDirectory()) {
            assertNull(write(directory, column));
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
            final ChunkRangeWriter writer = new ChunkRangeWriter(
                column.values.length,
                StringColumnOptions.DEFAULT.withAdaptivePlainSkip(AdaptivePlainSkip.DEFAULT.withBoundBytes(boundBytes))
            );
            for (int slot = 0; slot < column.values.length; slot++) {
                if (slot >= 4 && slot < 8) {
                    writer.addRepeat(slot, slot, column.chunkOfSlot[slot], repeated);
                } else {
                    writer.add(slot, slot, column.chunkOfSlot[slot], column.values[slot], false);
                }
            }
            final StringColumnMetadata.Plain.Skipper skipper;
            try (IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
                skipper = writer.finish(out);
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

    public void testTheWriterRefusesSlotsOutOfOrderOrMissing() throws IOException {
        final ChunkRangeWriter writer = new ChunkRangeWriter(4, StringColumnOptions.DEFAULT);
        writer.add(0, 0, 3, new BytesRef("a"), false);
        expectThrows(IllegalStateException.class, () -> writer.add(2, 2, 3, new BytesRef("b"), false));
        expectThrows(IllegalStateException.class, () -> writer.add(1, 1, 2, new BytesRef("b"), false));
        try (Directory directory = newDirectory(); IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
            expectThrows(IllegalStateException.class, () -> writer.finish(out));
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
        boundBytes = between(2, 16);
        final byte[] largest = new byte[boundBytes + 4];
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

    public void testSortedBatchesAreNotMistakenForClusteredValues() throws IOException {
        final List<BytesRef> values = new ArrayList<>();
        final List<Integer> owners = new ArrayList<>();
        for (int chunk = 0; chunk < 40; chunk++) {
            final int length = between(16, 200);
            BytesRef previous = null;
            for (int i = 0; i < length; i++) {
                final String ascending = String.format(java.util.Locale.ROOT, "%07d", (long) i * 1_000_000 / length + between(0, 100));
                final BytesRef value = previous != null && rarely() ? previous : new BytesRef(ascending + "x".repeat(between(0, 20)));
                values.add(rarely() ? null : value);
                owners.add(chunk);
                previous = value;
            }
        }
        final Column column = new Column(values.toArray(BytesRef[]::new), owners.stream().mapToInt(Integer::intValue).toArray());
        try (Directory directory = newDirectory()) {
            assertEquals(StringColumnMetadata.Plain.Skipper.REJECTION, write(directory, column));
        }
    }

    public void testARepeatedValueIsDrawnAsOftenAsItOccurs() throws IOException {
        final int length = 200;
        final BytesRef common = new BytesRef("m");
        final BytesRef[] values = new BytesRef[40 * length];
        final int[] chunkOfSlot = new int[values.length];
        for (int slot = 0; slot < values.length; slot++) {
            chunkOfSlot[slot] = slot / length;
            values[slot] = slot % length == 0 ? new BytesRef("a" + format(slot / length)) : common;
        }
        try (Directory directory = newDirectory()) {
            assertEquals(StringColumnMetadata.Plain.Skipper.REJECTION, write(directory, new Column(values, chunkOfSlot)));
        }
    }

    public void testSkippingIsWorthItOnlyWhenSomeEntryIsRuledOut() throws IOException {
        final Column column = descendingChunks(12, (chunk, i) -> new BytesRef(format(chunk) + i));
        try (Directory directory = newDirectory()) {
            final StringColumnMetadata.Plain.Skipper skipper = write(directory, column);
            try (IndexInput in = directory.openInput(SKIP_FILE, IOContext.DEFAULT)) {
                final PlainSkipKind.Reader reader = ChunkRangeSkip.INSTANCE.newReader(skipper, column.values.length, in);
                final BytesRef term = column.values[between(0, column.values.length - 1)];
                assertTrue(SkipUsage.isWorthIt(reader, PlainSkipQuery.range(term, true, term, true)));
                assertFalse(SkipUsage.isWorthIt(reader, PlainSkipQuery.range(null, false, null, false)));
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
        final ChunkRangeWriter writer = new ChunkRangeWriter(
            column.values.length,
            StringColumnOptions.DEFAULT.withAdaptivePlainSkip(AdaptivePlainSkip.DEFAULT.withBoundBytes(boundBytes))
        );
        BytesRef previous = null;
        for (int slot = 0; slot < column.values.length; slot++) {
            final BytesRef value = column.values[slot];
            final boolean repeat = value != null && value.equals(previous);
            writer.add(slot, slot, column.chunkOfSlot[slot], value == null ? null : PlainSkipTestValues.maybeOffset(value), repeat);
            previous = value;
        }
        try (IndexOutput out = directory.createOutput(SKIP_FILE, IOContext.DEFAULT)) {
            return writer.finish(out);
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

    /** Reads an entry the way the format documents it, without the reader, and compares it with the values of its chunk. */
    private void assertStoredBounds(IndexInput in, StringColumnMetadata.Plain.Skipper skipper, int entry, List<BytesRef> values)
        throws IOException {
        final long at = skipper.dataOffset() + (long) entry * ChunkRangeSkip.ENTRY_BYTES;
        in.seek(at + ChunkRangeSkip.FLAGS_FIELD);
        final byte flags = in.readByte();
        if (values.isEmpty()) {
            assertEquals(ChunkRangeSkip.NO_VALUES, flags);
            return;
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

        final byte[] min = copy(Collections.min(values));
        final byte[] max = copy(Collections.max(values));
        int common = 0;
        while (common < Math.min(min.length, max.length) && min[common] == max[common]) {
            common++;
        }
        final int length = Math.min(common, ChunkRangeSkip.MAX_SHARED_BYTES) + boundBytes;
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
        return switch (between(0, 4)) {
            case 0 -> PlainSkipQuery.range(a, true, a, true);
            case 1 -> PlainSkipQuery.prefix(new BytesRef(a.bytes, a.offset, between(0, a.length)));
            case 2 -> PlainSkipQuery.range(randomBoolean() ? null : a, randomBoolean(), randomBoolean() ? null : b, randomBoolean());
            case 3 -> PlainSkipQuery.range(a, randomBoolean(), b, randomBoolean());
            default -> {
                final NavigableSet<BytesRef> terms = new TreeSet<>();
                for (int i = between(1, 5); i > 0; i--) {
                    terms.add(randomTerm(values));
                }
                yield PlainSkipQuery.terms(terms);
            }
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
        if (query.terms() != null) {
            return query.terms().contains(value);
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
