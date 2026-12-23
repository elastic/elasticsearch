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
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.ByteArrayDataOutput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumnarTestUtils;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.substrate.ColumnIteratorMetadata;
import org.elasticsearch.columnar.substrate.MonotonicWriter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.elasticsearch.columnar.ColumnarTestUtils.randomValidBlockSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;

/** What a string column records about itself, written and read back on its own. */
public class StringColumnMetadataTests extends ColumnarStringTestCase {

    private static final StringColumnOptions NO_SUMMARY = StringColumnOptions.DEFAULT.withPolicies(
        DictionaryPolicy.NONE,
        SummaryPolicy.NONE
    );

    /** Everything a column records survives the round trip, over a column that was really written. */
    public void testRoundTrip() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(1, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = randomBoolean() ? null : new BytesRef(randomAlphaOfLengthBetween(1, 40));
        }
        withColumn(docValues, (metadata, reader) -> assertRoundTrips(metadata, docValues.length));
    }

    /**
     * The two addressing tables are each written only when a count already on the wire says so, so all four
     * combinations of present and absent have to parse back to the same record.
     */
    public void testRoundTripAcrossBothTables() throws IOException {
        for (boolean multiValued : new boolean[] { false, true }) {
            for (boolean nulls : new boolean[] { false, true }) {
                final BytesRef[][] docSlots = randomDocSlots(between(20, 400), multiValued ? 6 : 1, randomBoolean(), nulls);
                withColumn(docSlots, (metadata, reader) -> {
                    // A single-slot document always holds a value, so asking for nulls does not always get any.
                    assertEquals("null table present", numNullSlots(docSlots) > 0, metadata.hasNullSlots());
                    assertRoundTrips(metadata, docSlots.length);
                });
            }
        }
    }

    /**
     * A column no document has a value in stops after the document count, so nothing else it might have
     * recorded is written or read.
     */
    public void testEmptyColumnShortCircuits() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(1, 200)];
        withColumn(docValues, (metadata, reader) -> {
            assertEquals("no documents have a value", 0, metadata.numDocsWithField());
            final StringColumnMetadata read = roundTrip(metadata, docValues.length);
            assertEquals("numDocsWithField", 0, read.numDocsWithField());
            assertEquals("numValues", 0L, read.numValues());
            assertEquals("numNullSlots", 0L, read.numNullSlots());
            assertFalse("single-valued", read.multiValued());
            assertFalse("no null slots", read.hasNullSlots());
        });
    }

    /** An empty array is a document with no slots, which puts the slots out of step with the documents too. */
    public void testEmptyArrayNeedsValueAddresses() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(2, 50), 1, false, false);
        docSlots[between(0, docSlots.length - 1)] = new BytesRef[0];
        withColumn(docSlots, (metadata, reader) -> {
            assertFalse("fewer slots than documents", metadata.multiValued());
            assertTrue("still needs a value-address table", metadata.hasValueAddresses());
            assertRoundTrips(metadata, docSlots.length);
        });
    }

    /** A column records whether one of its documents holds more than one slot, rather than deriving it. */
    public void testMultiValuedIsWhatTheColumnRecorded() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(2, 50), 1, false, false);
        withColumn(docSlots, (metadata, reader) -> assertFalse("one slot a document", metadata.multiValued()));

        final BytesRef[][] several = randomDocSlots(between(2, 50), 1, false, false);
        several[between(0, several.length - 1)] = new BytesRef[] { new BytesRef("a"), new BytesRef("b") };
        withColumn(several, (metadata, reader) -> {
            assertTrue("a document holds two", metadata.multiValued());
            assertEquals("numValues counts slots", numValues(several), metadata.numValues());
        });
    }

    /**
     * The counts cannot answer it: a document holding none and a document holding two leave as many slots as
     * documents, so multivaluedness is what the column recorded of the documents it wrote rather than what its
     * totals imply.
     */
    public void testMultiValuedWhereTheCountsCancel() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(4, 50), 1, false, false);
        docSlots[0] = new BytesRef[0];
        docSlots[1] = new BytesRef[] { new BytesRef("a"), new BytesRef("b") };
        withColumn(docSlots, (metadata, reader) -> {
            assertEquals("the counts cancel", metadata.numValues(), metadata.numDocsWithField());
            assertTrue("a document holds two", metadata.multiValued());
        });
    }

    /**
     * A column whose every slot is null holds no value to measure, so both lengths are the absent {@code -1}
     * and are written and read as such rather than as a length of zero.
     */
    public void testNullSlotsHaveNoLengths() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[between(1, 200)][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[between(1, 3)];
        }
        withColumn(docSlots, (metadata, reader) -> {
            assertEquals("no shortest value", -1, metadata.minLength());
            assertEquals("no longest value", -1, metadata.maxLength());
            assertEquals("every slot is null", numValues(docSlots), metadata.numNullSlots());
            assertRoundTrips(metadata, docSlots.length);
        });
    }

    /** The bound a column records, and the cap that says when it still holds, survive the round trip. */
    public void testTheCoverageBoundRoundTrips() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(50, 400)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(randomBoolean() ? "head" : "tail-" + d);
        }
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            StringColumnOptions.DEFAULT_DICTIONARY,
            (metadata, reader) -> {
                assertTrue("the column recorded something for a merge", metadata.hasSummary());
                final BestCoverage written = metadata.summary().bestCoverage();
                assertTrue("including a bound", written.known());
                final StringColumnMetadata read = roundTrip(metadata, docValues.length);
                assertEquals("the bound", written, read.summary().bestCoverage());
                assertEquals("the values it is a share of", written.numValues(), read.summary().bestCoverage().numValues());
                assertEquals("and the cap it holds under", written.cap(), read.summary().bestCoverage().cap());
            }
        );
    }

    // NOTE: only a column whose dictionary policy is enabled surveys, and a survey always takes a bound, so
    // nothing the writer produces today carries an unknown one. The shape is still readable and still has to
    // read back as unknown rather than as a bound of zero, which would refuse every later dictionary.
    public void testAnUnrecordedBoundReadsBackUnknown() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(50, 400)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(randomBoolean() ? "head" : "tail-" + d);
        }
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            StringColumnOptions.DEFAULT_DICTIONARY,
            (metadata, reader) -> {
                final StringColumnMetadata.Summary recorded = metadata.summary();
                assertTrue("the column took a bound", recorded.bestCoverage().known());

                final StringColumnMetadata metadataWithUnknownBound = metadata.withSummary(
                    new StringColumnMetadata.Summary(
                        recorded.terms(),
                        recorded.countsOffset(),
                        recorded.countsLength(),
                        recorded.numValues(),
                        BestCoverage.UNKNOWN
                    )
                );
                final StringColumnMetadata read = roundTrip(metadataWithUnknownBound, docValues.length);

                assertFalse("which reads back unknown", read.summary().bestCoverage().known());
                assertFalse("and never bounds a dictionary away", read.summary().bestCoverage().validFor(1));
                assertEquals("while its non-null value count survives", recorded.numValues(), read.summary().numValues());
                assertEquals("as do the terms it recorded", recorded.countsOffset(), read.summary().countsOffset());
                assertEquals(recorded.countsLength(), read.summary().countsLength());
                assertFalse(
                    "and an unknown bound rules no later dictionary out",
                    StringColumnOptions.DEFAULT_DICTIONARY.rulesOut(read.summary().bestCoverage())
                );
            }
        );
    }

    public void testABaselinePlainColumnEndsWhereTheNextFieldBegins() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumnWithSummary(docValues, (written, reader) -> {
            final StringColumnMetadata metadata = plainOf(written).withSkippers();
            assertEquals(StringColumnLayout.PLAIN, metadata.layout());
            assertTrue("the column recorded a summary that follows its body", metadata.hasSummary());
            final long sentinel = randomLong();
            final byte[] buffer = new byte[1 << 16];
            final ByteArrayDataOutput out = new ByteArrayDataOutput(buffer);
            metadata.writeTo(out, FormatVersion.BASELINE);
            metadata.writeTo(out, FormatVersion.BASELINE);
            out.writeLong(sentinel);
            final ByteArrayDataInput in = new ByteArrayDataInput(buffer, 0, out.getPosition());
            for (int column = 0; column < 2; column++) {
                final StringColumnMetadata read = StringColumnMetadata.readFrom(in, docValues.length, FormatVersion.BASELINE);
                assertNull(plainOf(read).skipper());
                assertSameSummary(metadata.summary(), read.summary());
                assertEquals(metadata.numValues(), read.numValues());
            }
            assertEquals(sentinel, in.readLong());
            assertTrue(in.eof());
        });
    }

    public void testVersionOneAddsOnlyTheSkipperKindByte() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final StringColumnMetadata metadata = plainOf(column).withSkippers();
            assertFalse(metadata.hasSummary());
            final byte[] baseline = written(metadata, FormatVersion.BASELINE);
            final byte[] current = written(metadata, FormatVersion.VERSION_SKIP_INDEX_PLAIN);
            final int presence = presenceOffset(baseline);
            assertEquals(baseline.length + 1, current.length);
            assertEquals("no skipper", 0, current[presence]);
            assertArrayEquals(Arrays.copyOfRange(baseline, 0, presence), Arrays.copyOfRange(current, 0, presence));
            assertArrayEquals(
                Arrays.copyOfRange(baseline, presence, baseline.length),
                Arrays.copyOfRange(current, presence + 1, current.length)
            );
        });
    }

    /** {@link FormatVersion#VERSION_NO_NULL_SLOTS} leaves out only the null count, in either layout. */
    public void testTheNoNullSlotsLayoutDropsOnlyTheNullCount() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(20, 400), randomFrom(1, 6), randomBoolean(), false);
        for (DictionaryPolicy policy : new DictionaryPolicy[] { DictionaryPolicy.NONE, new DictionaryPolicy(512 * 1024, 0.0, 1.0) }) {
            withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                assertFalse(metadata.hasNullSlots());
                final byte[] legacy = written(metadata, FormatVersion.VERSION_VALUES_LENGTH);
                final byte[] current = written(metadata, FormatVersion.VERSION_NO_NULL_SLOTS);
                assertEquals("a null count of zero is one byte", legacy.length - 1, current.length);
                final StringColumnMetadata fromLegacy = roundTrip(metadata, docSlots.length, FormatVersion.VERSION_VALUES_LENGTH);
                final StringColumnMetadata fromCurrent = roundTrip(metadata, docSlots.length, FormatVersion.VERSION_NO_NULL_SLOTS);
                assertEquals(0L, fromCurrent.numNullSlots());
                assertFalse(fromCurrent.hasNullSlots());
                assertEquals(fromLegacy.layout(), fromCurrent.layout());
                assertEquals(fromLegacy.numDocsWithField(), fromCurrent.numDocsWithField());
                assertEquals(fromLegacy.numValues(), fromCurrent.numValues());
                assertEquals(fromLegacy.valueBytes(), fromCurrent.valueBytes());
                assertEquals(fromLegacy.minLength(), fromCurrent.minLength());
                assertEquals(fromLegacy.maxLength(), fromCurrent.maxLength());
                assertEquals(fromLegacy.hasValueAddresses(), fromCurrent.hasValueAddresses());
                assertArrayEquals("same bytes from either version", current, written(fromLegacy, FormatVersion.VERSION_NO_NULL_SLOTS));
            });
        }
    }

    /** Null slots fail to write in {@link FormatVersion#VERSION_NO_NULL_SLOTS} and round-trip in every earlier version. */
    public void testTheNoNullSlotsLayoutHasNoRoomForNullSlots() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(20, 400), 6, randomBoolean(), true);
        docSlots[0] = new BytesRef[] { null, new BytesRef("a") };
        withColumn(docSlots, (metadata, reader) -> {
            assertTrue(metadata.hasNullSlots());
            final IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> written(metadata, FormatVersion.VERSION_NO_NULL_SLOTS)
            );
            assertThat(e.getMessage(), containsString("has no room for null slots"));
            for (int v = FormatVersion.BASELINE.version(); v < FormatVersion.VERSION_NO_NULL_SLOTS.version(); v++) {
                final FormatVersion legacy = new FormatVersion(v);
                assertEquals(legacy.toString(), metadata.numNullSlots(), roundTrip(metadata, docSlots.length, legacy).numNullSlots());
            }
        });
    }

    public void testACurrentPlainColumnRoundTripsWithAndWithoutASkipper() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumnWithSummary(docValues, (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = new StringColumnMetadata.Plain.Skipper(
                SortedSeparatorsSkip.ID,
                randomLongBetween(0, 1L << 40),
                between(1, docValues.length),
                randomLongBetween(0, 1L << 30)
            );
            final StringColumnMetadata with = plainOf(metadata).withSkippers(skipper);
            assertArrayEquals(new StringColumnMetadata.Plain.Skipper[] { skipper }, plainOf(roundTrip(with, docValues.length)).skippers());
            assertNull(plainOf(roundTrip(plainOf(metadata).withSkippers(), docValues.length)).skipper());
            assertSameSummary(metadata.summary(), roundTrip(with, docValues.length).summary());
        });
    }

    public void testTheBaselineLayoutHasNoRoomForAPlainSkipper() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumnWithSummary(docValues, (metadata, reader) -> {
            final StringColumnMetadata with = plainOf(metadata).withSkippers(
                new StringColumnMetadata.Plain.Skipper(SortedSeparatorsSkip.ID, 0, 1, 1)
            );
            expectThrows(IllegalStateException.class, () -> written(with, FormatVersion.BASELINE));
        });
    }

    public void testTheRegionsOfAPlainColumnRoundTripInOrder() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumnWithSummary(docValues, (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper ranges = new StringColumnMetadata.Plain.Skipper(
                ChunkRangeSkip.ID,
                randomLongBetween(0, 1L << 40),
                between(1, docValues.length),
                randomLongBetween(0, 1L << 30)
            );
            final StringColumnMetadata.Plain.Skipper filters = new StringColumnMetadata.Plain.Skipper(
                BloomSkip.ID,
                randomLongBetween(0, 1L << 40),
                between(1, docValues.length),
                randomLongBetween(0, 1L << 30)
            );
            for (StringColumnMetadata.Plain.Skipper[] skippers : new StringColumnMetadata.Plain.Skipper[][] {
                {},
                { filters },
                { ranges },
                { filters, ranges },
                { ranges, filters } }) {
                final StringColumnMetadata read = roundTrip(plainOf(metadata).withSkippers(skippers), docValues.length);
                assertArrayEquals(skippers, plainOf(read).skippers());
                assertSameSummary(metadata.summary(), read.summary());
            }
        });
    }

    public void testVersionFiveKeepsOneSlotForTermsAndOneForTheBounds() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumnWithSummary(docValues, (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper ranges = new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, 8, 3, 5);
            final StringColumnMetadata.Plain.Skipper filters = new StringColumnMetadata.Plain.Skipper(
                randomFrom(SortedSeparatorsSkip.ID, BloomSkip.ID),
                16,
                2,
                7
            );
            final FormatVersion five = FormatVersion.VERSION_PLAIN_CHUNK_RANGES;
            for (StringColumnMetadata.Plain.Skipper[] skippers : new StringColumnMetadata.Plain.Skipper[][] {
                {},
                { filters },
                { ranges },
                { filters, ranges } }) {
                final StringColumnMetadata read = roundTrip(plainOf(metadata).withSkippers(skippers), docValues.length, five);
                assertArrayEquals(skippers, plainOf(read).skippers());
                assertSameSummary(metadata.summary(), read.summary());
            }
            // The slots have an order, so the regions come back with the one that serves terms first.
            final StringColumnMetadata reordered = roundTrip(plainOf(metadata).withSkippers(ranges, filters), docValues.length, five);
            assertArrayEquals(new StringColumnMetadata.Plain.Skipper[] { filters, ranges }, plainOf(reordered).skippers());
        });
    }

    public void testVersionFiveHoldsOneRegionOfEachRole() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final StringColumnMetadata.Plain.Skipper ranges = new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, 0, 1, 1);
            final StringColumnMetadata.Plain.Skipper filters = new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, 0, 1, 1);
            final StringColumnMetadata.Plain.Skipper separators = new StringColumnMetadata.Plain.Skipper(SortedSeparatorsSkip.ID, 8, 1, 1);
            final FormatVersion five = FormatVersion.VERSION_PLAIN_CHUNK_RANGES;
            expectThrows(IllegalStateException.class, () -> written(plainOf(column).withSkippers(filters, separators), five));
            expectThrows(IllegalStateException.class, () -> written(plainOf(column).withSkippers(ranges, filters, ranges), five));
        });
    }

    public void testVersionFiveSlotsHoldNothingElse() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final FormatVersion five = FormatVersion.VERSION_PLAIN_CHUNK_RANGES;
            final byte[] none = written(plainOf(column).withSkippers(), five);
            final byte[] termsOnly = written(
                plainOf(column).withSkippers(new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, 0, 1, 1)),
                five
            );
            final byte[] boundsOnly = written(
                plainOf(column).withSkippers(new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, 0, 1, 1)),
                five
            );
            // The first byte that differs from a column with no regions is the kind of the slot that holds the region.
            termsOnly[Arrays.mismatch(none, termsOnly)] = ChunkRangeSkip.ID;
            boundsOnly[Arrays.mismatch(none, boundsOnly)] = randomFrom(SortedSeparatorsSkip.ID, BloomSkip.ID);
            for (byte[] bytes : new byte[][] { termsOnly, boundsOnly }) {
                final CorruptIndexException e = expectThrows(
                    CorruptIndexException.class,
                    () -> StringColumnMetadata.readFrom(new ByteArrayDataInput(bytes), docValues.length, five)
                );
                assertThat(e.getMessage(), containsString("skip kind"));
            }
        });
    }

    public void testTheLookupsByKindFindTheRegionThatServesTermsAndTheBounds() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final StringColumnMetadata.Plain.Skipper ranges = new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, 0, 1, 1);
            final StringColumnMetadata.Plain.Skipper filters = new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, 0, 1, 1);
            final StringColumnMetadata.Plain with = plainOf(column).withSkippers(ranges, filters);
            assertEquals(filters, with.skipper());
            assertEquals(ranges, with.chunkRanges());
            assertNull(plainOf(column).withSkippers(ranges).skipper());
            assertNull(plainOf(column).withSkippers(filters).chunkRanges());
        });
    }

    public void testAKindRecordedTwiceIsCorrupt() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final List<Byte> kinds = new ArrayList<>(List.of(SortedSeparatorsSkip.ID, BloomSkip.ID, ChunkRangeSkip.ID));
            Collections.shuffle(kinds, random());
            final byte kind = kinds.get(0);
            final byte[] one = written(
                plainOf(column).withSkippers(new StringColumnMetadata.Plain.Skipper(kind, 0, 1, 1)),
                FormatVersion.CURRENT
            );
            final byte[] two = written(
                plainOf(column).withSkippers(
                    new StringColumnMetadata.Plain.Skipper(kind, 0, 1, 1),
                    new StringColumnMetadata.Plain.Skipper(kinds.get(1), 8, 1, 1)
                ),
                FormatVersion.CURRENT
            );
            // The count is the first byte that differs; the second region follows the first, which takes 4 bytes.
            final int count = Arrays.mismatch(one, two);
            assertEquals(2, two[count]);
            two[count + 1 + 4] = kind;
            final CorruptIndexException e = expectThrows(
                CorruptIndexException.class,
                () -> StringColumnMetadata.readFrom(new ByteArrayDataInput(two), docValues.length, FormatVersion.CURRENT)
            );
            assertThat(e.getMessage(), containsString("recorded twice"));
        });
    }

    public void testWritingAKindTwiceFails() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final byte kind = randomFrom(SortedSeparatorsSkip.ID, BloomSkip.ID, ChunkRangeSkip.ID);
            final StringColumnMetadata with = plainOf(column).withSkippers(
                new StringColumnMetadata.Plain.Skipper(kind, 0, 1, 1),
                new StringColumnMetadata.Plain.Skipper(kind, 8, 1, 1)
            );
            expectThrows(IllegalStateException.class, () -> written(with, FormatVersion.CURRENT));
        });
    }

    public void testWritingTooManyRegionsFails() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final StringColumnMetadata.Plain.Skipper[] regions =
                new StringColumnMetadata.Plain.Skipper[StringColumnMetadata.Plain.MAX_SKIPPERS + 1];
            for (int i = 0; i < regions.length; i++) {
                regions[i] = new StringColumnMetadata.Plain.Skipper((byte) i, 8L * i, 1, 1);
            }
            final StringColumnMetadata with = plainOf(column).withSkippers(regions);
            expectThrows(IllegalStateException.class, () -> written(with, FormatVersion.CURRENT));
        });
    }

    public void testAnUnknownKindInTheListIsCorrupt() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final byte unknown = randomFrom((byte) 5, (byte) 127, (byte) -1);
            final byte[] current = written(
                plainOf(column).withSkippers(new StringColumnMetadata.Plain.Skipper(unknown, 0, 1, 1)),
                FormatVersion.CURRENT
            );
            final CorruptIndexException e = expectThrows(
                CorruptIndexException.class,
                () -> StringColumnMetadata.readFrom(new ByteArrayDataInput(current), docValues.length, FormatVersion.CURRENT)
            );
            assertThat(e.getMessage(), containsString("unknown plain skip kind [" + unknown + "]"));
        });
    }

    public void testADictionaryOnlyKindInTheListIsCorrupt() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final byte[] current = written(
                plainOf(column).withSkippers(new StringColumnMetadata.Plain.Skipper(BloomSkip.ESCAPES_ID, 0, 1, 1)),
                FormatVersion.CURRENT
            );
            final CorruptIndexException e = expectThrows(
                CorruptIndexException.class,
                () -> StringColumnMetadata.readFrom(new ByteArrayDataInput(current), docValues.length, FormatVersion.CURRENT)
            );
            assertThat(e.getMessage(), containsString("dictionary only skip kind [" + BloomSkip.ESCAPES_ID + "]"));
        });
    }

    public void testATooLargeRegionCountIsCorrupt() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final StringColumnMetadata metadata = plainOf(column).withSkippers();
            final byte[] current = written(metadata, FormatVersion.CURRENT);
            final byte[] one = written(
                plainOf(column).withSkippers(new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, 0, 1, 1)),
                FormatVersion.CURRENT
            );
            // The count is the first byte that differs.
            final int count = Arrays.mismatch(current, one);
            assertEquals(0, current[count]);
            current[count] = (byte) (StringColumnMetadata.Plain.MAX_SKIPPERS + 1);
            final CorruptIndexException e = expectThrows(
                CorruptIndexException.class,
                () -> StringColumnMetadata.readFrom(new ByteArrayDataInput(current), docValues.length, FormatVersion.CURRENT)
            );
            assertThat(e.getMessage(), containsString("invalid number of plain skippers"));
        });
    }

    public void testABadEntryCountIsCorrupt() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final int entries = randomFrom(0, -1, docValues.length + 1);
            final StringColumnMetadata with = plainOf(column).withSkippers(
                new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, 0, entries, 1)
            );
            final byte[] current = written(with, FormatVersion.CURRENT);
            final CorruptIndexException e = expectThrows(
                CorruptIndexException.class,
                () -> StringColumnMetadata.readFrom(new ByteArrayDataInput(current), docValues.length, FormatVersion.CURRENT)
            );
            assertThat(e.getMessage(), containsString("invalid plain skipper"));
        });
    }

    public void testAnOlderLayoutHoldsNoChunkRangesAndOneRegionAtMost() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper ranges = new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, 0, 1, 1);
            final StringColumnMetadata.Plain.Skipper filters = new StringColumnMetadata.Plain.Skipper(BloomSkip.ID, 0, 1, 1);
            final FormatVersion older = randomFrom(
                FormatVersion.VERSION_SKIP_INDEX_PLAIN,
                FormatVersion.VERSION_VALUES_LENGTH,
                FormatVersion.VERSION_NO_NULL_SLOTS,
                FormatVersion.VERSION_MEMBERSHIP_FILTER
            );
            final StringColumnMetadata withRanges = plainOf(metadata).withSkippers(ranges);
            expectThrows(IllegalStateException.class, () -> written(withRanges, older));
            final StringColumnMetadata withBoth = plainOf(metadata).withSkippers(filters, ranges);
            expectThrows(IllegalStateException.class, () -> written(withBoth, older));
            assertArrayEquals(
                new StringColumnMetadata.Plain.Skipper[] { ranges },
                plainOf(roundTrip(withRanges, docValues.length)).skippers()
            );
        });
    }

    public void testAnUnknownSkipperKindIsCorrupt() throws IOException {
        final BytesRef[] docValues = uniqueValues(between(50, 400));
        withColumn(singleValued(docValues), NO_SUMMARY, (column, reader) -> {
            final StringColumnMetadata metadata = plainOf(column).withSkippers();
            assertFalse(metadata.hasSummary());
            final byte[] current = written(metadata, FormatVersion.VERSION_SKIP_INDEX_PLAIN);
            final int presence = presenceOffset(written(metadata, FormatVersion.BASELINE));
            final byte unknown = randomFrom((byte) 5, (byte) 127, (byte) -1);
            current[presence] = unknown;
            final CorruptIndexException e = expectThrows(
                CorruptIndexException.class,
                () -> StringColumnMetadata.readFrom(
                    new ByteArrayDataInput(current),
                    docValues.length,
                    FormatVersion.VERSION_SKIP_INDEX_PLAIN
                )
            );
            assertThat(e.getMessage(), containsString("unknown plain skip kind [" + unknown + "]"));
        });
    }

    public void testADictionaryColumnIsTheSameInBaselineAndVersionOne() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(50, 400)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(randomBoolean() ? "head" : "tail");
        }
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE),
            (metadata, reader) -> {
                assertEquals(StringColumnLayout.DICTIONARY, metadata.layout());
                assertArrayEquals(written(metadata, FormatVersion.BASELINE), written(metadata, FormatVersion.VERSION_SKIP_INDEX_PLAIN));
            }
        );
    }

    public void testEscapeFiltersAreOnTheWireOnlyFromTheMembershipFilterVersion() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(50, 400)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(d % 7 == 0 ? "escaped-" + d : randomBoolean() ? "head" : "tail");
        }
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE),
            (metadata, reader) -> {
                final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
                assertTrue(dictionary.hasEscapes());
                final StringColumnMetadata.Plain.Skipper filters = new StringColumnMetadata.Plain.Skipper(
                    BloomSkip.ESCAPES_ID,
                    randomLongBetween(0, 1L << 40),
                    between(1, (int) dictionary.escapes().numValues()),
                    32L * between(1, 100)
                );
                final StringColumnMetadata.Dictionary with = dictionary.withEscapeFilters(filters);
                final FormatVersion version = FormatVersion.VERSION_MEMBERSHIP_FILTER;
                final byte[] without = written(dictionary.withEscapeFilters(null), version);
                final byte[] filtered = written(with, version);
                assertThat("a presence byte, and the skipper when it is set", filtered.length, greaterThan(without.length));
                final StringColumnMetadata read = StringColumnMetadata.readFrom(
                    new ByteArrayDataInput(filtered),
                    docValues.length,
                    version
                );
                assertEquals(filters, dictionaryOf(read).escapeFilters());
                assertNull(
                    dictionaryOf(StringColumnMetadata.readFrom(new ByteArrayDataInput(without), docValues.length, version)).escapeFilters()
                );
                // The versions before it have no room for the presence byte, so what they write is what they always did.
                for (FormatVersion older : new FormatVersion[] {
                    FormatVersion.BASELINE,
                    FormatVersion.VERSION_SKIP_INDEX_PLAIN,
                    FormatVersion.VERSION_VALUES_LENGTH,
                    FormatVersion.VERSION_NO_NULL_SLOTS }) {
                    expectThrows(IllegalStateException.class, () -> written(with, older));
                    final byte[] old = written(dictionary.withEscapeFilters(null), older);
                    if (older == FormatVersion.VERSION_NO_NULL_SLOTS) {
                        // The layout before it is the same but for the presence byte.
                        assertEquals(without.length - 1, old.length);
                    }
                    assertNull(
                        dictionaryOf(StringColumnMetadata.readFrom(new ByteArrayDataInput(old), docValues.length, older)).escapeFilters()
                    );
                }
            }
        );
    }

    /**
     * Every version writes the column counts in the order it always has. The bytes are decoded here rather than by
     * {@code readFrom}, so a change to an existing version's layout fails even when the writer and the reader change together.
     */
    public void testEveryVersionKeepsTheLayoutOfItsColumnCounts() throws IOException {
        for (int v = FormatVersion.BASELINE.version(); v <= FormatVersion.CURRENT.version(); v++) {
            assertTheLayoutOfTheColumnCounts(new FormatVersion(v));
        }
    }

    private void assertTheLayoutOfTheColumnCounts(FormatVersion version) throws IOException {
        // A version without null slots records no null count, and cannot write a column holding one.
        final boolean nullSlots = version.onOrAfter(FormatVersion.VERSION_NO_NULL_SLOTS) == false;
        final BytesRef[][] docSlots = randomDocSlots(between(20, 400), 6, randomBoolean(), nullSlots);
        docSlots[0] = nullSlots ? new BytesRef[] { null, new BytesRef("a") } : new BytesRef[] { new BytesRef("a") };
        long valueBytes = 0;
        int minLength = Integer.MAX_VALUE;
        int maxLength = 0;
        for (BytesRef[] slots : docSlots) {
            for (BytesRef slot : slots == null ? new BytesRef[0] : slots) {
                if (slot != null) {
                    valueBytes += slot.length;
                    minLength = Math.min(minLength, slot.length);
                    maxLength = Math.max(maxLength, slot.length);
                }
            }
        }
        final long expectedValueBytes = valueBytes;
        final int expectedMinLength = minLength;
        final int expectedMaxLength = maxLength;
        // The counts come before the layout, so a plain column, whose valueBytes is exactly the sum of its values, pins them for both.
        withColumn(
            docSlots,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            DictionaryPolicy.NONE,
            (metadata, reader) -> {
                final String label = "v" + version.version() + " ";
                final ByteArrayDataInput in = new ByteArrayDataInput(written(metadata, version));
                ColumnIteratorMetadata.readFrom(in, docSlots.length, version);
                assertEquals(label + "numDocsWithField", numDocsWithField(docSlots), in.readVInt());
                assertEquals(label + "numValues", numValues(docSlots), in.readVLong());
                if (nullSlots) {
                    assertEquals(label + "numNullSlots", numNullSlots(docSlots), in.readVLong());
                }
                assertEquals(label + "valueBytes", expectedValueBytes, in.readVLong());
                // Both lengths are shifted by one on disk.
                assertEquals(label + "minLength", expectedMinLength + 1, in.readVInt());
                assertEquals(label + "maxLength", expectedMaxLength + 1, in.readVInt());
            }
        );
    }

    private void withColumnWithSummary(BytesRef[] docValues, ColumnCheck check) throws IOException {
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            StringColumnOptions.DEFAULT_DICTIONARY,
            check
        );
    }

    private static BytesRef[] uniqueValues(int count) {
        final BytesRef[] values = new BytesRef[count];
        for (int d = 0; d < count; d++) {
            values[d] = new BytesRef("value-" + d + "-" + randomAlphaOfLength(12));
        }
        return values;
    }

    private static byte[] written(StringColumnMetadata metadata, FormatVersion formatVersion) throws IOException {
        final byte[] buffer = new byte[1 << 16];
        final ByteArrayDataOutput out = new ByteArrayDataOutput(buffer);
        metadata.writeTo(out, formatVersion);
        return Arrays.copyOf(buffer, out.getPosition());
    }

    /** Where the current layout puts the presence byte of a column with no summary: just ahead of the flag that says so. */
    private static int presenceOffset(byte[] baselineWithoutSummary) {
        return baselineWithoutSummary.length - 1;
    }

    private static void assertSameSummary(StringColumnMetadata.Summary expected, StringColumnMetadata.Summary actual) {
        assertEquals(expected.countsOffset(), actual.countsOffset());
        assertEquals(expected.countsLength(), actual.countsLength());
        assertEquals(expected.numValues(), actual.numValues());
        assertEquals(expected.bestCoverage(), actual.bestCoverage());
        assertEquals(expected.terms() == null, actual.terms() == null);
    }

    private static void assertRoundTrips(StringColumnMetadata metadata, int maxDoc) throws IOException {
        final StringColumnMetadata read = roundTrip(metadata, maxDoc);
        assertEquals("numDocsWithField", metadata.numDocsWithField(), read.numDocsWithField());
        assertEquals("numValues", metadata.numValues(), read.numValues());
        assertEquals("numNullSlots", metadata.numNullSlots(), read.numNullSlots());
        assertEquals("valueBytes", metadata.valueBytes(), read.valueBytes());
        assertEquals("minLength", metadata.minLength(), read.minLength());
        assertEquals("maxLength", metadata.maxLength(), read.maxLength());
        assertEquals("layout", metadata.layout(), read.layout());

        assertEquals("non-null values present", plainOf(metadata).values() == null, plainOf(read).values() == null);
        if (plainOf(metadata).values() != null) {
            assertEquals("stored values", plainOf(metadata).values().numValues(), plainOf(read).values().numValues());
            assertEquals("values per block", plainOf(metadata).values().valuesPerBlock(), plainOf(read).values().valuesPerBlock());
            assertEquals("constant length", plainOf(metadata).values().constantLength(), plainOf(read).values().constantLength());
            if (plainOf(metadata).values().constant() == false) {
                assertEquals(
                    "lengths per block",
                    plainOf(metadata).values().lengths().blockSize(),
                    plainOf(read).values().lengths().blockSize()
                );
                assertTableRoundTrips("value starts", plainOf(metadata).values().starts(), plainOf(read).values().starts());
            }
        }
        assertEquals("multi-valued", metadata.multiValued(), read.multiValued());
        assertEquals("has value addresses", metadata.hasValueAddresses(), read.hasValueAddresses());
        assertEquals("has null slots", metadata.hasNullSlots(), read.hasNullSlots());
        if (metadata.hasValueAddresses()) {
            assertTableRoundTrips("addressing bases", metadata.addressing().bases(), read.addressing().bases());
            assertEquals("addressing counts", metadata.addressing().counts().numValues(), read.addressing().counts().numValues());
            assertEquals("addressing counts per block", metadata.addressing().counts().blockSize(), read.addressing().counts().blockSize());
        }
    }

    private static void assertTableRoundTrips(String what, MonotonicWriter.Table written, MonotonicWriter.Table read) {
        assertEquals(what + " data offset", written.dataOffset(), read.dataOffset());
        assertEquals(what + " data length", written.dataLength(), read.dataLength());
        assertArrayEquals(what + " meta", written.meta(), read.meta());
    }

    private static StringColumnMetadata roundTrip(StringColumnMetadata metadata, int maxDoc) throws IOException {
        return roundTrip(metadata, maxDoc, ColumnarTestUtils.writeVersionFor(metadata.hasNullSlots()));
    }

    private static StringColumnMetadata roundTrip(StringColumnMetadata metadata, int maxDoc, FormatVersion formatVersion)
        throws IOException {
        final byte[] buffer = new byte[1 << 16];
        final ByteArrayDataOutput out = new ByteArrayDataOutput(buffer);
        metadata.writeTo(out, formatVersion);
        final ByteArrayDataInput in = new ByteArrayDataInput(buffer, 0, out.getPosition());
        return StringColumnMetadata.readFrom(in, Math.max(maxDoc, 1), formatVersion);
    }
}
