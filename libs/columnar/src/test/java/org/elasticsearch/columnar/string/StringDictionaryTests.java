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
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarTestUtils;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.columnar.substrate.ColumnIterator;
import org.elasticsearch.columnar.substrate.ColumnTestFiles;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.columnar.ColumnarTestUtils.randomValidBlockSize;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * A column stored as an ordinal per value into a dictionary of its terms.
 *
 * <p>Which layout a column takes is a property of its values, so these tests state the values and assert
 * the layout, rather than asking for one. Only a vocabulary that names every value is written today, so a
 * column holding anything the dictionary would not is expected to stay plain.
 */
public class StringDictionaryTests extends ColumnarStringTestCase {

    /**
     * An escaped value resolves to the same bytes however it is asked for. Counting an escape's place
     * carries on from the value answered before it, so a caller that goes back or jumps has to fall back
     * to counting from the start of the block rather than from wherever the last caller left off.
     */
    public void testEscapesResolveInAnyOrder() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[2000];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 7 == 3 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected a dictionary", reader.hasDictionary());
            final List<Integer> escaped = new ArrayList<>();
            for (int d = 0; d < docValues.length; d++) {
                if (d % 7 == 3) {
                    escaped.add(d);
                }
            }
            for (int doc : escaped) {
                assertEquals("ascending [" + doc + "]", docValues[doc], reader.valueAt(reader.firstValueAddress(doc)));
            }
            for (int i = escaped.size() - 1; i >= 0; i--) {
                final int doc = escaped.get(i);
                assertEquals("descending [" + doc + "]", docValues[doc], reader.valueAt(reader.firstValueAddress(doc)));
                assertEquals("repeated [" + doc + "]", docValues[doc], reader.valueAt(reader.firstValueAddress(doc)));
            }
            final List<Integer> shuffled = new ArrayList<>(escaped);
            java.util.Collections.shuffle(shuffled, random());
            for (int doc : shuffled) {
                assertEquals("shuffled [" + doc + "]", docValues[doc], reader.valueAt(reader.firstValueAddress(doc)));
            }
        });
    }

    private static final DictionaryPolicy ROOMY = new DictionaryPolicy(512 * 1024, 0.5, 0.2);

    /** A handful of terms over many documents: every value is named, and reads back as itself. */
    public void testRepeatedTermsTakeTheDictionary() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final BytesRef[] docValues = new BytesRef[between(500, 3000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEquals("one ordinal per distinct term", terms.length, dictionaryOf(metadata).dictionarySize());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /**
     * A column mostly made of nulls whose values are all one of a handful of terms. A null is named by a
     * reserved ordinal rather than by a dictionary entry, so it is no part of what a dictionary could
     * cover — and a column whose every actual value the dictionary names should take one however many of
     * its slots hold nothing.
     */
    public void testNullSlotsDoNotCostTheDictionary() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final BytesRef[][] docSlots = new BytesRef[between(500, 3000)][];
        for (int d = 0; d < docSlots.length; d++) {
            // Four slots in five hold nothing, which is well past the coverage the policy asks for if the
            // nulls are counted against it.
            docSlots[d] = new BytesRef[] { d % 5 == 0 ? new BytesRef(terms[(d / 5) % terms.length]) : null };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected null slots", metadata.hasNullSlots());
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEquals("one ordinal per distinct term", terms.length, dictionaryOf(metadata).dictionarySize());
            assertFalse("nothing should have escaped", dictionaryOf(metadata).hasEscapes());
            for (int d = 0; d < docSlots.length; d++) {
                assertEquals("doc [" + d + "]", docSlots[d][0], reader.valueAt(reader.firstValueAddress(d)));
            }
        });
    }

    /**
     * What the ordinal space is, stated rather than assumed. Several places size a table over the terms and
     * rely on the escape marker landing one past its end — {@code ordinalMap} on the merge path turns an
     * escape away by letting it index off the end of an array sized for the terms. That only works while the
     * reserved ordinals sit exactly where they do, and nothing about the arithmetic says so out loud.
     */
    public void testTheOrdinalSpaceIsWhatEveryTableIsSizedAgainst() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            docSlots[d] = new BytesRef[] { switch (d % 11) {
                // Rare enough to escape a dictionary built from what the column repeats.
                case 5 -> new BytesRef("escaped-" + d);
                case 7 -> null;
                default -> new BytesRef(terms[d % terms.length]);
            } };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
            final DictionaryStringColumnReader column = (DictionaryStringColumnReader) reader;
            assertTrue("expected values to have escaped", dictionary.hasEscapes());
            assertTrue("expected null slots", metadata.hasNullSlots());

            // A null sorts below every term, and the escape marker sits one past the last of them, so the
            // terms are exactly the ordinals in between and a table sized over them ends at the marker.
            assertTrue(
                "the null is below the first term",
                StringColumnMetadata.Dictionary.NULL_ORDINAL < StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL
            );
            assertEquals(
                "the escape marker is one past the last term",
                dictionary.dictionarySize() + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL,
                dictionary.escapeOrdinal()
            );
            assertEquals("and the reader agrees", dictionary.escapeOrdinal(), column.escapeOrdinal());

            // Every ordinal the column actually stores is a term's, the null's, or the marker's - nothing else.
            int nulls = 0;
            int escapes = 0;
            int named = 0;
            for (int d = 0; d < docSlots.length; d++) {
                final int ordinal = column.ordinalAt(reader.firstValueAddress(d));
                final BytesRef value = reader.valueAt(reader.firstValueAddress(d));
                if (ordinal == StringColumnMetadata.Dictionary.NULL_ORDINAL) {
                    assertNull("doc [" + d + "] takes the null ordinal", value);
                    nulls++;
                } else if (ordinal == dictionary.escapeOrdinal()) {
                    assertNotNull("doc [" + d + "] escaped", value);
                    escapes++;
                } else {
                    assertTrue(
                        "doc [" + d + "] ordinal " + ordinal + " is in term space",
                        ordinal >= StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL && ordinal < dictionary.escapeOrdinal()
                    );
                    assertEquals("doc [" + d + "] resolves through its term", value, column.termAt(ordinal, new BytesRef()));
                    named++;
                }
                assertEquals("doc [" + d + "]", docSlots[d][0], value);
            }
            assertEquals("every slot accounted for", docSlots.length, nulls + escapes + named);
            assertThat("some slot took each of the three", nulls, greaterThan(0));
            assertThat("some slot escaped", escapes, greaterThan(0));
            assertThat("some slot was named", named, greaterThan(0));
            assertEquals("the escape count is what the column recorded", escapes, (int) reader.escapeCount());
            assertEquals("the null count is what the column recorded", nulls, (int) reader.numNullSlots());
        });
    }

    /**
     * The survey's term table cannot hold a value longer than 32766 bytes, so such a value is never given an ordinal. It has to
     * escape and read back whole. That is the longest value the table takes and the shortest it cannot.
     */
    public void testValuesLongerThanTheTermTableCanHoldEscape() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final int longestTerm = 32_766;
        final BytesRef atLimit = new BytesRef("a".repeat(longestTerm));
        final BytesRef justOver = new BytesRef("b".repeat(longestTerm + 1));
        final BytesRef wellOver = new BytesRef("c".repeat(40_000));
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            docSlots[d] = new BytesRef[] { switch (d % 11) {
                case 3 -> atLimit;
                case 5 -> justOver;
                case 7 -> wellOver;
                default -> new BytesRef(terms[d % terms.length]);
            } };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
            final DictionaryStringColumnReader column = (DictionaryStringColumnReader) reader;
            assertTrue("expected the long values to have escaped", dictionary.hasEscapes());
            for (int d = 0; d < docSlots.length; d++) {
                final BytesRef value = reader.valueAt(reader.firstValueAddress(d));
                assertEquals("doc [" + d + "]", docSlots[d][0], value);
                if (docSlots[d][0].length > longestTerm) {
                    assertEquals(
                        "doc [" + d + "] is too long for the table, so it escapes",
                        dictionary.escapeOrdinal(),
                        column.ordinalAt(reader.firstValueAddress(d))
                    );
                }
            }
        });
    }

    /** Nothing repeats, so there is no vocabulary and the values are stored as they are. */
    public void testAllDistinctValuesStayPlain() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(200, 1500)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("id-" + d);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /** A term seen once is turned away by the survey, so its value escapes rather than taking an ordinal. */
    public void testOneUnrepeatedValueEscapes() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(300, 900)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        docValues[between(0, docValues.length - 1)] = new BytesRef("seen-exactly-once");
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertTrue("the lone value escaped", dictionaryOf(metadata).hasEscapes());
            assertEquals("one escape", 1L, dictionaryOf(metadata).escapes().numValues());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /**
     * A head of repeated terms over a long tail seen once each. The head takes ordinals and the tail
     * escapes, which is the shape most real columns have.
     */
    public void testHeadTakesOrdinalsAndTailEscapes() throws IOException {
        final String[] head = { "alpha", "bravo", "charlie", "delta" };
        final List<BytesRef> values = new ArrayList<>();
        for (int i = 0; i < 4000; i++) {
            values.add(new BytesRef(head[i % head.length]));
        }
        for (int i = 0; i < 400; i++) {
            values.add(new BytesRef("rare-" + i));
        }
        java.util.Collections.shuffle(values, random());
        final BytesRef[] docValues = values.toArray(BytesRef[]::new);
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEquals("the head is the dictionary", head.length, dictionaryOf(metadata).dictionarySize());
            assertEquals("the tail escaped", 400L, dictionaryOf(metadata).escapes().numValues());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /**
     * Escapes far apart, so a value is reached from a rank-table entry several blocks back and the count
     * of escapes between has to be right.
     */
    public void testEscapesSpreadAcrossManyBlocks() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(2000, 5000)];
        for (int d = 0; d < docValues.length; d++) {
            // Roughly one in three hundred is unique, so most blocks hold no escape at all.
            docValues[d] = d % 300 == 7 ? new BytesRef("unique-" + d) : new BytesRef(d % 2 == 0 ? "on" : "off");
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertTrue("some values escaped", dictionaryOf(metadata).hasEscapes());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /** Every value escaping is the degenerate case: the rank of one is its own position. */
    public void testEscapesInEveryPosition() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(300, 800)];
        for (int d = 0; d < docValues.length; d++) {
            // Two terms carry the dictionary; everything else is distinct and escapes.
            docValues[d] = d % 50 == 0 ? new BytesRef(d % 100 == 0 ? "yes" : "no") : new BytesRef("x-" + d);
        }
        withDictionary(docValues, (metadata, reader) -> assertEveryValueReadsBack(docValues, reader));
    }

    /** A column that escapes nothing writes no escape stream and no rank table. */
    public void testNoEscapesWritesNoExceptions() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO" };
        final BytesRef[] docValues = new BytesRef[between(300, 900)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertFalse("nothing escaped", dictionaryOf(metadata).hasEscapes());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /** A dictionary as large as the values it stands in for has bought nothing, so it is not written. */
    public void testDictionaryTooLargeAgainstTheColumnIsRefused() throws IOException {
        // Every term appears twice, so the vocabulary is complete, but it is half the column's bytes.
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("value-" + (d / 2));
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /** Documents without a value are skipped by the iterator, so their absence does not shift an ordinal. */
    public void testGapsAmongDictionaryValues() throws IOException {
        final String[] terms = { "red", "green", "blue" };
        final BytesRef[] docValues = new BytesRef[between(400, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = randomBoolean() ? null : new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> { assertEveryValueReadsBack(docValues, reader); });
    }

    /** Values of no bytes are terms like any other, and repeat like any other. */
    public void testEmptyValuesAreTerms() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(400, 1200)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(d % 3 == 0 ? "" : (d % 3 == 1 ? "yes" : "no"));
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /** What a dictionary column records about itself survives the round trip through its metadata. */
    public void testMetadataRoundTrip() throws IOException {
        final String[] terms = { "GET", "POST", "PUT" };
        final BytesRef[] docValues = new BytesRef[between(300, 1200)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            final StringColumnMetadata read = roundTrip(metadata, docValues.length);
            assertEquals("layout", metadata.layout(), read.layout());
            assertEquals("dictionary size", dictionaryOf(metadata).dictionarySize(), dictionaryOf(read).dictionarySize());
            assertEquals("dictionary terms", dictionaryOf(metadata).dictionary().numValues(), dictionaryOf(read).dictionary().numValues());
            assertEquals("ordinals", dictionaryOf(metadata).ordinals().numValues(), dictionaryOf(read).ordinals().numValues());
            assertEquals("numValues", metadata.numValues(), read.numValues());
            assertEquals("escapes", dictionaryOf(metadata).escapes().numValues(), dictionaryOf(read).escapes().numValues());
        });
    }

    /** The same, over a column that escaped values, so the rank table is written and read too. */
    public void testMetadataRoundTripWithEscapes() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(500, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 40 == 3 ? new BytesRef("rare-" + d) : new BytesRef(d % 2 == 0 ? "up" : "down");
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertTrue("some values escaped", dictionaryOf(metadata).hasEscapes());
            final StringColumnMetadata read = roundTrip(metadata, docValues.length);
            assertEquals("escapes", dictionaryOf(metadata).escapes().numValues(), dictionaryOf(read).escapes().numValues());
            assertEquals(
                "rank table length",
                dictionaryOf(metadata).escapeRanks().dataLength(),
                dictionaryOf(read).escapeRanks().dataLength()
            );
            assertEquals(
                "rank table offset",
                dictionaryOf(metadata).escapeRanks().dataOffset(),
                dictionaryOf(read).escapeRanks().dataOffset()
            );
        });
    }

    private static StringColumnMetadata roundTrip(final StringColumnMetadata metadata, final int maxDoc) throws IOException {
        final FormatVersion version = ColumnarTestUtils.writeVersionFor(metadata.hasNullSlots());
        final byte[] buffer = new byte[1 << 16];
        final org.apache.lucene.store.ByteArrayDataOutput out = new org.apache.lucene.store.ByteArrayDataOutput(buffer);
        metadata.writeTo(out, version);
        final org.apache.lucene.store.ByteArrayDataInput in = new org.apache.lucene.store.ByteArrayDataInput(buffer, 0, out.getPosition());
        return StringColumnMetadata.readFrom(in, Math.max(maxDoc, 1), version);
    }

    /** A dictionary column's summary terms are its dictionary, so only the counts are stored beside it. */
    // NOTE: the two quotas can admit the same number of terms and not the same terms, so a record that is
    // the same size as the dictionary is not the dictionary and has to carry its own terms to disk.
    public void testARecordTheSizeOfTheDictionaryStillCarriesItsOwnTerms() throws IOException {
        final BytesRef rare = new BytesRef("a");
        final BytesRef common = new BytesRef("t".repeat(200));
        final BytesRef[] docValues = new BytesRef[101];
        docValues[0] = rare;
        for (int d = 1; d < docValues.length; d++) {
            docValues[d] = common;
        }
        // Both are given 200 bytes to spend, the dictionary through the share of a 20,001 byte column. That
        // buys the dictionary the term held a hundred times and buys the record the one byte term ahead of
        // it, which then leaves no room for the other. The cap is larger so the survey holds both.
        final StringColumnOptions options = new StringColumnOptions(
            new DictionaryPolicy(4096, 0.5, 0.01),
            SummaryPolicy.sized(200),
            ChunkCodec.ZSTD,
            StringColumnOptions.DEFAULT_SIZES,
            StringColumnOptions.DEFAULT_SINGLE_VALUED,
            StringColumnOptions.DEFAULT_ENABLE_SKIP_INDEX,
            StringColumnOptions.DEFAULT_ENABLE_PLAIN_SKIP_INDEX
        );
        withColumn(singleValued(docValues), options, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEquals("the term held a hundred times", 1, reader.dictionarySize());
            assertNotNull("the record could not lean on the dictionary", metadata.summary().terms());

            final List<BytesRef> summaryTerms = new ArrayList<>();
            final List<Long> counts = new ArrayList<>();
            reader.readSummary(summaryTerms, counts);
            assertEquals(List.of(rare), summaryTerms);
            assertEquals(List.of(1L), counts);

            final ColumnIterator iterator = reader.iterator();
            for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
                assertEquals("value at doc " + doc, docValues[doc], reader.valueAt(reader.firstValueAddress(iterator.rank())));
            }
        });
    }

    // NOTE: a null is named by an ordinal of its own whatever the layout, so it is not a value a dictionary
    // has to name. Recording every slot instead would make a merge read a coverage a flush never computed.
    public void testNullSlotsAreNotValuesTheCountsAreAShareOf() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[600][];
        final String[] terms = { "DEBUG", "ERROR", "INFO" };
        int named = 0;
        for (int d = 0; d < docSlots.length; d++) {
            docSlots[d] = d % 3 == 0 ? new BytesRef[] { null } : new BytesRef[] { new BytesRef(terms[d % terms.length]) };
            named += d % 3 == 0 ? 0 : 1;
        }
        final int namedValues = named;
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("kept a summary", reader.hasSummary());
            assertEquals("the values a dictionary has to name, nulls aside", namedValues, reader.summaryValues());
        });
    }

    public void testDictionaryColumnKeepsASummary() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO" };
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertTrue("kept a summary", reader.hasSummary());
            assertNull("terms are the dictionary", metadata.summary().terms());
            assertEquals("values the counts are a share of", docValues.length, reader.summaryValues());
            final List<BytesRef> summaryTerms = new ArrayList<>();
            final List<Long> counts = new ArrayList<>();
            reader.readSummary(summaryTerms, counts);
            assertEquals("one count per term", terms.length, summaryTerms.size());
            assertEquals(summaryTerms.size(), counts.size());
            long total = 0;
            for (Long count : counts) {
                total += count;
            }
            // Counts are the survey's, so lower bounds: they never claim more than the column holds.
            assertThat("counts never overstate", total, lessThanOrEqualTo((long) docValues.length));
        });
    }

    /**
     * A column that stayed plain keeps a summary too. The survey already ran, and the segment this one is
     * merged into may well be worth a dictionary even where this one was not.
     */
    public void testPlainColumnKeepsASummary() throws IOException {
        // Every term twice, so the vocabulary is complete but too large a share of the column to keep.
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("value-" + (d / 2));
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
            assertTrue("kept a summary anyway", reader.hasSummary());
            assertNotNull("a plain column writes its summary terms", metadata.summary().terms());
            final List<BytesRef> summaryTerms = new ArrayList<>();
            final List<Long> counts = new ArrayList<>();
            reader.readSummary(summaryTerms, counts);
            assertEquals("one count per term", summaryTerms.size(), counts.size());
            assertThat("found the repeated terms", summaryTerms.size(), greaterThan(0));
        });
    }

    // NOTE: a column whose values are all distinct names none of them, and still summarises them: whether they
    // repeat is a question about the other segments, which only the merge can answer.
    public void testAllDistinctValuesKeepASummary() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(200, 800)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("id-" + d);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertTrue("summarised for the merge", reader.hasSummary());
            assertTrue("with its terms", reader.hasSummaryTerms());
        });
    }

    public void testTermsPastTheCapAreStillRecorded() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(200, 800)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("id-" + d);
        }
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(64, 0.5, 0.2),
            (metadata, reader) -> {
                assertTrue("recorded what a dictionary could reach", reader.hasSummary());
                assertTrue("and the terms a later merge would read", reader.hasSummaryTerms());
            }
        );
    }

    public void testNamesEveryValueWhenNothingEscapes() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO" };
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertFalse("nothing escaped", dictionaryOf(metadata).hasEscapes());
            assertTrue(reader.namesEveryValue());
        });
    }

    /** Escaped values are named by the summary, whose counts then cover every value. */
    public void testNamesEveryValueWhenEscapedValuesAreInTheSummary() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final BytesRef[] docValues = new BytesRef[between(400, 1200)];
        for (int d = 0; d < docValues.length; d++) {
            // Rare enough to escape a dictionary built from what the column repeats.
            docValues[d] = d % 11 == 5 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected values to have escaped", dictionaryOf(metadata).hasEscapes());
            assertTrue("the summary carries the terms the dictionary does not", reader.hasSummaryTerms());
            for (String term : termsOf(reader.dictionaryTerms())) {
                assertFalse("an escaped value is not in the dictionary: " + term, term.startsWith("escaped-"));
            }
            assertTrue(reader.namesEveryValue());
        });
    }

    /** A plain column's summary holds every term, so its counts cover every value. */
    public void testNamesEveryValueWhenThePlainSummaryCountsEveryValue() throws IOException {
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("value-" + (d / 2));
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
            assertTrue("the proof reads the summary's terms", reader.hasSummaryTerms());
            assertTrue(reader.namesEveryValue());
        });
    }

    /**
     * A column with null slots is written in a version older than the one that records the proof, because the integration
     * drops nulls from every index that records it. Nothing is recorded for its summary, so it is not proven.
     */
    public void testNamesNoValueFromASummaryOfAColumnWithNullSlots() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[600][];
        for (int d = 0; d < docSlots.length; d++) {
            // Every term twice, so the column stays plain and its summary holds them all.
            docSlots[d] = d % 3 == 0 ? new BytesRef[] { new BytesRef("value-" + (d / 6)) } : new BytesRef[] { null };
        }
        withColumn(
            docSlots,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(64, 0.5, 0.2),
            (metadata, reader) -> {
                assertTrue("expected null slots", metadata.hasNullSlots());
                assertTrue("the summary holds the terms", reader.hasSummaryTerms());
                assertFalse("but its version recorded no proof", reader.namesEveryValue());
            }
        );
    }

    /** A column holding no value has nothing to name, so nothing is missing. */
    public void testNamesEveryValueWhenEverySlotIsNull() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[100][];
        for (int d = 0; d < docSlots.length; d++) {
            docSlots[d] = new BytesRef[] { null };
        }
        withColumn(
            docSlots,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(64, 0.5, 0.2),
            (m, r) -> {
                assertTrue("expected null slots", m.hasNullSlots());
                assertTrue(r.namesEveryValue());
            }
        );
    }

    /** With no summary to fall back on, a dictionary that left no value to escape is the whole proof. */
    public void testNamesEveryValueFromTheDictionaryAloneWithNoSummary() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO" };
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withColumn(singleValued(docValues), optionsFor(ROOMY, SummaryPolicy.NONE), (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertFalse("nothing escaped", dictionaryOf(metadata).hasEscapes());
            assertFalse("and there is no summary", reader.hasSummary());
            assertTrue(reader.namesEveryValue());
        });
    }

    /**
     * Documents of several slots, with repeats inside one, are counted by slot, so the summary's counts add up to the
     * slots. A null slot is no value, so no summary term stands for one.
     */
    public void testNamesEveryValueOfAMultiValuedColumn() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[600][];
        for (int d = 0; d < docSlots.length; d++) {
            final BytesRef own = new BytesRef("value-" + (d / 2));
            docSlots[d] = new BytesRef[] { own, own, new BytesRef("common") };
        }
        withColumn(
            docSlots,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(64, 0.5, 0.2),
            (m, r) -> {
                assertEquals("layout", StringColumnLayout.PLAIN, m.layout());
                assertTrue("a slot a value, so each of the repeats is counted", r.namesEveryValue());
                final List<String> expected = new ArrayList<>();
                for (int i = 0; i < 300; i++) {
                    expected.add("value-" + i);
                }
                expected.add("common");
                Collections.sort(expected);
                assertEquals(expected, termsOf(r.summaryTerms()));
            }
        );
    }

    public void testSummaryTermsOfAMultiValuedColumnWithNullSlotsAreOnlyValues() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[600][];
        for (int d = 0; d < docSlots.length; d++) {
            final BytesRef own = new BytesRef("value-" + (d / 2));
            docSlots[d] = new BytesRef[] { own, null, own, null };
        }
        withColumn(
            docSlots,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            new DictionaryPolicy(64, 0.5, 0.2),
            (m, r) -> {
                assertTrue("expected null slots", m.hasNullSlots());
                final List<String> terms = termsOf(r.summaryTerms());
                assertEquals("the summary was taken over the non-null values", 600 * 2L, r.summaryValues());
                assertEquals(300, terms.size());
                for (String term : terms) {
                    assertTrue("a null is not a term: [" + term + "]", term.startsWith("value-"));
                }
            }
        );
    }

    /**
     * A caller bisects these lists, so they must sort as bytes. These sort differently as Strings: the supplementary
     * character is the greater of the two as UTF-8 bytes and the lesser as UTF-16 code units.
     */
    public void testTermListsAreInByteOrder() throws IOException {
        final String[] terms = { "a", "a\u0000b", "ab", "abc", "\uFF5A", "\uD83D\uDE00" };
        final List<String> byBytes = new ArrayList<>(List.of(terms));
        byBytes.sort((x, y) -> new BytesRef(x).compareTo(new BytesRef(y)));
        final List<String> byChars = new ArrayList<>(List.of(terms));
        Collections.sort(byChars);
        assertNotEquals("the example has to tell the orders apart", byChars, byBytes);

        final BytesRef[] plain = new BytesRef[terms.length * 2];
        for (int d = 0; d < plain.length; d++) {
            plain[d] = new BytesRef(terms[d / 2]);
        }
        // A dictionary of a byte holds none of the terms, so the column stays plain and the summary names them.
        withColumn(singleValued(plain), optionsFor(new DictionaryPolicy(1, 0.5, 0.2), StringColumnOptions.DEFAULT_SUMMARY), (m, r) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, m.layout());
            assertEquals(byBytes, termsOf(r.summaryTerms()));
        });

        final BytesRef[] repeated = new BytesRef[terms.length * 100];
        for (int d = 0; d < repeated.length; d++) {
            repeated[d] = new BytesRef(terms[d % terms.length]);
        }
        withColumn(singleValued(repeated), optionsFor(ROOMY, SummaryPolicy.NONE), (m, r) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, m.layout());
            assertEquals(byBytes, termsOf(r.dictionaryTerms()));
        });
    }

    /** As for the dictionary's, a summary's terms held from one reader survive reads through another. */
    public void testSummaryTermsDoNotShareABufferBetweenCalls() throws IOException {
        final int distinct = 2000;
        // About 60 KB of terms, past the 32 KiB a chunk holds, each held twice so a plain column's summary names it.
        final BytesRef[] docValues = new BytesRef[distinct * 2];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(String.format(Locale.ROOT, "term-%05d-%s", d / 2, "x".repeat(20)));
        }
        withColumn(
            singleValued(docValues),
            optionsFor(new DictionaryPolicy(64, 0.5, 0.2), SummaryPolicy.sized(1 << 20)),
            (metadata, reader) -> {
                assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
                final ValueStream.Reader first = reader.summaryTerms();
                final ValueStream.Reader second = reader.summaryTerms();
                assertNotSame(first, second);
                assertEquals(distinct, first.numValues());
                final BytesRef held = new BytesRef();
                first.get(0, held);
                final String expected = held.utf8ToString();
                second.get(distinct - 1, new BytesRef());
                assertEquals("a read through another reader changed a term held from this one", expected, held.utf8ToString());
            }
        );
    }

    private static List<String> termsOf(ValueStream.Reader list) throws IOException {
        assertNotNull(list);
        final List<String> terms = new ArrayList<>();
        final BytesRef term = new BytesRef();
        for (long i = 0; i < list.numValues(); i++) {
            list.get(i, term);
            terms.add(term.utf8ToString());
        }
        return terms;
    }

    public void testDictionaryTermsAreTheDictionarysTermsInOrder() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO" };
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            final ValueStream.Reader list = reader.dictionaryTerms();
            assertNotNull(list);
            assertEquals(terms.length, list.numValues());
            final BytesRef term = new BytesRef();
            for (int i = 0; i < terms.length; i++) {
                list.get(i, term);
                assertEquals(terms[i], term.utf8ToString());
            }
        });
    }

    /**
     * The dictionary spans several chunks read through one reused buffer, so held terms from the list and from the
     * column must each survive reads through the other.
     */
    public void testDictionaryTermsDoNotShareABufferWithTheColumn() throws IOException {
        final int distinct = 2000;
        // About 60 KB of dictionary, past the 32 KiB a chunk holds, with every term held twice so the dictionary admits it.
        final BytesRef[] docValues = new BytesRef[distinct * 2];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(String.format(Locale.ROOT, "term-%05d-%s", d / 2, "x".repeat(20)));
        }
        final String first = docValues[0].utf8ToString();
        final String last = docValues[docValues.length - 1].utf8ToString();
        withColumn(
            singleValued(docValues),
            optionsFor(new DictionaryPolicy(512 * 1024, 0.5, 1.0), SummaryPolicy.NONE),
            (metadata, reader) -> {
                assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
                final ValueStream.Reader list = reader.dictionaryTerms();
                assertEquals(distinct, list.numValues());

                // A term held from the list, then the column reads a term from the far end of the dictionary.
                final BytesRef held = new BytesRef();
                list.get(0, held);
                assertEquals(first, held.utf8ToString());
                assertEquals(last, reader.valueAt(docValues.length - 1).utf8ToString());
                assertEquals("the column's read changed a term held from the list", first, held.utf8ToString());

                // A value the column returned, then the list reads a term from the other end.
                final BytesRef fromColumn = reader.valueAt(docValues.length - 1);
                list.get(0, new BytesRef());
                reader.dictionaryTerms().get(0, new BytesRef());
                assertEquals("a read through the list changed a value the column returned", last, fromColumn.utf8ToString());
            }
        );
    }

    public void testDictionaryTermsOpensAReaderPerCall() throws IOException {
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("term-" + (d % 3));
        }
        withDictionary(docValues, (metadata, reader) -> assertNotSame(reader.dictionaryTerms(), reader.dictionaryTerms()));
    }

    /** A dictionary column's summary may name terms the dictionary names too, so the two lists can overlap. */
    public void testTheTwoListsCanNameTheSameTerm() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 11 == 5 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        withColumn(singleValued(docValues), optionsFor(ROOMY, StringColumnOptions.DEFAULT_SUMMARY), (metadata, reader) -> {
            assertTrue("expected values to have escaped", dictionaryOf(metadata).hasEscapes());
            final List<String> dictionary = new ArrayList<>();
            final BytesRef term = new BytesRef();
            final ValueStream.Reader dictionaryList = reader.dictionaryTerms();
            for (long i = 0; i < dictionaryList.numValues(); i++) {
                dictionaryList.get(i, term);
                dictionary.add(term.utf8ToString());
            }
            final ValueStream.Reader summaryList = reader.summaryTerms();
            assertNotNull(summaryList);
            boolean overlap = false;
            for (long i = 0; i < summaryList.numValues(); i++) {
                summaryList.get(i, term);
                overlap |= dictionary.contains(term.utf8ToString());
            }
            assertTrue("the summary repeats a term the dictionary names", overlap);
        });
    }

    /** The recorded proof is whether the counts the summary holds add up to the values it was taken over. */
    public void testTheRecordedProofIsWhetherTheCountsAddUp() throws IOException {
        withDictionary(everyTermTwice(300), (metadata, reader) -> {
            final List<BytesRef> terms = new ArrayList<>();
            final List<Long> counts = new ArrayList<>();
            reader.readSummary(terms, counts);
            assertEquals("every value of the column is counted once", 600L, counts.stream().mapToLong(Long::longValue).sum());
            assertTrue(metadata.summary().countsEveryValue());
        });
        withColumn(singleValued(everyTermTwice(400)), optionsFor(new DictionaryPolicy(64, 0.5, 0.2), SummaryPolicy.sized(64)), (m, r) -> {
            final List<BytesRef> terms = new ArrayList<>();
            final List<Long> counts = new ArrayList<>();
            r.readSummary(terms, counts);
            assertThat("the truncated summary counts fewer values", counts.stream().mapToLong(Long::longValue).sum(), lessThan(800L));
            assertFalse(m.summary().countsEveryValue());
        });
    }

    public void testDictionaryTermsAreNullOnAPlainColumn() throws IOException {
        withDictionary(everyTermTwice(300), (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
            assertNull(reader.dictionaryTerms());
        });
    }

    public void testSummaryTermsOfAPlainColumnAreItsTermsInOrder() throws IOException {
        final int distinct = 300;
        withDictionary(everyTermTwice(distinct), (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, metadata.layout());
            final ValueStream.Reader list = reader.summaryTerms();
            assertNotNull(list);
            final List<String> expected = new ArrayList<>();
            for (int i = 0; i < distinct; i++) {
                expected.add("value-" + i);
            }
            Collections.sort(expected);
            assertEquals(expected.size(), list.numValues());
            final BytesRef term = new BytesRef();
            for (int i = 0; i < expected.size(); i++) {
                list.get(i, term);
                assertEquals(expected.get(i), term.utf8ToString());
            }
        });
    }

    public void testSummaryTermsAreNullWhenNoSummaryIsKept() throws IOException {
        withColumn(singleValued(everyTermTwice(300)), optionsFor(ROOMY, SummaryPolicy.NONE), (metadata, reader) -> {
            assertFalse(reader.hasSummaryTerms());
            assertNull(reader.summaryTerms());
        });
    }

    /** A dictionary naming every value is its own summary. */
    public void testSummaryTermsAreNullWhenTheDictionaryIsTheSummary() throws IOException {
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("term-" + (d % 3));
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertNull(reader.summaryTerms());
        });
    }

    /** A summary too small to hold every term leaves counts that fall short of the values, so nothing is proven. */
    public void testDoesNotNameEveryValueWhenTheSummaryIsTruncated() throws IOException {
        withColumn(singleValued(everyTermTwice(400)), optionsFor(new DictionaryPolicy(64, 0.5, 0.2), SummaryPolicy.sized(64)), (m, r) -> {
            assertEquals("layout", StringColumnLayout.PLAIN, m.layout());
            assertTrue("the summary exists, so a false answer is the counts falling short", r.hasSummaryTerms());
            assertFalse(r.namesEveryValue());
        });
    }

    public void testDoesNotNameEveryValueWhenValuesEscapedAndThereIsNoSummary() throws IOException {
        final String[] terms = { "DEBUG", "ERROR", "INFO", "TRACE", "WARN" };
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 11 == 5 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        withColumn(singleValued(docValues), optionsFor(ROOMY, SummaryPolicy.NONE), (metadata, reader) -> {
            assertTrue("expected values to have escaped", dictionaryOf(metadata).hasEscapes());
            assertFalse(reader.hasSummaryTerms());
            assertFalse(reader.namesEveryValue());
        });
    }

    /** {@code distinct} terms, each held by two documents, so a plain column's summary can count every value. */
    private static BytesRef[] everyTermTwice(int distinct) {
        final BytesRef[] docValues = new BytesRef[distinct * 2];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("value-" + (d / 2));
        }
        return docValues;
    }

    private static StringColumnOptions optionsFor(DictionaryPolicy dictionaryPolicy, SummaryPolicy summaryPolicy) {
        return new StringColumnOptions(
            dictionaryPolicy,
            summaryPolicy,
            ChunkCodec.ZSTD,
            StringColumnOptions.DEFAULT_SIZES,
            StringColumnOptions.DEFAULT_SINGLE_VALUED,
            StringColumnOptions.DEFAULT_ENABLE_SKIP_INDEX,
            StringColumnOptions.DEFAULT_ENABLE_PLAIN_SKIP_INDEX
        );
    }

    /** What a column recorded of its survey survives the round trip through its metadata. */
    public void testSummaryRoundTrip() throws IOException {
        final BytesRef[] docValues = new BytesRef[800];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 40 == 3 ? new BytesRef("rare-" + d) : new BytesRef(d % 2 == 0 ? "up" : "down");
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertTrue("kept a summary", metadata.hasSummary());
            final StringColumnMetadata read = roundTrip(metadata, docValues.length);
            assertTrue("summary survives", read.hasSummary());
            assertEquals("counts offset", metadata.summary().countsOffset(), read.summary().countsOffset());
            assertEquals("counts length", metadata.summary().countsLength(), read.summary().countsLength());
            assertEquals("values", metadata.summary().numValues(), read.summary().numValues());
        });
    }

    /**
     * Escapes at the positions a rank is counted from: the first value, exactly on a block boundary, just
     * either side of one, and the last. An off-by-one in the base or the count between shows up here and
     * nowhere else.
     */
    public void testEscapesAtBlockBoundaries() throws IOException {
        final int block = StringColumnOptions.DEFAULT_ESCAPE_RANK_BLOCK_SIZE;
        final int size = block * 4;
        final int[] escapeAt = { 0, 1, block - 1, block, block + 1, 2 * block, size - 1 };
        final BytesRef[] docValues = withEscapesAt(size, escapeAt);
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEquals("one escape per position", escapeAt.length, (int) dictionaryOf(metadata).escapes().numValues());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /**
     * Escaped values resolved out of the order they are stored in. Where an escaped value's bytes are is
     * counted forward from the value answered before it when that one is nearer, and from the start of its
     * block otherwise, so asking for an address below the last one is the only thing that takes the second
     * path. A miscount there returns another value's bytes rather than failing, which is the kind of wrong
     * nothing downstream would notice.
     */
    public void testEscapesResolvedOutOfOrder() throws IOException {
        final int block = StringColumnOptions.DEFAULT_ESCAPE_RANK_BLOCK_SIZE;
        final int size = block * 4;
        final int[] escapeAt = { 3, block - 2, block + 5, 2 * block + 1, 3 * block, size - 2 };
        final BytesRef[] docValues = withEscapesAt(size, escapeAt);
        withDictionary(docValues, (metadata, reader) -> {
            final DictionaryStringColumnReader dictionary = (DictionaryStringColumnReader) reader;
            final BytesRef scratch = new BytesRef();
            // Every document has a value here, so a document's rank is its value's address.
            final List<Integer> descending = new ArrayList<>();
            for (int at : escapeAt) {
                descending.add(at);
            }
            Collections.reverse(descending);
            for (int at : descending) {
                assertEquals(
                    "escape at " + at + " resolved descending",
                    docValues[at].utf8ToString(),
                    dictionary.resolveEscape(reader.firstValueAddress(at), scratch).utf8ToString()
                );
            }
            // And interleaved, so the cursor sits behind the address as often as ahead of it.
            for (int i = 0; i < escapeAt.length; i++) {
                final int at = escapeAt[i % 2 == 0 ? escapeAt.length - 1 - i / 2 : i / 2];
                assertEquals(
                    "escape at " + at + " resolved out of order",
                    docValues[at].utf8ToString(),
                    dictionary.resolveEscape(reader.firstValueAddress(at), scratch).utf8ToString()
                );
            }
            // Asking twice for the same address must not move the answer either.
            for (int at : escapeAt) {
                dictionary.resolveEscape(reader.firstValueAddress(at), scratch);
                assertEquals(
                    "escape at " + at + " resolved twice",
                    docValues[at].utf8ToString(),
                    dictionary.resolveEscape(reader.firstValueAddress(at), scratch).utf8ToString()
                );
            }
        });
    }

    /** Every value in one block escaping, so a later block's base is offset by a whole block of them. */
    public void testAWholeBlockEscapes() throws IOException {
        final int block = StringColumnOptions.DEFAULT_ESCAPE_RANK_BLOCK_SIZE;
        final int size = block * 3;
        final int[] escapeAt = new int[block];
        for (int i = 0; i < block; i++) {
            escapeAt[i] = block + i;
        }
        final BytesRef[] docValues = withEscapesAt(size, escapeAt);
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /** A dictionary of one term: the escape marker is ordinal one, the narrowest it can be. */
    public void testDictionaryOfOneTerm() throws IOException {
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 40 == 7 ? new BytesRef("odd-" + d) : new BytesRef("same");
        }
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("layout", StringColumnLayout.DICTIONARY, metadata.layout());
            assertEquals("one term", 1, dictionaryOf(metadata).dictionarySize());
            assertEveryValueReadsBack(docValues, reader);
        });
    }

    /**
     * Dictionary sizes either side of a byte: the escape marker is one past the last ordinal, so at 255
     * terms it is the first value that no longer fits where every ordinal did.
     */
    public void testDictionarySizesAroundAByte() throws IOException {
        for (int terms : new int[] { 254, 255, 256, 257 }) {
            // Enough values per term that the whole vocabulary fits the budget a column of this size allows.
            final BytesRef[] docValues = new BytesRef[terms * 20];
            for (int d = 0; d < docValues.length; d++) {
                docValues[d] = new BytesRef("t" + (d % terms));
            }
            withDictionary(docValues, (metadata, reader) -> {
                assertEquals("layout at " + terms + " terms", StringColumnLayout.DICTIONARY, metadata.layout());
                assertEquals("dictionary size", terms, dictionaryOf(metadata).dictionarySize());
                assertEveryValueReadsBack(docValues, reader);
            });
        }
    }

    /** A column of {@code size} values over a few repeated terms, with a value seen once at each given position. */
    private static BytesRef[] withEscapesAt(int size, int[] positions) {
        final String[] terms = { "alpha", "bravo", "charlie", "delta" };
        final BytesRef[] docValues = new BytesRef[size];
        for (int d = 0; d < size; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        for (int at : positions) {
            docValues[at] = new BytesRef("escape-" + at);
        }
        return docValues;
    }

    /**
     * A multi-valued column that takes the dictionary. How a document's slots are found is decided apart from
     * how its values are named, so both have to hold at once: the ordinals address slots one-for-one while the
     * value-address table addresses documents, and a null slot is named like any other value while the
     * null-slot table is what still tells it from the empty term beside it.
     */
    public void testMultiValuedColumnTakesTheDictionary() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie", "" };
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            final BytesRef[] slots = new BytesRef[between(1, 5)];
            for (int s = 0; s < slots.length; s++) {
                // A null now and then, and a value the dictionary will not name now and then, so the two
                // ways a slot leaves the ordinals both happen alongside multi-valued documents.
                if (slots.length > 1 && d % 11 == s) {
                    continue;
                }
                slots[s] = d % 17 == s ? new BytesRef("escape-" + d + "-" + s) : new BytesRef(terms[(d + s) % terms.length]);
            }
            if (slots.length == 1 && slots[0] == null) {
                slots[0] = new BytesRef(terms[d % terms.length]);
            }
            docSlots[d] = slots;
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected a dictionary", reader.hasDictionary());
            assertTrue("expected a multi-valued column", metadata.multiValued());
            assertEquals("numValues counts slots", numValues(docSlots), reader.numValues());
            assertEquals("null slots recorded", numNullSlots(docSlots), metadata.numNullSlots());

            final ColumnIterator iterator = reader.iterator();
            int seen = 0;
            for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
                final int rank = iterator.rank();
                assertEquals("slot count at doc " + doc, docSlots[doc].length, reader.valueCount(rank));
                final long first = reader.firstValueAddress(rank);
                for (int slot = 0; slot < docSlots[doc].length; slot++) {
                    final long address = first + slot;
                    if (docSlots[doc][slot] == null) {
                        assertTrue("doc " + doc + " slot " + slot + " is null", reader.isNullSlot(address));
                    } else {
                        assertFalse("doc " + doc + " slot " + slot + " is a value", reader.isNullSlot(address));
                        assertEquals("doc " + doc + " slot " + slot, docSlots[doc][slot], reader.valueAt(address));
                    }
                }
                seen++;
            }
            assertEquals("documents with a value", numDocsWithField(docSlots), seen);
        });
    }

    /**
     * The escape-rank table is read at the block the column recorded, so a column written at any of them
     * resolves its escapes and one written at a block other than the default is not read at the default.
     */
    public void testEscapesResolveAtEveryRankBlock() throws IOException {
        for (int block : new int[] { 128, 256, 1024 }) {
            final int size = block * 3;
            final int[] escapeAt = { 0, 1, block - 1, block, block + 1, 2 * block, size - 1 };
            final BytesRef[] docValues = withEscapesAt(size, escapeAt);
            withColumn(singleValued(docValues), optionsWithEscapeRankBlock(block), (metadata, reader) -> {
                final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
                assertEquals("recorded escape rank block", block, dictionary.escapeRankBlockSize());
                assertEquals("one escape per position", escapeAt.length, (int) dictionary.escapes().numValues());
                assertEveryValueReadsBack(docValues, reader);
            });
        }
    }

    /**
     * The same, over documents holding several values and a null among them, so an escape is reached at an
     * address the documents do not number and the rank counted to it crosses slots rather than documents.
     */
    public void testEscapesResolveAtEveryRankBlockMultiValued() throws IOException {
        for (int block : new int[] { 128, 256, 1024 }) {
            final BytesRef[][] docSlots = escapingDocSlots(block * 2);
            int escapes = 0;
            for (BytesRef[] slots : docSlots) {
                for (BytesRef slot : slots) {
                    if (slot != null && slot.utf8ToString().startsWith("escape-")) {
                        escapes++;
                    }
                }
            }
            final int expectedEscapes = escapes;
            withColumn(docSlots, optionsWithEscapeRankBlock(block), (metadata, reader) -> {
                final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
                assertEquals("recorded escape rank block", block, dictionary.escapeRankBlockSize());
                assertEquals("escapes", expectedEscapes, (int) dictionary.escapes().numValues());
                assertEverySlotReadsBack(docSlots, reader);
            });
        }
    }

    /**
     * A dictionary that names every value keeps no escape-rank table, so the block it was written at is not
     * recorded and must not be read back either; a column whose metadata went out and came back still reads.
     */
    public void testADictionaryWithNoEscapesRoundTrips() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[600][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            final BytesRef term = new BytesRef("term-" + (doc % 12));
            docSlots[doc] = doc % 3 == 0 ? new BytesRef[] { term } : new BytesRef[] { term, null, new BytesRef("term-" + (doc % 7)) };
        }
        withColumn(docSlots, optionsWithEscapeRankBlock(randomFrom(256, 1024)), (metadata, reader) -> {
            final StringColumnMetadata.Dictionary dictionary = dictionaryOf(metadata);
            assertFalse("the shape must not escape anything", dictionary.hasEscapes());
            assertEquals("no rank block is recorded when nothing escaped", 0, dictionary.escapeRankBlockSize());
            assertEverySlotReadsBack(docSlots, reader);

            final StringColumnMetadata read = roundTrip(metadata, docSlots.length);
            assertEquals("everything after the rank block has to line up", metadata.numValues(), read.numValues());
            assertEquals("layout", metadata.layout(), read.layout());
            assertEquals("dictionary size", dictionary.dictionarySize(), dictionaryOf(read).dictionarySize());
            assertEquals("escape rank block", 0, dictionaryOf(read).escapeRankBlockSize());
        });
    }

    /** Documents of one, two and three slots, some holding a null, with a value the dictionary declines among them. */
    private static BytesRef[][] escapingDocSlots(int numDocs) {
        final BytesRef[][] docSlots = new BytesRef[numDocs][];
        for (int doc = 0; doc < numDocs; doc++) {
            final BytesRef term = new BytesRef(new String[] { "alpha", "bravo", "charlie", "delta" }[doc % 4]);
            docSlots[doc] = switch (doc % 8) {
                case 0 -> new BytesRef[] { term };
                case 1 -> new BytesRef[] { term, new BytesRef("escape-" + doc) };
                case 2 -> new BytesRef[] { term, null, term };
                case 3 -> new BytesRef[] { new BytesRef("escape-" + doc), null };
                default -> new BytesRef[] { term, term };
            };
        }
        return docSlots;
    }

    /** Every slot of every document, in order, nulls included. */
    private static void assertEverySlotReadsBack(BytesRef[][] docSlots, StringColumnReader reader) throws IOException {
        final ColumnIterator iterator = reader.iterator();
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            final long first = reader.firstValueAddress(iterator.rank());
            assertEquals("slot count of doc " + doc, docSlots[doc].length, reader.valueCount(iterator.rank()));
            for (int slot = 0; slot < docSlots[doc].length; slot++) {
                final long address = first + slot;
                if (docSlots[doc][slot] == null) {
                    assertTrue("doc " + doc + " slot " + slot + " is null", reader.isNullSlot(address));
                } else {
                    assertFalse("doc " + doc + " slot " + slot + " is a value", reader.isNullSlot(address));
                    assertEquals("doc " + doc + " slot " + slot, docSlots[doc][slot], reader.valueAt(address));
                }
            }
        }
    }

    private static StringColumnOptions optionsWithEscapeRankBlock(int escapeRankBlockSize) {
        return new StringColumnOptions(
            ROOMY,
            StringColumnOptions.DEFAULT_SUMMARY,
            randomChunkCodec(),
            new StringColumnOptions.Sizes(
                randomValidBlockSize(),
                randomChunkBounds(randomTargetChunkBytes()),
                randomChunkBounds(randomTargetChunkBytes()),
                StringColumnOptions.DEFAULT_PACKED_ORDINAL_BLOCK_SIZE,
                StringColumnOptions.DEFAULT_COMPRESSED_ORDINAL_BLOCK_SIZE,
                escapeRankBlockSize,
                StringColumnOptions.DEFAULT_SLOT_COUNTS_BLOCK_SIZE,
                ColumNARDocValuesFormat.MAX_BLOCK_SIZE
            ),
            StringColumnOptions.DEFAULT_SINGLE_VALUED,
            StringColumnOptions.DEFAULT_ENABLE_SKIP_INDEX,
            StringColumnOptions.DEFAULT_ENABLE_PLAIN_SKIP_INDEX
        );
    }

    /**
     * A merge hands the writer the vocabulary its inputs recorded, so it does not survey again. A column told
     * to keep no dictionary ignores that too: the policy decides, not whether a vocabulary happens to be in
     * hand, and the merged column comes out plain with nothing recorded for the next merge to read.
     */
    public void testNoDictionaryIgnoresAVocabularyHandedToIt() throws IOException {
        final BytesRef[] docValues = new BytesRef[2000];
        final List<BytesRef> terms = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            terms.add(new BytesRef("term-" + i));
        }
        for (int i = 0; i < docValues.length; i++) {
            docValues[i] = terms.get(i % terms.size());
        }
        Collections.sort(terms);
        final long[] counts = new long[terms.size()];
        Arrays.fill(counts, docValues.length / terms.size());
        // What a merge would hand over: every term of the column, covering all of it.
        final Vocabulary.Terms known = Vocabulary.known(
            terms,
            columnBytes(docValues),
            1.0,
            docValues.length,
            BestCoverage.of(docValues.length, docValues.length, 512 * 1024),
            counts
        );

        final byte[] segmentId = new byte[16];
        random().nextBytes(segmentId);
        try (Directory dir = newDirectory()) {
            final BytesRef[][] docSlots = singleValued(docValues);
            final StringColumnMetadata metadata;
            try (ColumnTestFiles.Outputs out = ColumnTestFiles.create(dir, "column", segmentId)) {
                metadata = StringColumnWriter.write(
                    docSlots.length,
                    totals(docSlots),
                    () -> cursor(docSlots),
                    new StringColumnOptions(
                        DictionaryPolicy.NONE,
                        StringColumnOptions.DEFAULT_SUMMARY,
                        randomChunkCodec(),
                        new StringColumnOptions.Sizes(
                            randomValidBlockSize(),
                            randomChunkBounds(randomTargetChunkBytes()),
                            randomChunkBounds(randomTargetChunkBytes()),
                            StringColumnOptions.DEFAULT_PACKED_ORDINAL_BLOCK_SIZE,
                            StringColumnOptions.DEFAULT_COMPRESSED_ORDINAL_BLOCK_SIZE,
                            StringColumnOptions.DEFAULT_ESCAPE_RANK_BLOCK_SIZE,
                            StringColumnOptions.DEFAULT_SLOT_COUNTS_BLOCK_SIZE,
                            ColumNARDocValuesFormat.MAX_BLOCK_SIZE
                        ),
                        StringColumnOptions.DEFAULT_SINGLE_VALUED,
                        StringColumnOptions.DEFAULT_ENABLE_SKIP_INDEX,
                        StringColumnOptions.DEFAULT_ENABLE_PLAIN_SKIP_INDEX
                    ),
                    new Vocabulary.Survey(known),
                    null,
                    dir,
                    IOContext.DEFAULT,
                    out.outputs(),
                    out.skipIndex(),
                    ColumNARDocValuesFormat.DEFAULT_BLOCK_WINDOW_SIZE
                );
            }
            assertEquals("a vocabulary in hand does not make a dictionary", StringColumnLayout.PLAIN, metadata.layout());
            assertFalse("nothing recorded for the next merge", metadata.hasSummary());
        }
    }

    private static long columnBytes(BytesRef[] docValues) {
        long bytes = 0;
        for (BytesRef value : docValues) {
            bytes += value == null ? 0 : value.length;
        }
        return bytes;
    }

    /**
     * A column told to keep no dictionary neither surveys for one nor records what a survey would have found.
     * The summary exists so a merge can work out a vocabulary without reading the values again; a field that
     * will never be given one has nothing to record and nothing to read back.
     */
    public void testNoDictionaryMeansNoSurveyAndNoSummary() throws IOException {
        final BytesRef[] docValues = new BytesRef[2000];
        for (int i = 0; i < docValues.length; i++) {
            // Repetitive enough that a dictionary would be kept if one were asked for.
            docValues[i] = new BytesRef("term-" + (i % 16));
        }
        withColumn(singleValued(docValues), randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), (metadata, reader) -> {
            assertEquals("no dictionary was asked for", StringColumnLayout.PLAIN, metadata.layout());
            assertFalse("nothing to record for a merge to read", metadata.hasSummary());
            assertNull("no summary", metadata.summary());
            assertEveryValueReadsBack(docValues, reader);
        });
        // The same values under a policy that does want one, so the shape is known to be worth naming.
        withDictionary(docValues, (metadata, reader) -> {
            assertEquals("the same values take a dictionary when one is asked for", StringColumnLayout.DICTIONARY, metadata.layout());
        });
    }

    private void withDictionary(final BytesRef[] docValues, final ColumnCheck check) throws IOException {
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, check);
    }

    private static void assertEveryValueReadsBack(final BytesRef[] docValues, final StringColumnReader reader) throws IOException {
        final List<BytesRef> expected = new ArrayList<>();
        for (BytesRef value : docValues) {
            if (value != null) {
                expected.add(value);
            }
        }
        final ColumnIterator iterator = reader.iterator();
        int seen = 0;
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            assertEquals("value at doc " + doc, docValues[doc], reader.valueAt(reader.firstValueAddress(iterator.rank())));
            seen++;
        }
        assertEquals("documents with a value", expected.size(), seen);
    }
}
