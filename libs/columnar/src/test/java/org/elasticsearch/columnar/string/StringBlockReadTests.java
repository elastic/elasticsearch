/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.columnar.ColumnarTestUtils.randomValidBlockSize;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

/**
 * Reading a page of values for a consumer that groups over them. Whichever shape the page comes back in,
 * it has to rebuild exactly the values the documents hold, so every case is checked against them.
 */
public class StringBlockReadTests extends ColumnarStringTestCase {

    private static final DictionaryPolicy ROOMY = new DictionaryPolicy(512 * 1024, 0.5, 0.2);

    /** Few terms over many documents, which is where ordinals are worth handing over. */
    public void testRepetitivePageComesBackAsOrdinals() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(500, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        assertPages(docValues, ROOMY, Shape.ORDINALS);
    }

    /** Every value distinct, so a page of ordinals is as long as the page and the values come back instead. */
    public void testDistinctPageComesBackAsValues() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(500, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("id-" + d);
        }
        assertPages(docValues, ROOMY, Shape.VALUES);
    }

    /** A column with no dictionary, every value distinct, so the values come back as themselves. */
    public void testPlainColumnOfDistinctValuesComesBackAsValues() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(500, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("plain-" + d);
        }
        assertPages(docValues, DictionaryPolicy.NONE, Shape.VALUES);
    }

    /**
     * A column with no dictionary whose values rotate, so no two documents that are next to each other hold
     * the same one. A page still holds three values however long it is, and it is those the ordinals name.
     */
    public void testPlainColumnOfRotatingValuesComesBackAsOrdinals() throws IOException {
        final String[] terms = { "red", "green", "blue" };
        final BytesRef[] docValues = new BytesRef[between(500, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        assertPages(docValues, DictionaryPolicy.NONE, Shape.ORDINALS);
    }

    /**
     * The budget a page's storage is charged against. It is charged before the storage grows, so a budget with
     * no room refuses the page rather than discovering it afterwards, and the storage is reused, so a page no
     * larger than one already served costs nothing.
     */
    public void testPageStorageIsChargedBeforeItGrows() throws IOException {
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("term-" + (d % 7));
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            final long[] charged = { 0 };
            final PageBudget counting = bytes -> {
                assertThat("a charge is for something", bytes, greaterThan(0L));
                charged[0] += bytes;
            };

            final Rebuilt first = new Rebuilt();
            assertTrue(reader.readBlock(docs, 0, 256, first, counting));
            final long afterFirst = charged[0];
            assertThat("the first page is charged for its storage", afterFirst, greaterThan(0L));

            // A page no larger reuses what the first one grew, so nothing more is charged.
            final Rebuilt second = new Rebuilt();
            assertTrue(reader.readBlock(docs, 0, 256, second, counting));
            assertEquals("a page that fits is charged nothing", afterFirst, charged[0]);

            // A larger page grows the storage again, and only the difference is charged.
            final Rebuilt third = new Rebuilt();
            assertTrue(reader.readBlock(docs, 0, docs.length, third, counting));
            assertThat("a larger page is charged the difference", charged[0], greaterThan(afterFirst));
            if (metadata instanceof StringColumnMetadata.Dictionary) {
                // The ordinals a page touches are held one per value, so widening the page from 256 values to
                // all of them cannot be charged less than that array grew by.
                assertThat(
                    "the ordinals a page touches are charged too",
                    charged[0] - afterFirst,
                    greaterThanOrEqualTo((long) (docs.length - 256) * Integer.BYTES)
                );
            }
        });
    }

    /** A budget with no room refuses the page, and it does so before the storage is taken. */
    public void testAPageWithNoBudgetIsRefused() throws IOException {
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("term-" + (d % 7));
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            final PageBudget refuses = bytes -> { throw new IllegalStateException("no room for " + bytes + " bytes"); };
            expectThrows(IllegalStateException.class, () -> reader.readBlock(docs, 0, docs.length, new Rebuilt(), refuses));
        });
    }

    /**
     * A reader's page storage outlives the call that grew it, so the charge for it has to land on one budget.
     * Handing the same reader a second budget would leave the first holding storage it can no longer give back.
     */
    public void testAReaderAnswersToOneBudgetForItsLife() throws IOException {
        assumeTrue("the guard is an assertion", org.elasticsearch.core.Assertions.ENABLED);
        final BytesRef[] docValues = new BytesRef[600];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("term-" + (d % 7));
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            final PageBudget first = bytes -> {};
            final PageBudget second = bytes -> {};
            assertTrue(reader.readBlock(docs, 0, 256, new Rebuilt(), first));
            assertTrue("the same budget again is how a reader is meant to be used", reader.readBlock(docs, 0, 256, new Rebuilt(), first));
            expectThrows(AssertionError.class, () -> reader.readBlock(docs, 0, docs.length, new Rebuilt(), second));
        });
    }

    /**
     * What the column tells a page about naming its values. The survey counts the runs it walks, so a column whose
     * every value differs from the one before it has nothing for a page to collapse and is read without hashing
     * anything, while one whose equal values arrive together is named as before. A column written under no policy
     * was never surveyed and leaves the page to decide.
     */
    public void testAColumnSaysWhetherNamingItsValuesPays() throws IOException {
        final BytesRef[] distinct = new BytesRef[between(500, 2000)];
        for (int d = 0; d < distinct.length; d++) {
            distinct[d] = new BytesRef("id-" + d);
        }
        assertNaming(distinct, ROOMY, false);
        assertNaming(distinct, DictionaryPolicy.NONE, true);

        // Too many terms for a dictionary to cover, but each of them in a run, which is what an index sort on the
        // field produces and the shape a page names most profitably.
        final BytesRef[] clustered = new BytesRef[distinct.length * 2];
        for (int d = 0; d < clustered.length; d++) {
            clustered[d] = distinct[d / 2];
        }
        assertNaming(clustered, ROOMY, true);
    }

    private void assertNaming(BytesRef[] docValues, DictionaryPolicy policy, boolean worthNaming) throws IOException {
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
            assertThat(metadata, instanceOf(StringColumnMetadata.Plain.class));
            assertEquals("worth naming", worthNaming, ((StringColumnMetadata.Plain) metadata).valuesWorthNaming());
        });
    }

    /**
     * An ordinal names a value, so a page hands back one slot a value however many documents carry it and
     * wherever they sit. A value returning to a page after another one is the case coalescing what arrives
     * together cannot see: stored twice it is two addresses, which say nothing about the bytes being equal.
     */
    public void testAValueReturningToAPageKeepsItsOrdinal() throws IOException {
        for (DictionaryPolicy policy : List.of(DictionaryPolicy.NONE, ROOMY)) {
            final BytesRef[] docValues = new BytesRef[600];
            for (int d = 0; d < docValues.length; d++) {
                // Runs that restart, the shape a column clustered by region rather than sorted has.
                docValues[d] = new BytesRef((d / 2) % 2 == 0 ? "podA" : "podB");
            }
            assertDistinctOrdinals("rotating runs", docValues, policy);
        }
    }

    /**
     * Runs longer than one block. A run is staged a block at a time, so a
     * run reaching into the next block is stored again and read at an address the one before it did not have.
     * Coalescing what arrives together cannot tell that from a new value, so this is the shape that takes a
     * slot a block rather than a slot a value, and it is the shape a column in term order has most of.
     */
    public void testRunsLongerThanABlockKeepOneSlotAValue() throws IOException {
        final String[] terms = { "aaa", "bbb", "ccc" };
        final BytesRef[] docValues = new BytesRef[2400];
        for (int d = 0; d < docValues.length; d++) {
            // Runs of 300 over blocks of 128, so every run crosses at least two block boundaries.
            docValues[d] = new BytesRef(terms[(d / 300) % terms.length]);
        }
        assertDistinctOrdinals("runs longer than a block", docValues, DictionaryPolicy.NONE, 128, new int[] { 128, 512, 1024 });
    }

    /**
     * The same, for values the dictionary does not name. Two documents holding the same escaped bytes are
     * one value, and the page has no ordinal to tell it by, only the bytes.
     */
    public void testARepeatedEscapedValueKeepsItsOrdinal() throws IOException {
        final BytesRef[] docValues = new BytesRef[3000];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 7 == 3 ? new BytesRef("tail-" + d) : new BytesRef("common-" + (d % 3));
        }
        // Held by two documents of one page, and still dropped from a vocabulary this small.
        docValues[5] = new BytesRef("tail-shared");
        docValues[100] = new BytesRef("tail-shared");
        assertDistinctOrdinals("repeated escape", docValues, new DictionaryPolicy(64, 0.1, 0.9));
    }

    /** Every value of a page appears in its dictionary once, whatever the column's shape. */
    private void assertDistinctOrdinals(String label, BytesRef[] docValues, DictionaryPolicy policy) throws IOException {
        assertDistinctOrdinals(label, docValues, policy, 512, new int[] { Math.min(512, docValues.length) });
    }

    /** The same, over the whole column a page at a time, under a block size the caller chooses. */
    private void assertDistinctOrdinals(String label, BytesRef[] docValues, DictionaryPolicy policy, int blockSize, int[] pageSizes)
        throws IOException {
        withColumn(docValues, blockSize, randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
            for (int pageSize : pageSizes) {
                for (int from = 0; from < docValues.length; from += pageSize) {
                    assertPageOfOrdinals(label + " at " + from + " in pages of " + pageSize, docValues, reader, from, pageSize);
                }
            }
        });
    }

    private void assertPageOfOrdinals(String label, BytesRef[] docValues, StringColumnReader reader, int from, int pageSize)
        throws IOException {
        final int count = Math.min(pageSize, docValues.length - from);
        final int[] docs = new int[count];
        for (int i = 0; i < count; i++) {
            docs[i] = from + i;
        }
        {
            final boolean[] sawOrdinals = { false };
            assertTrue(label + " page", reader.readBlock(docs, 0, docs.length, new ValuesSink() {
                @Override
                public void appendOrdinals(
                    int[] ordinals,
                    int count,
                    int[] valueCounts,
                    int docCount,
                    BytesRef[] dictionary,
                    int dictionarySize
                ) {
                    sawOrdinals[0] = true;
                    final Map<String, Integer> slotOf = new HashMap<>();
                    for (int i = 0; i < dictionarySize; i++) {
                        final String value = dictionary[i].utf8ToString();
                        final Integer first = slotOf.putIfAbsent(value, i);
                        assertNull(label + " holds [" + value + "] at slots " + first + " and " + i, first);
                    }
                    // And the ordinals still name the values the documents hold.
                    for (int i = 0; i < count; i++) {
                        assertEquals(label + " doc " + docs[i], docValues[docs[i]].utf8ToString(), dictionary[ordinals[i]].utf8ToString());
                    }
                }

                @Override
                protected void page(List<BytesRef> values, int[] valueCounts, int docCount) {
                    for (int i = 0; i < values.size(); i++) {
                        assertEquals(label + " doc " + docs[i], docValues[docs[i]], values.get(i));
                    }
                }
            }));
            assertTrue(label + " expected a page of ordinals", sawOrdinals[0]);
        }
    }

    /** Escaped documents are their own entries, and have to rebuild as themselves. */
    public void testPageWithEscapes() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(800, 2500)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 50 == 3 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        assertPages(docValues, ROOMY, Shape.ANY);
    }

    /** A dictionary larger than the page, so the page's ordinals are sorted rather than indexed. */
    public void testDictionaryLargerThanThePage() throws IOException {
        final BytesRef[] docValues = new BytesRef[4000];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("t" + (d % 900));
        }
        assertPages(docValues, ROOMY, Shape.ANY);
    }

    /**
     * The ordinals a consumer counts into a dense array with. They name the column's own terms, so the same
     * term has to come back as the same ordinal wherever it is read, and an escaped value has to be marked
     * and resolvable to its bytes.
     */
    public void testOrdinalsNameTheColumnsTerms() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(800, 2500)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 50 == 3 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected a dictionary", reader.hasDictionary());
            final DictionaryStringColumnReader dictionary = (DictionaryStringColumnReader) reader;
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            // The terms start above the reserved null, so the escape marker is one past the last of them.
            final int escapeOrdinal = reader.dictionarySize() + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL;
            final java.util.Map<String, Integer> byTerm = new java.util.HashMap<>();
            final BytesRef scratch = new BytesRef();
            final int page = 128;
            final int[] ordinals = new int[page];
            final int[] ranks = new int[page];
            for (int from = 0; from < docs.length; from += page) {
                final int count = Math.min(page, docs.length - from);
                assertTrue("expected ordinals", reader.readOrdinals(docs, from, count, ordinals));
                // An escaped value is reached by its address, which is what a document's rank gives; the two
                // only coincide on a column every document has a value in.
                reader.ranks(docs, from, count, ranks);
                for (int i = 0; i < count; i++) {
                    final String value = docValues[from + i].utf8ToString();
                    final int ordinal = ordinals[i];
                    if (ordinal >= escapeOrdinal) {
                        final long address = reader.firstValueAddress(ranks[i]);
                        assertEquals("escaped [" + value + "]", value, dictionary.resolveEscape(address, scratch).utf8ToString());
                    } else {
                        assertEquals("ordinal [" + ordinal + "]", value, dictionary.termAt(ordinal, new BytesRef()).utf8ToString());
                        final Integer seen = byTerm.putIfAbsent(value, ordinal);
                        assertTrue("term [" + value + "] took two ordinals", seen == null || seen == ordinal);
                    }
                }
            }
            assertEquals("every repeated term named", terms.length, byTerm.size());
        });
    }

    /** A column storing its values has no ordinals to serve, and says so rather than inventing them. */
    public void testPlainColumnServesNoOrdinals() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(200, 800)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("v" + (d % 5));
        }
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            DictionaryPolicy.NONE,
            (metadata, reader) -> {
                assertFalse("expected no dictionary", reader.hasDictionary());
                final int[] docs = { 0, 1, 2, 3 };
                assertFalse("a plain column has no column-wide ordinals", reader.readOrdinals(docs, 0, docs.length, new int[docs.length]));
            }
        );
    }

    /**
     * A column not every document has a value in, asked about documents that do not. A document with no value
     * arrives holding none, so the page is served and no document is handed a neighbour's value.
     */
    public void testSparsePageHoldsNothingForAnAbsentDocument() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(500, 2000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 3 == 1 ? null : new BytesRef(terms[d % terms.length]);
        }
        for (DictionaryPolicy policy : List.of(ROOMY, DictionaryPolicy.NONE)) {
            withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                final int[] all = new int[docValues.length];
                for (int d = 0; d < all.length; d++) {
                    all[d] = d;
                }
                final int[] ordinals = new int[all.length];
                final List<String> perDoc = new ArrayList<>();
                assertTrue("a page covering documents with no value is served", reader.readBlock(all, 0, all.length, new ValuesSink() {
                    @Override
                    protected void page(List<BytesRef> values, int[] valueCounts, int docCount) {
                        int at = 0;
                        for (int d = 0; d < docCount; d++) {
                            final int held = valueCounts == null ? 1 : valueCounts[d];
                            perDoc.add(held == 0 ? null : values.get(at).utf8ToString());
                            at += held;
                        }
                    }
                }));
                assertEquals("documents", docValues.length, perDoc.size());
                for (int d = 0; d < docValues.length; d++) {
                    assertEquals("document " + d, docValues[d] == null ? null : docValues[d].utf8ToString(), perDoc.get(d));
                }
                if (reader.hasDictionary()) {
                    assertFalse("ordinals cannot be served for documents with no value", reader.readOrdinals(all, 0, all.length, ordinals));
                }
                // The documents that do have a value are still served.
                final List<Integer> present = new ArrayList<>();
                for (int d = 0; d < docValues.length; d++) {
                    if (docValues[d] != null) {
                        present.add(d);
                    }
                }
                final int[] dense = present.stream().mapToInt(Integer::intValue).toArray();
                final List<String> seen = new ArrayList<>();
                assertTrue(
                    "a page of documents that all have a value is served",
                    reader.readBlock(dense, 0, dense.length, new ValuesSink() {
                        @Override
                        protected void page(List<BytesRef> values, int[] valueCounts, int docCount) {
                            for (BytesRef value : values) {
                                seen.add(value.utf8ToString());
                            }
                        }
                    })
                );
                final List<String> want = new ArrayList<>();
                for (int doc : dense) {
                    want.add(docValues[doc].utf8ToString());
                }
                assertEquals("values of the documents that have one", want, seen);
            });
        }
    }

    /** Documents read out of order, and not all of them, which is what a filtered aggregation hands over. */
    public void testScatteredPage() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie", "delta" };
        final BytesRef[] docValues = new BytesRef[2000];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[d % terms.length]);
        }
        final List<Integer> picked = new ArrayList<>();
        for (int d = 0; d < docValues.length; d += 7) {
            picked.add(d);
        }
        java.util.Collections.shuffle(picked, random());
        // Pages are handed over in document order, so a scattered page is still ascending within itself.
        final int[] docs = picked.subList(0, 256).stream().sorted().mapToInt(Integer::intValue).toArray();
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertPage(reader, docValues, docs, 0, docs.length, Shape.ANY);
        });
    }

    /**
     * A column in term order, the shape an index sort on the field gives: a page is a few runs of one term each, and
     * each value after the first of a run repeats the one before it. Pages start and end in the middle of runs, and
     * one page is a single run.
     */
    public void testSortedPageOfRunsComesBackAsOrdinals() throws IOException {
        final int terms = between(3, 40);
        final BytesRef[] docValues = new BytesRef[between(2000, 6000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(String.format(Locale.ROOT, "host-%05d", d * terms / docValues.length));
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("the terms earn a dictionary", reader.hasDictionary());
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            for (int page : new int[] { 1, 16, 100, 512, 1000, between(1, 3000) }) {
                // Offset by a random amount so the first page ends part way through a run.
                for (int from = between(0, 50); from < docs.length; from += page) {
                    final int count = Math.min(page, docs.length - from);
                    assertPage(reader, docValues, docs, from, count, Shape.ANY);
                }
            }
            // A page inside one run is a single term, handed over as ordinals.
            final int runLength = docValues.length / terms;
            if (runLength >= 64) {
                final Rebuilt rebuilt = new Rebuilt();
                assertTrue(reader.readBlock(docs, 1, 32, rebuilt));
                assertTrue("one run is one term of ordinals", rebuilt.wasOrdinals);
            }
        });
    }

    /**
     * Many runs on a page and more terms than a page holds values, so the dictionary is larger than the page and its
     * terms are found by hashing. Each page's dictionary has one entry a term, however the runs fall on the page.
     */
    public void testSortedPageWithManyRunsKeepsOneSlotATerm() throws IOException {
        final int terms = between(600, 3000);
        final int run = between(4, 8);
        final BytesRef[] docValues = new BytesRef[terms * run];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(String.format(Locale.ROOT, "term-%06d", d / run));
        }
        // Room for every term, so no value escapes and every page is made of terms only.
        final DictionaryPolicy roomForEveryTerm = new DictionaryPolicy(8 << 20, 0.5, 0.9);
        assertDistinctOrdinals("sorted runs", docValues, roomForEveryTerm, 512, new int[] { 100, 1000, 4096 });
        withColumn(
            docValues,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            roomForEveryTerm,
            (metadata, reader) -> {
                assertEquals("every term is in the dictionary", 0L, reader.escapeCount());
            }
        );
    }

    /**
     * A column in term order that not every document has a value in, and whose documents hold several. A run
     * carries across documents, so a value can repeat the last one of the document before it, and the counts say
     * where each document's values end.
     */
    public void testSortedPageOfSparseAndMultiValuedDocuments() throws IOException {
        final int terms = between(3, 30);
        final BytesRef[][] docSlots = new BytesRef[between(1500, 5000)][];
        int totalSlots = 0;
        for (int d = 0; d < docSlots.length; d++) {
            if (random().nextInt(3) != 0) {
                docSlots[d] = new BytesRef[random().nextInt(3) == 0 ? between(0, 3) : 1];
                totalSlots += docSlots[d].length;
            }
        }
        // Each term takes an even share of the values, so it is common enough for the dictionary to keep.
        int slotIndex = 0;
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                for (int i = 0; i < slots.length; i++) {
                    slots[i] = new BytesRef(String.format(Locale.ROOT, "host-%05d", slotIndex++ * terms / totalSlots));
                }
            }
        }
        for (DictionaryPolicy policy : List.of(DictionaryPolicy.NONE, ROOMY)) {
            withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                for (int page : new int[] { 7, 128, 1000 }) {
                    for (int from = 0; from < docSlots.length; from += page) {
                        final int count = Math.min(page, docSlots.length - from);
                        final int[] docs = new int[count];
                        for (int i = 0; i < count; i++) {
                            docs[i] = from + i;
                        }
                        final List<List<String>> perDoc = new ArrayList<>();
                        assertTrue(reader.readBlock(docs, 0, count, new ValuesSink() {
                            @Override
                            protected void page(List<BytesRef> values, int[] valueCounts, int docCount) {
                                int at = 0;
                                for (int i = 0; i < docCount; i++) {
                                    final int held = valueCounts == null ? 1 : valueCounts[i];
                                    final List<String> doc = new ArrayList<>();
                                    for (int v = 0; v < held; v++) {
                                        doc.add(values.get(at++).utf8ToString());
                                    }
                                    perDoc.add(doc);
                                }
                                assertEquals("values accounted for", values.size(), at);
                            }
                        }));
                        assertEquals("documents in the page", count, perDoc.size());
                        for (int i = 0; i < count; i++) {
                            final List<String> expected = new ArrayList<>();
                            if (docSlots[docs[i]] != null) {
                                for (BytesRef slot : docSlots[docs[i]]) {
                                    expected.add(slot.utf8ToString());
                                }
                            }
                            assertEquals("document " + docs[i], expected, perDoc.get(i));
                        }
                    }
                }
            });
        }
    }

    /**
     * Runs of one term cut by escaped values. A value equal to the one before it takes that one's slot, so a term
     * that returns after an escape has to keep its own slot, and escapes next to each other are different values
     * that must not share one. An escape held by two neighbouring documents still has one slot, found by its bytes.
     */
    public void testRunsCutByEscapesKeepOneSlotATerm() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(1500, 4000)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(terms[(d / 400) % terms.length]);
        }
        for (int d = 7; d < docValues.length; d += between(40, 90)) {
            // Held by one or two neighbouring documents only, so the dictionary leaves it out.
            docValues[d] = new BytesRef("escaped-" + d);
            if (d + 1 < docValues.length && random().nextBoolean()) {
                docValues[d + 1] = new BytesRef("escaped-" + d);
            }
        }
        // Three different escapes in a row inside a run, held by one document each so that nothing names them.
        // Placed after the others so that they are always there, and in the first run, which holds 400 documents.
        docValues[100] = new BytesRef("only-one");
        docValues[101] = new BytesRef("only-two");
        docValues[102] = new BytesRef("only-three");
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertThat("the escapes in a row escaped", reader.escapeCount(), greaterThanOrEqualTo(3L));
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            for (int page : new int[] { 64, 500, 2000 }) {
                for (int from = 0; from < docs.length; from += page) {
                    assertPage(reader, docValues, docs, from, Math.min(page, docs.length - from), Shape.ANY);
                }
            }
            assertDistinctPageDictionaries(reader, docValues, docs, 1000);
        });
    }

    /**
     * Every dictionary entry of a page of ordinals is a different value, so a slot is the identity of a value, and
     * each ordinal names the value its document holds. At least one page has to arrive as ordinals, or there is
     * nothing to check.
     */
    private void assertDistinctPageDictionaries(StringColumnReader reader, BytesRef[] docValues, int[] docs, int page) throws IOException {
        final boolean[] sawOrdinals = { false };
        for (int from = 0; from < docs.length; from += page) {
            final int pageStart = from;
            final int count = Math.min(page, docs.length - from);
            assertTrue("page served", reader.readBlock(docs, from, count, new ValuesSink() {
                @Override
                public void appendOrdinals(
                    int[] ordinals,
                    int valueCount,
                    int[] valueCounts,
                    int docCount,
                    BytesRef[] dictionary,
                    int size
                ) {
                    sawOrdinals[0] = true;
                    final Set<String> seen = new HashSet<>();
                    for (int i = 0; i < size; i++) {
                        final String entry = dictionary[i].utf8ToString();
                        assertTrue("[" + entry + "] holds two slots in the page at " + pageStart, seen.add(entry));
                    }
                    assertEquals("one ordinal a document", docCount, valueCount);
                    for (int i = 0; i < valueCount; i++) {
                        assertEquals(
                            "document " + docs[pageStart + i],
                            docValues[docs[pageStart + i]].utf8ToString(),
                            dictionary[ordinals[i]].utf8ToString()
                        );
                    }
                }

                @Override
                protected void page(List<BytesRef> values, int[] valueCounts, int docCount) {}
            }));
        }
        assertTrue("some page was handed over as ordinals", sawOrdinals[0]);
    }

    /**
     * Pages either side of the point where ordinals stop paying: a page is ordinals when its slots times two are no
     * more than its values, and values otherwise. An escape takes a slot of its own, and different escapes take one
     * each, so the page has to count them whichever of the values before them it repeats.
     */
    public void testPagesAtTheOrdinalsThreshold() throws IOException {
        // Three runs long enough for a dictionary, then two values nothing names, each held by one document.
        final BytesRef[] docValues = new BytesRef[902];
        for (int d = 0; d < 900; d++) {
            docValues[d] = new BytesRef(new String[] { "alpha", "bravo", "charlie" }[d / 300]);
        }
        docValues[900] = new BytesRef("only-one");
        docValues[901] = new BytesRef("only-two");
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertEquals("the two values nothing names escaped", 2L, reader.escapeCount());
            // alpha alpha bravo bravo: 2 slots for 4 values.
            assertPage(reader, docValues, new int[] { 298, 299, 300, 301 }, 0, 4, Shape.ORDINALS);
            // alpha alpha bravo bravo charlie: 3 slots for 5 values.
            assertPage(reader, docValues, new int[] { 298, 299, 300, 301, 600 }, 0, 5, Shape.VALUES);
            // alpha alpha bravo bravo bravo, then an escape: 3 slots for 6 values.
            assertPage(reader, docValues, new int[] { 298, 299, 300, 301, 302, 900 }, 0, 6, Shape.ORDINALS);
            // alpha alpha bravo bravo, then an escape: 3 slots for 5 values.
            assertPage(reader, docValues, new int[] { 298, 299, 300, 301, 900 }, 0, 5, Shape.VALUES);
            // alpha alpha bravo bravo, then two different escapes: 4 slots for 6 values.
            assertPage(reader, docValues, new int[] { 298, 299, 300, 301, 900, 901 }, 0, 6, Shape.VALUES);
        });
    }

    /** Random columns in term order, each page checked against the values the documents hold. */
    public void testRandomSortedColumns() throws IOException {
        final int terms = between(1, 2000);
        final BytesRef[] docValues = new BytesRef[between(1, 8000)];
        final int[] cuts = new int[docValues.length];
        for (int d = 0; d < docValues.length; d++) {
            cuts[d] = between(0, terms - 1);
        }
        Arrays.sort(cuts);
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef(String.format(Locale.ROOT, "k-%05d", cuts[d]));
        }
        for (DictionaryPolicy policy : List.of(DictionaryPolicy.NONE, new DictionaryPolicy(8 << 20, 0.5, 0.9))) {
            withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                final int[] docs = new int[docValues.length];
                for (int d = 0; d < docs.length; d++) {
                    docs[d] = d;
                }
                for (int from = 0; from < docs.length;) {
                    final int count = Math.min(randomFrom(1, 16, 128, between(1, 5000)), docs.length - from);
                    assertPage(reader, docValues, docs, from, count, Shape.ANY);
                    from += count;
                }
            });
        }
    }

    private enum Shape {
        ORDINALS,
        VALUES,
        ANY
    }

    /**
     * Pages of a column holding every shape a document can take — no value at all, an empty array, only nulls,
     * several values with nulls among them — across presence blocks with every document present, a few missing and
     * few present. Every page, whatever documents it asks about and however long it is, hands each document exactly
     * its non-null values in slot order, and a document with none arrives holding none.
     */
    public void testPagesOfSparseMultiValuedColumns() throws IOException {
        assertPagesOfSparseColumn(false);
    }

    /**
     * The same over a column holding one value a document, some documents holding none: the page keeps the
     * single-valued read, and says which documents hold nothing.
     */
    public void testPagesOfSparseSingleValuedColumns() throws IOException {
        assertPagesOfSparseColumn(true);
    }

    /**
     * The byte length of each document's only value, read a page at a time: how many non-null values a document
     * holds, capped at two, and the length when it holds one. Every document shape, on columns of one length and of
     * many, with and without a dictionary, across presence blocks.
     */
    public void testByteLengths() throws IOException {
        final int blockDocs = 1 << 16;
        final boolean singleValued = randomBoolean();
        final boolean oneLength = singleValued && randomBoolean();
        final BytesRef[][] docSlots = new BytesRef[blockDocs + between(1000, 20000)][];
        final String[] terms = oneLength ? new String[] { "aaaa", "bbbb", "cccc" } : new String[] { "", "a", "bb", "ccc", "dddd" };
        for (int d = 0; d < docSlots.length; d++) {
            final boolean present = oneLength || d < blockDocs || random().nextInt(20) == 0;
            if (present == false) {
                continue;
            }
            final int slots = singleValued || random().nextInt(4) != 0 ? 1 : between(0, 3);
            docSlots[d] = new BytesRef[slots];
            for (int i = 0; i < slots; i++) {
                final boolean nullSlot = singleValued == false && random().nextInt(6) == 0;
                final String value = random().nextInt(30) == 0 && oneLength == false ? "rare-" + d : randomFrom(terms);
                docSlots[d][i] = nullSlot ? null : new BytesRef(value);
            }
        }
        for (DictionaryPolicy policy : List.of(DictionaryPolicy.NONE, ROOMY)) {
            withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                int from = 0;
                while (from < docSlots.length) {
                    final List<Integer> asked = new ArrayList<>();
                    final int pageLength = randomFrom(1, 7, 128, between(1, 4096));
                    for (int d = from; d < docSlots.length && asked.size() < pageLength; d++) {
                        if (random().nextInt(4) != 0) {
                            asked.add(d);
                            if (random().nextInt(50) == 0) {
                                asked.add(d);
                            }
                        }
                    }
                    if (asked.isEmpty()) {
                        break;
                    }
                    from = asked.get(asked.size() - 1) + 1 + between(0, 64);
                    final int[] docs = asked.stream().mapToInt(Integer::intValue).toArray();
                    final int[] counts = new int[docs.length];
                    final int[] lengths = new int[docs.length];
                    final boolean oneValueEach = reader.readByteLengths(docs, 0, docs.length, counts, lengths, PageBudget.UNLIMITED);
                    boolean everyDocHoldsOne = true;
                    for (int i = 0; i < docs.length; i++) {
                        int nonNull = 0;
                        int length = -1;
                        if (docSlots[docs[i]] != null) {
                            for (BytesRef slot : docSlots[docs[i]]) {
                                if (slot != null && nonNull++ == 0) {
                                    length = slot.length;
                                }
                            }
                        }
                        final String label = (reader.hasDictionary() ? "dictionary" : "plain") + " document " + docs[i];
                        assertEquals(label + " values", Math.min(nonNull, 2), counts[i]);
                        if (nonNull == 1) {
                            assertEquals(label + " length", length, lengths[i]);
                        }
                        everyDocHoldsOne &= nonNull == 1;
                    }
                    if (oneValueEach) {
                        assertTrue("a page reported as one value each holds one value in every document", everyDocHoldsOne);
                    }
                    if (singleValued && everyDocHoldsOne) {
                        assertTrue("a page of a single-valued column with a value in every document is one value each", oneValueEach);
                    }
                }
            });
        }
    }

    private void assertPagesOfSparseColumn(boolean singleValued) throws IOException {
        final int blockDocs = 1 << 16;
        final BytesRef[][] docSlots = new BytesRef[blockDocs * 2 + between(1000, 20000)][];
        final String[] terms = { "", "alpha", "bravo", "charlie", "delta" };
        String current = randomFrom(terms);
        for (int d = 0; d < docSlots.length; d++) {
            if (random().nextInt(16) == 0) {
                current = random().nextInt(10) == 0 ? "rare-" + d : randomFrom(terms);
            }
            final boolean present = d < blockDocs || (d < 2 * blockDocs ? random().nextInt(50) != 0 : random().nextInt(20) == 0);
            if (present == false) {
                continue;
            }
            final int slots = singleValued || random().nextInt(4) != 0 ? 1 : between(0, 3);
            docSlots[d] = new BytesRef[slots];
            for (int i = 0; i < slots; i++) {
                docSlots[d][i] = singleValued == false && random().nextInt(6) == 0
                    ? null
                    : new BytesRef(i == 0 ? current : randomFrom(terms));
            }
        }
        for (DictionaryPolicy policy : List.of(DictionaryPolicy.NONE, ROOMY)) {
            withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                int from = 0;
                while (from < docSlots.length) {
                    // An ascending run of documents, some skipped and, now and then, one asked for twice.
                    final List<Integer> asked = new ArrayList<>();
                    final int pageLength = randomFrom(1, 7, 128, between(1, 4096));
                    for (int d = from; d < docSlots.length && asked.size() < pageLength; d++) {
                        if (random().nextInt(4) != 0) {
                            asked.add(d);
                            if (random().nextInt(50) == 0) {
                                asked.add(d);
                            }
                        }
                    }
                    if (asked.isEmpty()) {
                        break;
                    }
                    from = asked.get(asked.size() - 1) + 1 + between(0, 64);
                    final int[] docs = asked.stream().mapToInt(Integer::intValue).toArray();
                    final List<List<String>> perDoc = new ArrayList<>();
                    assertTrue(reader.readBlock(docs, 0, docs.length, new ValuesSink() {
                        @Override
                        protected void page(List<BytesRef> values, int[] valueCounts, int docCount) {
                            int at = 0;
                            for (int d = 0; d < docCount; d++) {
                                final int held = valueCounts == null ? 1 : valueCounts[d];
                                final List<String> doc = new ArrayList<>();
                                for (int v = 0; v < held; v++) {
                                    doc.add(values.get(at++).utf8ToString());
                                }
                                perDoc.add(doc);
                            }
                            assertEquals("values accounted for", values.size(), at);
                        }
                    }));
                    assertEquals("documents in the page", docs.length, perDoc.size());
                    for (int i = 0; i < docs.length; i++) {
                        final List<String> expected = new ArrayList<>();
                        if (docSlots[docs[i]] != null) {
                            for (BytesRef slot : docSlots[docs[i]]) {
                                if (slot != null) {
                                    expected.add(slot.utf8ToString());
                                }
                            }
                        }
                        final String layout = reader.hasDictionary() ? "dictionary" : "plain";
                        assertEquals(layout + " document " + docs[i], expected, perDoc.get(i));
                    }
                }
            });
        }
    }

    private void assertPages(BytesRef[] docValues, DictionaryPolicy policy, Shape shape) throws IOException {
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
            final int[] docs = new int[docValues.length];
            for (int d = 0; d < docs.length; d++) {
                docs[d] = d;
            }
            // Several page sizes, since the page's own storage and the dictionary index both key off it.
            for (int page : new int[] { 1, 16, 128, 512 }) {
                for (int from = 0; from < docs.length; from += page) {
                    final int count = Math.min(page, docs.length - from);
                    // A page too short to repeat is no shorter as ordinals, and correctly comes back as
                    // values whatever the column looks like, so only the shape of a real page is asserted.
                    assertPage(reader, docValues, docs, from, count, count >= 16 ? shape : Shape.ANY);
                }
            }
        });
    }

    /**
     * Pages smaller than the dictionary, which find a term's slot by hashing its ordinal rather than by indexing the
     * dictionary. Each term sits in a short run, so a page repeats enough to come back as ordinals.
     */
    public void testPageSmallerThanTheDictionary() throws IOException {
        final int terms = between(600, 3000);
        final BytesRef[] docValues = new BytesRef[terms * between(4, 8)];
        final int run = between(2, 4);
        for (int d = 0; d < docValues.length; d++) {
            // Out of term order from one run to the next, so slots are not handed out in the order terms arrive.
            docValues[d] = new BytesRef("term-" + ((d / run) * 7919L % terms));
        }
        withColumn(
            singleValued(docValues),
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            ROOMY,
            (metadata, reader) -> {
                assertTrue("the terms earn a dictionary", reader.hasDictionary());
                final int[] docs = new int[docValues.length];
                for (int d = 0; d < docs.length; d++) {
                    docs[d] = d;
                }
                for (int page : new int[] { 2, 16, 100, between(101, 500) }) {
                    assertTrue("the dictionary is larger than the page", reader.dictionarySize() > page);
                    for (int from = 0; from < docs.length; from += page) {
                        final int count = Math.min(page, docs.length - from);
                        // A page cuts a run at each end, so it holds at most this many terms, and is ordinals once they
                        // are few enough beside its values.
                        final int mostTerms = count / run + 2;
                        assertPage(reader, docValues, docs, from, count, mostTerms * 2 <= count ? Shape.ORDINALS : Shape.ANY);
                    }
                }
            }
        );
    }

    /**
     * A column whose values do not repeat, which its writer found, hands a page over without gathering it: the page's
     * storage does not grow by what its values take. Some documents hold no value, which the counts beside the values
     * say.
     */
    public void testPageOfDistinctValuesIsNotGathered() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[between(300, 3000)][];
        final List<BytesRef> expected = new ArrayList<>();
        long valueBytes = 0;
        for (int d = 0; d < docSlots.length; d++) {
            if (d % 7 != 3) {
                docSlots[d] = new BytesRef[] { new BytesRef("unique-value-" + d + "-" + "x".repeat(80)) };
                expected.add(docSlots[d][0]);
                valueBytes += docSlots[d][0].length;
            }
        }
        final long pageBytes = valueBytes;
        withColumn(
            docSlots,
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            StringColumnOptions.DEFAULT_DICTIONARY,
            (metadata, reader) -> {
                assertFalse("values that do not repeat earn no dictionary", reader.hasDictionary());
                final int[] docs = new int[docSlots.length];
                for (int d = 0; d < docs.length; d++) {
                    docs[d] = d;
                }
                final long[] charged = { 0 };
                final Rebuilt rebuilt = new Rebuilt();
                assertTrue("page served", reader.readBlock(docs, 0, docs.length, rebuilt, bytes -> charged[0] += bytes));
                assertFalse("values, not ordinals", rebuilt.wasOrdinals);
                assertEquals(expected, rebuilt.values);
                assertThat("the page's values were copied into its storage", charged[0], lessThan(pageBytes));
            }
        );
    }

    /**
     * A dictionary column's page holding too many distinct terms for ordinals is handed over the same way: its terms
     * and its escaped values are read where the column holds them, and none is copied into the page's storage.
     */
    public void testDictionaryPageOfDistinctTermsIsNotGathered() throws IOException {
        final int terms = 400;
        // Long enough that a page of them weighs far more than the bookkeeping a page keeps for each value.
        final String padding = "t".repeat(1000);
        // Room for every term, so the only values left out are the ones no other document holds.
        final DictionaryPolicy roomForEveryTerm = new DictionaryPolicy(8 << 20, 0.5, 0.9);
        final BytesRef[] docValues = new BytesRef[terms * between(8, 12)];
        for (int d = 0; d < docValues.length; d++) {
            // A page of consecutive documents holds each term at most once, and one value in ten is on no other document.
            docValues[d] = new BytesRef(d % 10 == 7 ? "rare-" + d + "-" + padding : "term-" + (d % terms) + "-" + padding);
        }
        withColumn(
            singleValued(docValues),
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            roomForEveryTerm,
            (metadata, reader) -> {
                assertTrue("the terms earn a dictionary", reader.hasDictionary());
                assertThat("some values escaped it", reader.escapeCount(), greaterThan(0L));
                final int page = 256;
                final int[] docs = new int[docValues.length];
                for (int d = 0; d < docs.length; d++) {
                    docs[d] = d;
                }
                final long[] charged = { 0 };
                final PageBudget budget = bytes -> charged[0] += bytes;
                for (int from = 0; from + page <= docs.length; from += page) {
                    final Rebuilt rebuilt = new Rebuilt();
                    assertTrue("page served", reader.readBlock(docs, from, page, rebuilt, budget));
                    assertFalse("values, not ordinals, at " + from, rebuilt.wasOrdinals);
                    for (int i = 0; i < page; i++) {
                        assertEquals("document " + (from + i), docValues[from + i], rebuilt.values.get(i));
                    }
                }
                // The page's storage is kept between pages and only grows, so this is the most any page took.
                long pageBytes = 0;
                for (int i = 0; i < page; i++) {
                    pageBytes += docValues[i].length;
                }
                assertThat("a page's values were copied into its storage", charged[0], lessThan(pageBytes));
            }
        );
    }

    private void assertPage(StringColumnReader reader, BytesRef[] docValues, int[] docs, int offset, int count, Shape shape)
        throws IOException {
        final Rebuilt rebuilt = new Rebuilt();
        assertTrue("page served", reader.readBlock(docs, offset, count, rebuilt));
        if (shape == Shape.ORDINALS) {
            assertTrue("expected ordinals at page " + offset, rebuilt.wasOrdinals);
        }
        if (shape == Shape.VALUES) {
            assertFalse("expected values at page " + offset, rebuilt.wasOrdinals);
        }
        assertEquals("page size at " + offset, count, rebuilt.values.size());
        for (int i = 0; i < count; i++) {
            assertEquals("doc " + docs[offset + i], docValues[docs[offset + i]], rebuilt.values.get(i));
        }
    }

    /** Rebuilds a page into plain values, whichever shape it arrived in. */
    private static final class Rebuilt extends ValuesSink {
        private final List<BytesRef> values = new ArrayList<>();

        @Override
        protected void page(List<BytesRef> pageValues, int[] valueCounts, int docCount) {
            values.addAll(pageValues);
        }
    }
}
