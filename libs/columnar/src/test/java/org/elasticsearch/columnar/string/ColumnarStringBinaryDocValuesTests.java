/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.columnar.substrate.ColumnIterator;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.columnar.ColumnarTestUtils.randomValidBlockSize;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * The {@code BinaryDocValues} surface of a string column, beyond the {@code nextDoc} + {@code binaryValue} scan
 * the round-trip tests cover. The positioning methods delegate to {@code ColumnIterator}, whose own behaviour is
 * covered by {@code ColumnIteratorTests}; what these assert is that arriving at a document by seeking rather
 * than by scanning still yields that document's value — the rank to value-address to bytes chain is the part
 * that could be wrong without any of the delegation being wrong.
 */
public class ColumnarStringBinaryDocValuesTests extends ColumnarStringTestCase {

    private static final DictionaryPolicy ROOMY = new DictionaryPolicy(512 * 1024, 0.5, 0.2);

    public void testAdvanceExactOnDenseColumn() throws IOException {
        final BytesRef[] docValues = dense(between(50, 500));
        withSurface(docValues, dv -> {
            // Non-decreasing targets, as the doc-values contract requires.
            for (int doc = 0; doc < docValues.length; doc += between(1, 5)) {
                assertTrue("doc " + doc + " has a value", dv.advanceExact(doc));
                assertEquals("doc " + doc, doc, dv.docID());
                assertEquals("doc " + doc, docValues[doc], single(dv));
            }
        });
    }

    public void testAdvanceExactOnSparseColumn() throws IOException {
        final BytesRef[] docValues = sparse(between(200, 800));
        withSurface(docValues, dv -> {
            for (int doc = 0; doc < docValues.length; doc += between(1, 5)) {
                final boolean present = dv.advanceExact(doc);
                assertEquals("presence at doc " + doc, docValues[doc] != null, present);
                if (present) {
                    assertEquals("doc " + doc, docValues[doc], single(dv));
                }
            }
        });
    }

    /** A run of documents holding a value is reported to its end, so a consumer can take it whole. */
    public void testRunOfDocuments() throws IOException {
        final BytesRef[] dense = dense(between(50, 500));
        withSurface(dense, dv -> {
            assertEquals(0, dv.nextDoc());
            assertEquals("every document holds a value", dense.length, dv.docIDRunEnd());
        });
        final BytesRef[] sparse = sparse(between(200, 800));
        withSurface(sparse, dv -> {
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                final int runEnd = dv.docIDRunEnd();
                assertTrue("a run holds the document it is asked at", runEnd > doc);
                for (int d = doc; d < runEnd; d++) {
                    assertNotNull("document " + d + " is inside a run", sparse[d]);
                }
            }
        });
    }

    /** Re-asking for the current document must not move the cursor or change the value. */
    public void testAdvanceExactIsRepeatable() throws IOException {
        final BytesRef[] docValues = dense(between(20, 100));
        final int target = between(0, docValues.length - 1);
        withSurface(docValues, dv -> {
            assertTrue(dv.advanceExact(target));
            final BytesRef first = single(dv);
            assertTrue("re-asking for the same target", dv.advanceExact(target));
            assertEquals(target, dv.docID());
            assertEquals(first, single(dv));
            assertEquals(docValues[target], single(dv));
        });
    }

    public void testAdvanceLandsOnOrAfterTarget() throws IOException {
        final BytesRef[] docValues = sparse(between(200, 800));
        withSurface(docValues, dv -> {
            int target = 0;
            while (target < docValues.length) {
                final int landed = dv.advance(target);
                final int expected = nextPresent(docValues, target);
                assertEquals("advance(" + target + ")", expected, landed);
                if (landed == DocIdSetIterator.NO_MORE_DOCS) {
                    break;
                }
                // Landing on a present doc, whether target itself or the next one after a gap.
                assertEquals("doc " + landed, docValues[landed], single(dv));
                target = landed + between(1, 10);
            }
        });
    }

    public void testAdvancePastLastValueExhausts() throws IOException {
        final BytesRef[] docValues = dense(between(10, 50));
        withSurface(docValues, dv -> assertEquals(DocIdSetIterator.NO_MORE_DOCS, dv.advance(docValues.length)));
    }

    public void testIntoBitSetWithinRange() throws IOException {
        final BytesRef[] docValues = sparse(between(200, 600));
        final int upTo = between(1, docValues.length);
        withSurface(docValues, dv -> {
            assertNotEquals(DocIdSetIterator.NO_MORE_DOCS, dv.nextDoc());
            final int from = dv.docID();
            final FixedBitSet bitSet = new FixedBitSet(docValues.length);
            dv.intoBitSet(upTo, bitSet, 0);
            for (int doc = 0; doc < docValues.length; doc++) {
                final boolean expected = doc >= from && doc < upTo && docValues[doc] != null;
                assertEquals("bit " + doc, expected, bitSet.get(doc));
            }
        });
    }

    /** Past the last document, so every remaining value is filled in and the iterator is left exhausted. */
    public void testIntoBitSetPastLastDoc() throws IOException {
        final BytesRef[] docValues = sparse(between(100, 400));
        withSurface(docValues, dv -> {
            assertNotEquals(DocIdSetIterator.NO_MORE_DOCS, dv.nextDoc());
            final int from = dv.docID();
            final FixedBitSet bitSet = new FixedBitSet(docValues.length);
            dv.intoBitSet(docValues.length, bitSet, 0);
            for (int doc = from; doc < docValues.length; doc++) {
                assertEquals("bit " + doc, docValues[doc] != null, bitSet.get(doc));
            }
            assertEquals(DocIdSetIterator.NO_MORE_DOCS, dv.docID());
        });
    }

    /** {@code upTo} at the current document sets nothing, because the range it covers is empty. */
    public void testIntoBitSetAtCurrentDocIsNoOp() throws IOException {
        final BytesRef[] docValues = dense(between(10, 100));
        withSurface(docValues, dv -> {
            assertNotEquals(DocIdSetIterator.NO_MORE_DOCS, dv.nextDoc());
            final int current = dv.docID();
            final FixedBitSet bitSet = new FixedBitSet(docValues.length);
            dv.intoBitSet(current, bitSet, 0);
            assertEquals("no bits set", 0, bitSet.cardinality());
            assertEquals("iterator did not move", current, dv.docID());
        });
    }

    /** With an offset, bit {@code d - offset} stands for document {@code d}. */
    public void testIntoBitSetWithOffset() throws IOException {
        final BytesRef[] docValues = sparse(between(200, 600));
        withSurface(docValues, dv -> {
            assertNotEquals(DocIdSetIterator.NO_MORE_DOCS, dv.nextDoc());
            final int offset = dv.docID();
            final int upTo = between(offset, docValues.length);
            final FixedBitSet bitSet = new FixedBitSet(docValues.length);
            dv.intoBitSet(upTo, bitSet, offset);
            for (int doc = offset; doc < upTo; doc++) {
                assertEquals("bit for doc " + doc, docValues[doc] != null, bitSet.get(doc - offset));
            }
        });
    }

    /** A scan holds at least the longest value, and a column that holds no bytes reports none. */
    public void testBytesToChargeBoundsTheLongestValue() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        int longest = 0;
        for (int d = 0; d < docSlots.length; d++) {
            final String value = randomBoolean() ? "term-" + (d % 3) : randomAlphaOfLengthBetween(1, 200);
            longest = Math.max(longest, value.length());
            docSlots[d] = new BytesRef[] { new BytesRef(value) };
        }
        final int longestValue = longest;
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            assertThat(dv.bytesToCharge(), greaterThanOrEqualTo((long) longestValue));
        });
        withColumn(
            new BytesRef[][] { null, null },
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            ROOMY,
            (metadata, reader) -> {
                assertEquals(0L, new ColumnarStringBinaryDocValues(reader, reader.iterator(), false).bytesToCharge());
            }
        );
    }

    public void testCostIsTheNumberOfDocumentsWithAValue() throws IOException {
        final BytesRef[] docValues = sparse(between(100, 500));
        final int numDocsWithField = numDocsWithField(docValues);
        withSurface(docValues, dv -> assertEquals(numDocsWithField, dv.cost()));
    }

    /**
     * Each document is answered on its own: no value, several, one escaped, or the dense ordinal of its one value.
     * A document of several slots with one non-null slot holds one value, and a null slot is no value.
     */
    public void testDenseTermOrdinalAnswersForEachDocument() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            final BytesRef term = new BytesRef(terms[d % terms.length]);
            final BytesRef other = new BytesRef(terms[(d + 1) % terms.length]);
            docSlots[d] = switch (d % 7) {
                case 0 -> null;
                case 1 -> new BytesRef[] { term };
                case 2 -> new BytesRef[] { null };
                case 3 -> new BytesRef[] { term, other };
                case 4 -> new BytesRef[] { null, term };
                case 5 -> new BytesRef[] { new BytesRef("escaped-" + d) };
                case 6 -> new BytesRef[] { null, null };
                default -> throw new IllegalStateException();
            };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            assertTrue(reader.hasDictionary());
            int escaped = 0;
            int inDictionary = 0;
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                final List<BytesRef> valued = Arrays.stream(docSlots[doc]).filter(slot -> slot != null).toList();
                assertEquals("count at doc " + doc, valued.size(), dv.nonNullValueCount());
                final int ordinal = dv.denseTermOrdinal();
                if (valued.isEmpty()) {
                    assertEquals("doc " + doc, StringColumnSource.NO_VALUE, ordinal);
                } else if (valued.size() > 1) {
                    assertEquals("doc " + doc, StringColumnSource.MULTI_VALUED, ordinal);
                } else if (ordinal == StringColumnSource.ESCAPED) {
                    escaped++;
                    assertEquals("doc " + doc, valued.get(0), dv.escapedValue(new BytesRef()));
                } else {
                    inDictionary++;
                    assertThat("an ordinal from zero", ordinal, greaterThanOrEqualTo(0));
                    assertThat("and below the dictionary's size", ordinal, lessThan(reader.dictionarySize()));
                    assertEquals("doc " + doc, valued.get(0), dv.termAt(ordinal, new BytesRef()));
                }
            }
            assertThat("some values are in the dictionary", inDictionary, greaterThan(0));
            assertThat("and some escaped", escaped, greaterThan(0));
        });
    }

    /**
     * A column of one slot a document, where a slot is its own address, answers as a column of several does: no value for a
     * null slot, the dense ordinal of a term in the dictionary, or {@link StringColumnSource#ESCAPED} with the bytes.
     */
    public void testDenseTermOrdinalOnAOneSlotColumn() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            docSlots[d] = switch (d % 4) {
                case 0 -> null;
                case 1 -> new BytesRef[] { new BytesRef(terms[d % terms.length]) };
                case 2 -> new BytesRef[] { null };
                case 3 -> new BytesRef[] { new BytesRef("escaped-" + d) };
                default -> throw new IllegalStateException();
            };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertFalse("one slot a document", reader.hasValueAddresses());
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            int escaped = 0;
            int inDictionary = 0;
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                final BytesRef value = docSlots[doc][0];
                final int ordinal = dv.denseTermOrdinal();
                if (value == null) {
                    assertEquals("doc " + doc, StringColumnSource.NO_VALUE, ordinal);
                } else if (ordinal == StringColumnSource.ESCAPED) {
                    escaped++;
                    assertEquals("doc " + doc, value, dv.escapedValue(new BytesRef()));
                } else {
                    inDictionary++;
                    assertThat("an ordinal from zero", ordinal, greaterThanOrEqualTo(0));
                    assertThat("and below the dictionary's size", ordinal, lessThan(reader.dictionarySize()));
                    assertEquals("doc " + doc, value, dv.termAt(ordinal, new BytesRef()));
                }
            }
            assertThat("some values are in the dictionary", inDictionary, greaterThan(0));
            assertThat("and some escaped", escaped, greaterThan(0));
        });
    }

    /**
     * The escaped value is only for the call straight after an {@link StringColumnSource#ESCAPED} answer. After a document
     * that holds no value, or several, there is no slot to read, and an earlier document's value must not come back.
     */
    public void testEscapedValueIsNotLeftOverFromAnEarlierDocument() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            // Terms that repeat a lot, so the column has a dictionary, and values that appear once, which escape it.
            final BytesRef term = new BytesRef(terms[d % terms.length]);
            docSlots[d] = switch (d % 7) {
                case 0 -> new BytesRef[] { new BytesRef("escaped-" + d) };
                case 1 -> new BytesRef[] { null };
                case 2 -> new BytesRef[] { term, new BytesRef(terms[(d + 1) % terms.length]) };
                case 3, 4, 5 -> new BytesRef[] { term };
                case 6 -> new BytesRef[] { new BytesRef("escaped-" + d), term };
                default -> throw new IllegalStateException();
            };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            boolean escapedBefore = false;
            int checked = 0;
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                final int answer = dv.denseTermOrdinal();
                if (answer == StringColumnSource.ESCAPED) {
                    escapedBefore = true;
                } else if ((answer == StringColumnSource.NO_VALUE || answer == StringColumnSource.MULTI_VALUED) && escapedBefore) {
                    expectThrows(AssertionError.class, () -> dv.escapedValue(new BytesRef()));
                    checked++;
                }
            }
            assertThat("some document answered with no value or several after an escaped one", checked, greaterThan(0));
        });
    }

    /** A term is looked up by ordinal at any time, not only for the document just visited. */
    public void testTermAtLooksUpAnyOrdinal() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(100, 400)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = new BytesRef("term-" + (d % 5));
        }
        withColumn(
            singleValued(docValues),
            randomValidBlockSize(),
            randomChunkCodec(),
            randomTargetChunkBytes(),
            ROOMY,
            (metadata, reader) -> {
                final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), true);
                assertEquals(5, reader.dictionarySize());
                for (int ordinal = reader.dictionarySize() - 1; ordinal >= 0; ordinal--) {
                    assertEquals(new BytesRef("term-" + ordinal), dv.termAt(ordinal, new BytesRef()));
                }
            }
        );
    }

    /** A column with no dictionary has no ordinals, and says so. */
    public void testNoDictionaryMeansNoOrdinals() throws IOException {
        final BytesRef[] docValues = dense(between(20, 100));
        withSurface(docValues, dv -> {
            assertFalse(dv.reader().hasDictionary());
            assertTrue(dv.advanceExact(0));
            expectThrows(IllegalStateException.class, dv::denseTermOrdinal);
        });
    }

    private interface SurfaceCheck {
        void check(ColumnarStringBinaryDocValues dv) throws IOException;
    }

    /**
     * The ingest cursor over a foreign binary field: it splits each document's payload back into the slots
     * that went into it, and hands every position it is asked for to the field it wraps.
     */
    public void testDecodePayloadsSplitsWhatTheMapperWrote() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(20, 300), 5, true, true);
        final StringColumnValues cursor = ColumnarStringBinaryDocValues.decodePayloads(payloadsOver(docSlots));
        assertEquals("cost", present(docSlots), cursor.cost());
        int seen = 0;
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            assertEquals("docID follows the field", doc, cursor.docID());
            assertEquals("slot count at doc " + doc, docSlots[doc].length, cursor.valueCount());
            assertEquals("null count at doc " + doc, nulls(docSlots[doc]), cursor.nullCount());
            for (int slot = 0; slot < docSlots[doc].length; slot++) {
                cursor.nextValue();
                assertEquals("doc " + doc + " slot " + slot, docSlots[doc][slot], slotOf(cursor));
            }
            seen++;
        }
        assertEquals("documents with a value", present(docSlots), seen);
    }

    /**
     * The ingest cursor reads a document's payload only once something asks about its slots. A pass that
     * only moves through the documents — a sparse column's presence — therefore reads no payload at all,
     * and a pass that does ask reads each document's payload exactly once, whichever of the slot methods
     * asks first, and gets what an eager split of the same payload would have given.
     */
    public void testDecodePayloadsReadsAPayloadOnlyWhenAsked() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(50, 400), 5, true, true);
        final long[] reads = new long[1];
        final StringColumnValues cursor = ColumnarStringBinaryDocValues.decodePayloads(counting(payloadsOver(docSlots), reads));

        // Moving alone reads nothing, by nextDoc and by advance.
        int moved = 0;
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = randomBoolean()
            ? cursor.nextDoc()
            : cursor.advance(doc + 1)) {
            assertEquals("docID follows the field", doc, cursor.docID());
            moved++;
        }
        assertEquals("documents moved through", present(docSlots), moved);
        assertEquals("payloads read by a walk that asks nothing", 0L, reads[0]);

        // Asking reads once per document, and answers as an eager split would.
        final StringColumnValues asked = ColumnarStringBinaryDocValues.decodePayloads(counting(payloadsOver(docSlots), reads));
        final StringBinaryPayload.Decoder eager = new StringBinaryPayload.Decoder();
        long expectedReads = 0;
        for (int doc = asked.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = asked.nextDoc()) {
            expectedReads++;
            final int eagerCount = eager.reset(encode(docSlots[doc]));
            final int eagerNulls = eager.nullSlotCount();
            // Whichever is asked first splits the payload; the others find it split.
            switch (between(0, 2)) {
                case 0 -> {
                    assertEquals("slot count at doc " + doc, eagerCount, asked.valueCount());
                    assertEquals("null count at doc " + doc, eagerNulls, asked.nullCount());
                }
                case 1 -> {
                    assertEquals("null count at doc " + doc, eagerNulls, asked.nullCount());
                    assertEquals("slot count at doc " + doc, eagerCount, asked.valueCount());
                }
                default -> {
                    // Straight to the slots, as a walk that trusts the count it was given would.
                }
            }
            for (int slot = 0; slot < eagerCount; slot++) {
                asked.nextValue();
                final BytesRef expected = eager.next();
                assertEquals("doc " + doc + " slot " + slot, expected, asked.value());
                assertEquals("doc " + doc + " slot " + slot, expected == null ? -1 : expected.length, asked.valueLength());
            }
            assertEquals("slot count asked after the slots at doc " + doc, eagerCount, asked.valueCount());
            assertEquals("payloads read so far", expectedReads, reads[0]);
        }
        assertEquals("one read a document", present(docSlots), reads[0]);
    }

    /** The same cursor driven by {@code advance}, which ingest and merge never use. */
    public void testDecodePayloadsAdvances() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(50, 400), 3, true, true);
        final StringColumnValues cursor = ColumnarStringBinaryDocValues.decodePayloads(payloadsOver(docSlots));
        int target = 0;
        while (target < docSlots.length) {
            final int expected = nextPresent(docSlots, target);
            final int landed = cursor.advance(target);
            if (expected == DocIdSetIterator.NO_MORE_DOCS) {
                assertEquals("past the last value", DocIdSetIterator.NO_MORE_DOCS, landed);
                break;
            }
            assertEquals("advance(" + target + ")", expected, landed);
            assertEquals("slot count", docSlots[landed].length, cursor.valueCount());
            cursor.nextValue();
            assertEquals("first slot at doc " + landed, docSlots[landed][0], slotOf(cursor));
            target = landed + 1;
        }
        assertEquals("past the end", DocIdSetIterator.NO_MORE_DOCS, cursor.advance(docSlots.length));
    }

    /**
     * The surface hands back the payload the mapper wrote — rebuilt from the stored slots rather than kept, so the bytes have to match
     * what an independent encoding of the same slots produces.
     */
    public void testBinaryValueRebuildsThePayload() throws IOException {
        final BytesRef[][] docSlots = randomDocSlots(between(20, 300), 6, true, true);
        withColumn(docSlots, (metadata, reader) -> {
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                assertEquals("doc " + doc, encode(docSlots[doc]), dv.binaryValue());
            }
        });
    }

    /**
     * A single-valued surface hands back each document's value as its own bytes, with no payload around it, whether it
     * got there by scanning or by seeking. Over a plain column and over a dictionary one that let a value escape, since
     * those resolve a value differently; the empty string is among the values, and must not read as absent.
     */
    public void testSingleValuedBinaryValueIsTheBareValue() throws IOException {
        final String[] terms = { "alpha", "bravo", "" };
        final BytesRef[] docValues = new BytesRef[between(400, 1200)];
        for (int d = 0; d < docValues.length; d++) {
            if (random().nextInt(5) == 0) {
                continue;
            }
            docValues[d] = d % 9 == 4 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        for (boolean dictionary : new boolean[] { false, true }) {
            final DictionaryPolicy policy = dictionary ? ROOMY : DictionaryPolicy.NONE;
            withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), policy, (metadata, reader) -> {
                assertEquals("dictionary", dictionary, reader.hasDictionary());
                final ColumnarStringBinaryDocValues scan = new ColumnarStringBinaryDocValues(reader, reader.iterator(), true);
                int seen = 0;
                for (int doc = scan.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = scan.nextDoc()) {
                    assertEquals("doc " + doc, docValues[doc], scan.binaryValue());
                    seen++;
                }
                assertEquals("documents with a value", present(docValues), seen);

                final ColumnarStringBinaryDocValues seek = new ColumnarStringBinaryDocValues(reader, reader.iterator(), true);
                for (int doc = 0; doc < docValues.length; doc += between(1, 7)) {
                    final boolean found = seek.advanceExact(doc);
                    assertEquals("presence at doc " + doc, docValues[doc] != null, found);
                    if (found) {
                        assertEquals("doc " + doc, docValues[doc], seek.binaryValue());
                    }
                }
            });
        }
    }

    /**
     * The ingest cursor over a foreign single-valued field: every document it lands on holds exactly one slot, which is
     * the blob itself, and it hands every position to the field it wraps.
     */
    public void testDecodeRawValuesTakesEachBlobAsTheValue() throws IOException {
        final BytesRef[] docValues = sparse(between(20, 300));
        docValues[between(0, docValues.length - 1)] = new BytesRef("");
        final StringColumnValues cursor = ColumnarStringBinaryDocValues.decodeRawValues(rawOver(docValues));
        assertEquals("cost", present(docValues), cursor.cost());
        int seen = 0;
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            assertEquals("docID follows the field", doc, cursor.docID());
            assertEquals("slot count at doc " + doc, 1, cursor.valueCount());
            assertEquals("null count at doc " + doc, 0, cursor.nullCount());
            cursor.nextValue();
            assertEquals("doc " + doc, docValues[doc], slotOf(cursor));
            seen++;
        }
        assertEquals("documents with a value", present(docValues), seen);
    }

    /** The same cursor driven by {@code advance}, which ingest and merge never use. */
    public void testDecodeRawValuesAdvances() throws IOException {
        final BytesRef[] docValues = sparse(between(50, 400));
        final StringColumnValues cursor = ColumnarStringBinaryDocValues.decodeRawValues(rawOver(docValues));
        int target = 0;
        while (target < docValues.length) {
            final int expected = nextPresent(docValues, target);
            final int landed = cursor.advance(target);
            if (expected == DocIdSetIterator.NO_MORE_DOCS) {
                assertEquals("past the last value", DocIdSetIterator.NO_MORE_DOCS, landed);
                break;
            }
            assertEquals("advance(" + target + ")", expected, landed);
            assertEquals("slot count", 1, cursor.valueCount());
            cursor.nextValue();
            assertEquals("value at doc " + landed, docValues[landed], slotOf(cursor));
            target = landed + between(1, 5);
        }
        assertEquals("past the end", DocIdSetIterator.NO_MORE_DOCS, cursor.advance(docValues.length));
    }

    /** A null slot survives the column and comes back distinguishable from the empty string beside it. */
    public void testNullSlotsSurviveTheColumn() throws IOException {
        final BytesRef empty = new BytesRef("");
        final BytesRef[][] docSlots = {
            { null, new BytesRef("a") },
            { empty, null, empty },
            { new BytesRef("b") },
            { null, null, new BytesRef("c"), null },
            { new BytesRef("d"), empty } };
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), 64, (metadata, reader) -> {
            assertEquals("null slots recorded", numNullSlots(docSlots), metadata.numNullSlots());
            assertEquals("null slots counted by hand", 5L, numNullSlots(docSlots));
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                assertEquals("doc " + doc, encode(docSlots[doc]), dv.binaryValue());
            }
            // Asked out of order, which is what sends the null cursor back through its binary search.
            final ColumnIterator iterator = reader.iterator();
            assertTrue(iterator.advanceExact(3));
            final long first = reader.firstValueAddress(iterator.rank());
            assertTrue("doc 3 slot 0 is null", reader.isNullSlot(first));
            assertFalse("doc 3 slot 2 is a value", reader.isNullSlot(first + 2));
            assertTrue("re-asking behind the cursor", reader.isNullSlot(first + 1));
        });
    }

    /** A null slot survives a column that names its values with ordinals just as it does one that stores them. */
    public void testNullSlotsSurviveADictionaryColumn() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            docSlots[d] = new BytesRef[] { d % 5 == 3 ? null : new BytesRef(terms[d % terms.length]), new BytesRef(terms[d % 3]) };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected a dictionary", reader.hasDictionary());
            assertEquals("null slots recorded", numNullSlots(docSlots), metadata.numNullSlots());
            // The dictionary names every term here, and a null is named too rather than escaping. A reader
            // answering from the ordinals alone gives up on a column that let anything escape, so a null
            // costing an escape would cost that column the ordinals entirely.
            assertEquals("a null does not escape", 0L, reader.escapeCount());
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                assertEquals("doc " + doc, encode(docSlots[doc]), dv.binaryValue());
            }
        });
    }

    /**
     * A null and an empty string in the same dictionary column. Both are zero bytes, so what separates them
     * is the reserved ordinal — and it has to, because a query resolved against the dictionary answers for
     * the empty term by its ordinal and must not answer for the nulls with it.
     */
    public void testDictionaryTellsANullFromTheEmptyTerm() throws IOException {
        final BytesRef empty = new BytesRef("");
        final BytesRef[][] docSlots = new BytesRef[between(400, 1200)][];
        for (int d = 0; d < docSlots.length; d++) {
            // Both often enough that the empty string earns a dictionary entry of its own.
            docSlots[d] = switch (d % 4) {
                case 0 -> new BytesRef[] { empty };
                case 1 -> new BytesRef[] { null, new BytesRef("kept-" + (d % 3)) };
                case 2 -> new BytesRef[] { empty, null };
                default -> new BytesRef[] { new BytesRef("kept-" + (d % 3)) };
            };
        }
        withColumn(docSlots, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected a dictionary", reader.hasDictionary());
            assertEquals("a null does not escape", 0L, reader.escapeCount());

            final ColumnIterator iterator = reader.iterator();
            assertTrue(iterator.advanceExact(2));
            final long first = reader.firstValueAddress(iterator.rank());
            assertFalse("doc 2 slot 0 is the empty string", reader.isNullSlot(first));
            assertTrue("doc 2 slot 1 is null", reader.isNullSlot(first + 1));
            assertEquals("the empty string reads back as itself", empty, reader.valueAt(first));
            assertNull("a null reads back as null", reader.valueAt(first + 1));
            final DictionaryStringColumnReader dictionary = (DictionaryStringColumnReader) reader;
            assertNotEquals(
                "a null takes an ordinal the empty term does not",
                dictionary.ordinalAt(first),
                dictionary.ordinalAt(first + 1)
            );
            assertEquals(
                "and that ordinal is the reserved one, below every term",
                StringColumnMetadata.Dictionary.NULL_ORDINAL,
                dictionary.ordinalAt(first + 1)
            );

            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                assertEquals("doc " + doc, encode(docSlots[doc]), dv.binaryValue());
            }
        });
    }

    /** The merge cursor over a written column, driven by {@code advance} rather than a walk. */
    public void testDirectValuesAdvances() throws IOException {
        final BytesRef[] docValues = new BytesRef[between(50, 400)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = randomBoolean() ? null : new BytesRef("v" + d);
        }
        withSurface(docValues, dv -> {
            final StringColumnValues cursor = dv.directValues();
            int target = 0;
            while (target < docValues.length) {
                final int expected = nextPresent(docValues, target);
                final int landed = cursor.advance(target);
                if (expected == DocIdSetIterator.NO_MORE_DOCS) {
                    assertEquals("past the last value", DocIdSetIterator.NO_MORE_DOCS, landed);
                    return;
                }
                assertEquals("advance(" + target + ")", expected, landed);
                assertEquals("value count", 1, cursor.valueCount());
                cursor.nextValue();
                assertEquals("value at doc " + landed, docValues[landed], cursor.value());
                target = landed + 1;
            }
        });
    }

    /** Documents that have a value, which is what a cursor over the column walks. */
    private static int present(BytesRef[] docValues) {
        int count = 0;
        for (BytesRef value : docValues) {
            if (value != null) {
                count++;
            }
        }
        return count;
    }

    private static int present(BytesRef[][] docSlots) {
        int count = 0;
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                count++;
            }
        }
        return count;
    }

    private static int nulls(BytesRef[] slots) {
        int count = 0;
        for (BytesRef slot : slots) {
            if (slot == null) {
                count++;
            }
        }
        return count;
    }

    /**
     * The payload a document's slots encode to, through a builder of its own and deep-copied. Every use here
     * compares it against, or feeds it to, something reading out of another builder's buffer, so it has to own
     * its bytes rather than be a view that the next document overwrites.
     */
    private static BytesRef encode(BytesRef[] slots) {
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(Arrays.asList(slots)));
    }

    /** The slot a cursor is on, as the test describes it: {@code null} for a null slot, the bytes otherwise. */
    private static BytesRef slotOf(StringColumnValues cursor) throws IOException {
        return cursor.value();
    }

    /**
     * An in-memory binary field carrying each document's slots as the payload a columnar keyword field
     * writes, standing in for the mapper on the other side of the ingest hop.
     */
    private static BinaryDocValues payloadsOver(BytesRef[][] docSlots) {
        return new BinaryDocValues() {
            private int doc = -1;

            @Override
            public BytesRef binaryValue() {
                return encode(docSlots[doc]);
            }

            @Override
            public boolean advanceExact(int target) {
                doc = target;
                return docSlots[target] != null;
            }

            @Override
            public int docID() {
                return doc >= docSlots.length ? NO_MORE_DOCS : doc;
            }

            @Override
            public int nextDoc() {
                return advance(doc + 1);
            }

            @Override
            public int advance(int target) {
                for (doc = target; doc < docSlots.length; doc++) {
                    if (docSlots[doc] != null) {
                        return doc;
                    }
                }
                doc = NO_MORE_DOCS;
                return NO_MORE_DOCS;
            }

            @Override
            public long cost() {
                return present(docSlots);
            }
        };
    }

    /** {@code in} with every {@code binaryValue} call counted into {@code reads}; the positions pass straight through. */
    private static BinaryDocValues counting(BinaryDocValues in, long[] reads) {
        return new BinaryDocValues() {
            @Override
            public BytesRef binaryValue() throws IOException {
                reads[0]++;
                return in.binaryValue();
            }

            @Override
            public boolean advanceExact(int target) throws IOException {
                return in.advanceExact(target);
            }

            @Override
            public int docID() {
                return in.docID();
            }

            @Override
            public int nextDoc() throws IOException {
                return in.nextDoc();
            }

            @Override
            public int advance(int target) throws IOException {
                return in.advance(target);
            }

            @Override
            public long cost() {
                return in.cost();
            }
        };
    }

    /**
     * An in-memory binary field carrying each document's value as its own bytes, as a {@code multi_value: false}
     * columnar keyword field writes it; a null is a document without the field.
     */
    private static BinaryDocValues rawOver(BytesRef[] docValues) {
        final BytesRef[][] docSlots = new BytesRef[docValues.length][];
        for (int d = 0; d < docValues.length; d++) {
            docSlots[d] = docValues[d] == null ? null : new BytesRef[] { docValues[d] };
        }
        final BinaryDocValues payloads = payloadsOver(docSlots);
        return new BinaryDocValues() {
            @Override
            public BytesRef binaryValue() {
                return BytesRef.deepCopyOf(docValues[payloads.docID()]);
            }

            @Override
            public boolean advanceExact(int target) throws IOException {
                return payloads.advanceExact(target);
            }

            @Override
            public int docID() {
                return payloads.docID();
            }

            @Override
            public int nextDoc() throws IOException {
                return payloads.nextDoc();
            }

            @Override
            public int advance(int target) throws IOException {
                return payloads.advance(target);
            }

            @Override
            public long cost() {
                return payloads.cost();
            }
        };
    }

    /**
     * The cursor a merge reads a dictionary column through. Moving and reading are separate, so walking it
     * has to land on every value exactly once: each value the dictionary holds answers with its ordinal
     * carried through the map, and one that escaped answers with its bytes instead.
     */
    public void testMergeCursorWalksEveryValueOnce() throws IOException {
        final String[] terms = { "alpha", "bravo", "charlie" };
        final BytesRef[] docValues = new BytesRef[between(400, 1200)];
        for (int d = 0; d < docValues.length; d++) {
            docValues[d] = d % 9 == 4 ? new BytesRef("escaped-" + d) : new BytesRef(terms[d % terms.length]);
        }
        withColumn(docValues, randomValidBlockSize(), randomChunkCodec(), randomTargetChunkBytes(), ROOMY, (metadata, reader) -> {
            assertTrue("expected a dictionary", reader.hasDictionary());
            final DictionaryStringColumnReader dictionary = (DictionaryStringColumnReader) reader;
            // A map that renames every ordinal, so a carried ordinal cannot pass by accident. Indexed by this
            // column's ordinals, which begin above the reserved null.
            final int[] ordinalMap = new int[dictionary.dictionarySize() + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL];
            for (int i = 0; i < dictionary.dictionarySize(); i++) {
                final int ordinal = StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL + i;
                ordinalMap[ordinal] = ordinal + 100;
            }
            final ColumnarStringBinaryDocValues dv = new ColumnarStringBinaryDocValues(reader, reader.iterator(), false);
            final StringColumnValues cursor = dv.directValues(ordinalMap);
            final BytesRef term = new BytesRef();

            long seen = 0;
            long escaped = 0;
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                for (int i = 0, count = cursor.valueCount(); i < count; i++) {
                    cursor.nextValue();
                    final int ordinal = cursor.ordinal();
                    if (ordinal < 0) {
                        escaped++;
                        assertEquals("escaped value at doc " + doc, docValues[doc], cursor.value());
                    } else {
                        dictionary.termAt(ordinal - 100, term);
                        assertEquals("ordinal names the value at doc " + doc, docValues[doc], term);
                        // Reading again does not move the cursor.
                        assertEquals("ordinal is stable until the cursor moves", ordinal, cursor.ordinal());
                        assertEquals("value is stable until the cursor moves", docValues[doc], cursor.value());
                    }
                    seen++;
                }
            }
            assertEquals("every value walked exactly once", metadata.numValues(), seen);
            assertThat("some values escaped", escaped, greaterThan(0L));
        });
    }

    /** Writes {@code docValues} as a column, opens it at the binary surface, and runs {@code check} over it. */
    private void withSurface(BytesRef[] docValues, SurfaceCheck check) throws IOException {
        withColumn(docValues, (metadata, reader) -> check.check(new ColumnarStringBinaryDocValues(reader, reader.iterator(), false)));
    }

    /** The current document's only value, decoded out of the one-slot payload the surface hands back. */
    private static BytesRef single(ColumnarStringBinaryDocValues dv) throws IOException {
        final StringBinaryPayload.Decoder decoder = new StringBinaryPayload.Decoder();
        assertEquals("one slot", 1, decoder.reset(dv.binaryValue()));
        return BytesRef.deepCopyOf(decoder.next());
    }

    /** The first document at or after {@code target} that has a value, or {@code NO_MORE_DOCS}. */
    private static int nextPresent(BytesRef[] docValues, int target) {
        for (int doc = target; doc < docValues.length; doc++) {
            if (docValues[doc] != null) {
                return doc;
            }
        }
        return DocIdSetIterator.NO_MORE_DOCS;
    }

    private static int nextPresent(BytesRef[][] docSlots, int target) {
        for (int doc = target; doc < docSlots.length; doc++) {
            if (docSlots[doc] != null) {
                return doc;
            }
        }
        return DocIdSetIterator.NO_MORE_DOCS;
    }

    private BytesRef[] dense(int maxDoc) {
        final BytesRef[] docValues = new BytesRef[maxDoc];
        for (int doc = 0; doc < maxDoc; doc++) {
            docValues[doc] = new BytesRef("value-" + doc);
        }
        return docValues;
    }

    /** Leaves gaps, but guarantees at least one value so the positioning cases have something to land on. */
    private BytesRef[] sparse(int maxDoc) {
        final BytesRef[] docValues = new BytesRef[maxDoc];
        for (int doc = 0; doc < maxDoc; doc++) {
            if (random().nextDouble() < 0.4) {
                docValues[doc] = new BytesRef("value-" + doc);
            }
        }
        int guaranteed = between(0, maxDoc - 1);
        docValues[guaranteed] = new BytesRef("value-" + guaranteed);
        return docValues;
    }
}
