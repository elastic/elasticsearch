/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.fielddata;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.StringColumnSource;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;

import static org.hamcrest.Matchers.instanceOf;

/**
 * What a column says about its own shape, which is what lets a single value check rewrite itself away
 * rather than ask every document.
 */
public class ColumnarPayloadSortableBinaryDocValuesTests extends ESTestCase {

    private static final String FIELD = "kw";

    public void testOneSlotADocumentIsSingleValued() throws IOException {
        withColumn(new String[][] { { "a" }, { "b" }, { "c" } }, values -> {
            assertEquals(SortableBinaryDocValues.ValueMode.SINGLE_VALUED, values.getValueMode());
            assertEquals(SortableBinaryDocValues.Sparsity.DENSE, values.getSparsity());
        });
    }

    /** A null slot is no value, and single valued says at most one, so a column holding them still qualifies. */
    public void testANullSlotIsStillSingleValued() throws IOException {
        withColumn(new String[][] { { "a" }, { null }, { "c" } }, values -> {
            assertEquals(SortableBinaryDocValues.ValueMode.SINGLE_VALUED, values.getValueMode());
        });
    }

    public void testASecondSlotIsNotSingleValued() throws IOException {
        withColumn(new String[][] { { "a" }, { "b", "c" } }, values -> {
            assertNotEquals(SortableBinaryDocValues.ValueMode.SINGLE_VALUED, values.getValueMode());
        });
    }

    /** A document the field is absent from leaves the column short of the segment, which is sparse. */
    public void testAColumnMissingDocumentsIsSparse() throws IOException {
        withColumn(new String[][] { { "a" }, null, { "c" } }, values -> {
            assertEquals(SortableBinaryDocValues.Sparsity.SPARSE, values.getSparsity());
        });
    }

    /** What an aggregation that only counts does: advance, take the count, never read a value. */
    public void testCountingReadsNoValue() throws IOException {
        final String[][] docs = { { "a" }, { "b", "c" }, { null }, { "d", null, "e" }, null, { "f", "g", "h" } };
        withColumn(docs, values -> {
            assertTrue(values.advanceExact(0));
            assertEquals(1, values.docValueCount());
            assertTrue(values.advanceExact(1));
            assertEquals(2, values.docValueCount());
            assertFalse("a document of one null slot holds no value", values.advanceExact(2));
            assertEquals(0, values.docValueCount());
            assertTrue(values.advanceExact(3));
            assertEquals("the null slot does not count", 2, values.docValueCount());
            assertFalse("the field is absent", values.advanceExact(4));
            assertTrue(values.advanceExact(5));
            assertEquals(3, values.docValueCount());
        });
    }

    /** The values are still there once something asks for them, after a count that did not. */
    public void testValuesSurviveACountThatDidNotReadThem() throws IOException {
        final String[] second = randomBoolean() ? new String[] { "d", null, "c" } : new String[] { "d", "c" };
        withColumn(new String[][] { { "b", "a" }, second }, values -> {
            assertTrue(values.advanceExact(0));
            assertEquals(2, values.docValueCount());
            assertTrue(values.advanceExact(1));
            assertEquals(2, values.docValueCount());
            assertEquals(new BytesRef("d"), values.nextValue());
            assertEquals(new BytesRef("c"), values.nextValue());
            assertTrue(values.advanceExact(0));
            assertEquals(new BytesRef("b"), values.nextValue());
            assertEquals(new BytesRef("a"), values.nextValue());
        });
    }

    /** Nothing is put in order on the way out: the slots come back as the column holds them. */
    public void testValuesComeBackInTheOrderTheyWereWritten() throws IOException {
        withColumn(new String[][] { { "c", "a", "b" } }, values -> {
            assertEquals(SortableBinaryDocValues.ValueOrder.ARRAY, values.getValueOrder());
            assertTrue(values.advanceExact(0));
            assertEquals(3, values.docValueCount());
            assertEquals(new BytesRef("c"), values.nextValue());
            assertEquals(new BytesRef("a"), values.nextValue());
            assertEquals(new BytesRef("b"), values.nextValue());
        });
    }

    /** Values that happen to have been written ascending are handed back as they are, like any others. */
    public void testValuesWrittenAscendingComeBackAscending() throws IOException {
        withColumn(new String[][] { { "a", "b", "c" } }, values -> {
            assertTrue(values.advanceExact(0));
            assertEquals(new BytesRef("a"), values.nextValue());
            assertEquals(new BytesRef("b"), values.nextValue());
            assertEquals(new BytesRef("c"), values.nextValue());
        });
    }

    /** A document holding one value is handed it straight off the column, and every document gets its own. */
    public void testEveryDocumentReadsItsOwnValue() throws IOException {
        final String[][] docs = { { "a" }, { "b" }, { null }, { "c" }, null, { "d" } };
        withColumn(docs, values -> {
            assertEquals(SortableBinaryDocValues.ValueMode.SINGLE_VALUED, values.getValueMode());
            assertTrue(values.advanceExact(0));
            assertEquals(new BytesRef("a"), values.nextValue());
            assertTrue(values.advanceExact(1));
            assertEquals(new BytesRef("b"), values.nextValue());
            assertFalse(values.advanceExact(2));
            assertTrue(values.advanceExact(3));
            assertEquals(new BytesRef("c"), values.nextValue());
            assertFalse(values.advanceExact(4));
            assertTrue(values.advanceExact(5));
            assertEquals(new BytesRef("d"), values.nextValue());
        });
    }

    /** Reading a document twice gives the same value both times. */
    public void testADocumentCanBeReadAgain() throws IOException {
        withColumn(new String[][] { { "a" }, { "b" } }, values -> {
            assertTrue(values.advanceExact(1));
            assertEquals(new BytesRef("b"), values.nextValue());
            assertTrue(values.advanceExact(1));
            assertEquals(new BytesRef("b"), values.nextValue());
        });
    }

    /** This surface does not deduplicate, so a repeated value comes back as many times as it was written. */
    public void testDuplicatesAreKept() throws IOException {
        withColumn(new String[][] { { "b", "a", "b" } }, values -> {
            assertTrue(values.advanceExact(0));
            assertEquals(3, values.docValueCount());
            assertEquals(new BytesRef("b"), values.nextValue());
            assertEquals(new BytesRef("a"), values.nextValue());
            assertEquals(new BytesRef("b"), values.nextValue());
        });
    }

    /** Counting one document and reading the next, back and forth, over a column holding both shapes. */
    public void testCountingAndReadingInterleaved() throws IOException {
        final String[] third = randomBoolean() ? new String[] { "e", null, "d" } : new String[] { "e", "d" };
        withColumn(new String[][] { { "b", "a" }, { "c" }, third, { "f" } }, values -> {
            assertTrue(values.advanceExact(0));
            assertEquals(2, values.docValueCount());
            assertTrue(values.advanceExact(1));
            assertEquals(new BytesRef("c"), values.nextValue());
            assertTrue(values.advanceExact(2));
            assertEquals(2, values.docValueCount());
            assertEquals(new BytesRef("e"), values.nextValue());
            assertEquals(new BytesRef("d"), values.nextValue());
            assertTrue(values.advanceExact(3));
            assertEquals(new BytesRef("f"), values.nextValue());
            assertTrue(values.advanceExact(0));
            assertEquals(new BytesRef("b"), values.nextValue());
            assertEquals(new BytesRef("a"), values.nextValue());
        });
    }

    public void testChargesTheDecodeEstimateOfTheColumn() throws IOException {
        withColumn(new String[][] { { "a" }, { "b", "c" } }, values -> {
            final StringColumnSource column = ((ColumnarPayloadSortableBinaryDocValues) values).columnSource();
            assertThat(column, instanceOf(BytesChargeable.class));
            assertEquals(((BytesChargeable) column).bytesToCharge(), values.bytesToCharge());
        });
    }

    public void testForwardsTheDecodeEstimateOfTheUnderlyingReader() {
        long estimate = randomLongBetween(0, 1L << 20);
        var values = new ColumnarPayloadSortableBinaryDocValues(new EstimatingBinaryDocValues(estimate));

        assertEquals(estimate, values.bytesToCharge());
    }

    public void testUsesTheDefaultEstimateWhenTheUnderlyingReaderHasNone() {
        var values = new ColumnarPayloadSortableBinaryDocValues(new PlainBinaryDocValues());

        assertEquals(TrackingBinaryDocValues.ESTIMATED_SIZE, values.bytesToCharge());
    }

    private static class PlainBinaryDocValues extends BinaryDocValues {
        @Override
        public BytesRef binaryValue() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean advanceExact(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int docID() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int nextDoc() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            throw new UnsupportedOperationException();
        }
    }

    /** A reader that reports how much its decoder can allocate, as the ColumNAR doc values do. */
    private static final class EstimatingBinaryDocValues extends PlainBinaryDocValues implements BytesChargeable {
        private final long bytesToCharge;

        EstimatingBinaryDocValues(long bytesToCharge) {
            this.bytesToCharge = bytesToCharge;
        }

        @Override
        public long bytesToCharge() {
            return bytesToCharge;
        }
    }

    private interface Check {
        void check(SortableBinaryDocValues values) throws IOException;
    }

    /** {@code null} in place of a document's slots writes no field for it at all. */
    private void withColumn(String[][] docs, Check check) throws IOException {
        try (Directory dir = newDirectory()) {
            final boolean nullSlots = Arrays.stream(docs).anyMatch(slots -> slots != null && Arrays.asList(slots).contains(null));
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(columnarCodec(nullSlots)))) {
                for (String[] slots : docs) {
                    final Document doc = new Document();
                    if (slots != null) {
                        doc.add(new Field(FIELD, encode(slots), binaryDocValuesType()));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().get(0).reader();
                assertThat("the field is a column", leaf.getBinaryDocValues(FIELD), instanceOf(StringColumnSource.class));
                check.check(ColumnarPayloadSortableBinaryDocValues.from(leaf, FIELD));
            }
        }
    }

    private static BytesRef encode(String[] slots) {
        final BytesRef[] refs = new BytesRef[slots.length];
        for (int i = 0; i < slots.length; i++) {
            refs[i] = slots[i] == null ? null : new BytesRef(slots[i]);
        }
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(Arrays.asList(refs)));
    }

    private static FieldType binaryDocValuesType() {
        final FieldType type = new FieldType();
        type.setDocValuesType(DocValuesType.BINARY);
        type.freeze();
        return type;
    }

    /** Written in the current version, or in {@link FormatVersion#VERSION_VALUES_LENGTH}, the last with null slots, where needed. */
    private static Codec columnarCodec(boolean nullSlots) {
        final Codec base = TestUtil.getDefaultCodec();
        final DocValuesFormat columnar = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(
                StringColumnOptions.DEFAULT.withPolicies(
                    ColumNARDocValuesFormat.DEFAULT_DICTIONARY_POLICY,
                    ColumNARDocValuesFormat.DEFAULT_SUMMARY_POLICY
                )
            ),
            nullSlots ? FormatVersion.VERSION_VALUES_LENGTH : FormatVersion.CURRENT
        );
        return new FilterCodec(base.getName(), base) {
            private final DocValuesFormat perField = new PerFieldDocValuesFormat() {
                @Override
                public DocValuesFormat getDocValuesFormatForField(String field) {
                    return columnar;
                }
            };

            @Override
            public DocValuesFormat docValuesFormat() {
                return perField;
            }
        };
    }
}
