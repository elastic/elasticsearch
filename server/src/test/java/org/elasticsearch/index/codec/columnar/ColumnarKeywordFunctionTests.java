/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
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
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.blockloader.MockWarnings;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.ByteLengthFromBytesRefDocValuesBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.MvMaxBytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.MvMinBytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.fn.Utf8CodePointsFromOrdsBlockLoader;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import static org.hamcrest.Matchers.instanceOf;

/**
 * The functions that read one value a document from a keyword column, against what a scan over the values the document
 * holds would decide. The column answers them from what it already records rather than from the document's payload, so
 * the only thing that says it is right is that the two agree.
 */
public class ColumnarKeywordFunctionTests extends ESTestCase {

    private static final String FIELD = "kw";
    private static final CircuitBreaker NOOP = NoopCircuitBreaker.INSTANCE;

    /**
     * The extreme value of each document, which a dictionary column decides over ordinals rather than by comparing
     * terms. Escapes and nulls are the two ordinals that are not terms, so both shapes are here: an escaped value
     * sorts by its bytes wherever its ordinal sits, and a null is no value to be the extreme of.
     */
    public void testMvMaxAndMvMin() throws IOException {
        final String[][] docs = new String[between(200, 1200)][];
        for (int d = 0; d < docs.length; d++) {
            docs[d] = switch (d % 7) {
                case 0 -> new String[] { "b-" + (d % 5), "a-" + (d % 3), "c" };
                case 1 -> new String[] { "a-" + (d % 3) };
                // Rare enough to escape a dictionary built from what the column repeats, and sorting below every
                // term it holds, so an ordinal comparison would get it wrong.
                case 2 -> new String[] { "b-" + (d % 5), "AAA-escapes-" + d };
                case 3 -> new String[] { null, "c" };
                case 4 -> new String[] { null };
                case 5 -> new String[0];
                default -> new String[] { "c", "b-" + (d % 5) };
            };
        }
        for (boolean max : new boolean[] { true, false }) {
            assertLoaderMatches(
                docs,
                fieldName -> max
                    ? new MvMaxBytesRefsFromBinaryBlockLoader(fieldName, BinaryDocValuesFormat.COLUMNAR_PAYLOAD)
                    : new MvMinBytesRefsFromBinaryBlockLoader(fieldName, BinaryDocValuesFormat.COLUMNAR_PAYLOAD),
                extremes(docs, max)
            );
        }
    }

    /** What a scan over the values would decide, which is what the ordinals have to agree with. */
    private static List<Object> extremes(String[][] docs, boolean max) {
        final List<Object> expected = new ArrayList<>();
        for (String[] slots : docs) {
            String best = null;
            for (String slot : slots) {
                if (slot == null) {
                    continue;
                }
                if (best == null || (max ? slot.compareTo(best) > 0 : slot.compareTo(best) < 0)) {
                    best = slot;
                }
            }
            expected.add(best == null ? null : new BytesRef(best));
        }
        return expected;
    }

    /**
     * BYTE_LENGTH and LENGTH, which answer only for a document holding exactly one value and warn for one holding
     * more. The arity comes from the column - how many slots a document has and which of them are null - so a payload
     * is never decoded to count. Every arity is here: none, one, and several, by both nulls and real values.
     */
    public void testLengthFunctions() throws IOException {
        final String[][] docs = new String[between(200, 800)][];
        for (int d = 0; d < docs.length; d++) {
            docs[d] = switch (d % 8) {
                case 0 -> new String[] { "abc" };                     // one value
                case 1 -> new String[] { "\u00e9\u00e8" };                    // two code points, four bytes
                case 2 -> new String[] { null, "one-left" };          // one value after the nulls go
                case 3 -> new String[] { "a", "b" };                  // several: no answer, and a warning
                case 4 -> new String[] { null };                      // none
                case 5 -> new String[0];                              // none
                case 6 -> new String[] { "" };                        // one value, of no bytes
                default -> new String[] { "term-" + (d % 5) };
            };
        }
        for (boolean bytes : new boolean[] { true, false }) {
            final List<Object> expected = new ArrayList<>();
            for (String[] slots : docs) {
                String only = null;
                int nonNull = 0;
                for (String slot : slots) {
                    if (slot != null) {
                        nonNull++;
                        only = slot;
                    }
                }
                expected.add(nonNull != 1 ? null : bytes ? new BytesRef(only).length : only.codePointCount(0, only.length()));
            }
            assertLoaderMatches(
                docs,
                fieldName -> bytes
                    ? new ByteLengthFromBytesRefDocValuesBlockLoader(new MockWarnings(), fieldName, BinaryDocValuesFormat.COLUMNAR_PAYLOAD)
                    : new Utf8CodePointsFromOrdsBlockLoader(
                        new MockWarnings(),
                        fieldName,
                        ByteSizeValue.ofKb(1),
                        BinaryDocValuesFormat.COLUMNAR_PAYLOAD
                    ),
                expected
            );
        }
    }

    /**
     * Every function over a {@code multi_value: false} column, whose documents hold their value's own bytes rather than a
     * payload. A document without the field reads as null; every other holds exactly one value, so each function answers.
     */
    public void testFunctionsOverSingleValuedColumn() throws IOException {
        final String[][] docs = new String[between(200, 800)][];
        for (int d = 0; d < docs.length; d++) {
            docs[d] = switch (d % 5) {
                case 0 -> null;
                case 1 -> new String[] { "éè" };
                case 2 -> new String[] { "" };
                default -> new String[] { "term-" + (d % 7) };
            };
        }
        final List<Object> bytes = new ArrayList<>();
        final List<Object> codePoints = new ArrayList<>();
        final List<Object> values = new ArrayList<>();
        for (String[] slots : docs) {
            bytes.add(slots == null ? null : new BytesRef(slots[0]).length);
            codePoints.add(slots == null ? null : slots[0].codePointCount(0, slots[0].length()));
            values.add(slots == null ? null : new BytesRef(slots[0]));
        }
        final BinaryDocValuesFormat plain = BinaryDocValuesFormat.PLAIN;
        assertSingleValuedLoaderMatches(
            docs,
            fieldName -> new ByteLengthFromBytesRefDocValuesBlockLoader(new MockWarnings(), fieldName, plain),
            bytes
        );
        assertSingleValuedLoaderMatches(
            docs,
            fieldName -> new Utf8CodePointsFromOrdsBlockLoader(new MockWarnings(), fieldName, ByteSizeValue.ofKb(1), plain),
            codePoints
        );
        assertSingleValuedLoaderMatches(docs, fieldName -> new MvMaxBytesRefsFromBinaryBlockLoader(fieldName, plain), values);
        assertSingleValuedLoaderMatches(docs, fieldName -> new MvMinBytesRefsFromBinaryBlockLoader(fieldName, plain), values);
    }

    /** BYTE_LENGTH over documents without the field among every other shape, which read as null. */
    public void testByteLengthWithDocumentsWithoutTheField() throws IOException {
        final boolean nulls = randomBoolean();
        final String[][] docs = new String[between(200, 800)][];
        final List<Object> expected = new ArrayList<>();
        for (int d = 0; d < docs.length; d++) {
            docs[d] = switch (random().nextInt(6)) {
                case 0 -> null;
                case 1 -> new String[] { "abc" };
                case 2 -> nulls ? new String[] { null, "one-left" } : new String[] { "one-left" };
                case 3 -> new String[] { "a", "b" };
                case 4 -> new String[0];
                default -> new String[] { "term-" + (d % 5) };
            };
            String only = null;
            int nonNull = 0;
            for (String slot : docs[d] == null ? new String[0] : docs[d]) {
                if (slot != null) {
                    nonNull++;
                    only = slot;
                }
            }
            expected.add(nonNull == 1 ? new BytesRef(only).length : null);
        }
        assertLoaderMatches(
            docs,
            fieldName -> new ByteLengthFromBytesRefDocValuesBlockLoader(
                new MockWarnings(),
                fieldName,
                BinaryDocValuesFormat.COLUMNAR_PAYLOAD
            ),
            expected
        );
    }

    /** BYTE_LENGTH over a column whose values all have one length, which stores no lengths and answers from that one. */
    public void testByteLengthOfOneLengthColumn() throws IOException {
        final String[][] docs = new String[between(200, 800)][];
        final List<Object> expected = new ArrayList<>();
        for (int d = 0; d < docs.length; d++) {
            docs[d] = new String[] { "v" + (char) ('a' + d % 26) + (char) ('a' + d % 7) };
            expected.add(3);
        }
        assertLoaderMatches(
            docs,
            fieldName -> new ByteLengthFromBytesRefDocValuesBlockLoader(
                new MockWarnings(),
                fieldName,
                BinaryDocValuesFormat.COLUMNAR_PAYLOAD
            ),
            expected
        );
    }

    /**
     * BYTE_LENGTH read in pages of several sizes, and in a page naming a document more than once, against the same
     * lengths read a document at a time. The page path resolves every document at once and answers from the lengths
     * the column keeps, so what it reads has to agree with what one document at a time reads, wherever the page
     * boundaries fall.
     */
    public void testByteLengthPagesAgreeWithSingleDocuments() throws IOException {
        final boolean nulls = randomBoolean();
        final String[][] docs = new String[between(400, 1200)][];
        for (int d = 0; d < docs.length; d++) {
            docs[d] = switch (random().nextInt(6)) {
                case 0 -> null;
                case 1 -> nulls ? new String[] { null } : null;
                case 2 -> new String[] { randomAlphaOfLengthBetween(1, 12), randomAlphaOfLengthBetween(1, 12) };
                case 3 -> new String[0];
                case 4 -> nulls
                    ? new String[] { null, randomAlphaOfLengthBetween(0, 30) }
                    : new String[] { randomAlphaOfLengthBetween(0, 30) };
                default -> new String[] { randomAlphaOfLengthBetween(0, 30) };
            };
        }
        withColumn(docs, (loader, leaf) -> {
            for (int page : new int[] { 1, 2, 7, 128, docs.length }) {
                for (int from = 0; from < docs.length; from += page) {
                    final int count = Math.min(page, docs.length - from);
                    final BlockLoader.Docs wanted = docs(from, count);
                    final TestBlock asPage = (TestBlock) loader.reader(NOOP, leaf).read(TestBlock.factory(), wanted, 0, false);
                    assertEquals("positions at " + from + " in pages of " + page, count, asPage.size());
                    for (int i = 0; i < count; i++) {
                        final TestBlock alone = (TestBlock) loader.reader(NOOP, leaf)
                            .read(TestBlock.factory(), docs(from + i, 1), 0, false);
                        assertEquals("page of " + page + " document " + (from + i), alone.get(0), asPage.get(i));
                    }
                }
            }
        });
    }

    /** BYTE_LENGTH over a page naming documents more than once, which a lookup or a top-n asks for. */
    public void testByteLengthOfRepeatedDocuments() throws IOException {
        final String[][] docs = new String[between(50, 200)][];
        for (int d = 0; d < docs.length; d++) {
            docs[d] = random().nextInt(5) == 0 ? null : new String[] { randomAlphaOfLengthBetween(0, 20) };
        }
        final List<Integer> repeated = new ArrayList<>();
        for (int d = 0; d < docs.length; d++) {
            repeated.add(d);
            if (random().nextBoolean()) {
                repeated.add(d);
            }
        }
        final int[] wanted = repeated.stream().mapToInt(Integer::intValue).toArray();
        withColumn(docs, (loader, leaf) -> {
            final BlockLoader.Docs asked = new BlockLoader.Docs() {
                @Override
                public int count() {
                    return wanted.length;
                }

                @Override
                public int get(int i) {
                    return wanted[i];
                }

                @Override
                public boolean mayContainDuplicates() {
                    return true;
                }
            };
            final TestBlock block = (TestBlock) loader.reader(NOOP, leaf).read(TestBlock.factory(), asked, 0, false);
            assertEquals("positions", wanted.length, block.size());
            for (int i = 0; i < wanted.length; i++) {
                final String[] slots = docs[wanted[i]];
                final Object expected = slots == null || slots.length != 1 || slots[0] == null ? null : new BytesRef(slots[0]).length;
                assertEquals("position " + i + " (document " + wanted[i] + ")", expected, block.get(i));
            }
        });
    }

    /** Indexes {@code docs} as one columnar segment and hands the BYTE_LENGTH loader and the leaf to {@code check}. */
    private void withColumn(
        String[][] docs,
        CheckedBiConsumer<BlockDocValuesReader.DocValuesBlockLoader, LeafReaderContext, IOException> check
    ) throws IOException {
        final FieldType type = columnarBinaryFieldType();
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(columnarCodec(false, holdsNullSlots(docs))))) {
                for (String[] slots : docs) {
                    final Document doc = new Document();
                    if (slots != null) {
                        doc.add(new Field(FIELD, encode(slots), type));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReaderContext leaf = reader.leaves().get(0);
                assertThat("the field is a column", leaf.reader().getBinaryDocValues(FIELD), instanceOf(StringColumnSource.class));
                check.accept(
                    new ByteLengthFromBytesRefDocValuesBlockLoader(new MockWarnings(), FIELD, BinaryDocValuesFormat.COLUMNAR_PAYLOAD),
                    leaf
                );
            }
        }
    }

    private void assertLoaderMatches(
        String[][] docs,
        Function<String, BlockDocValuesReader.DocValuesBlockLoader> loaders,
        List<Object> expected
    ) throws IOException {
        final FieldType type = columnarBinaryFieldType();
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(columnarCodec(false, holdsNullSlots(docs))))) {
                for (String[] slots : docs) {
                    final Document doc = new Document();
                    // A null entry is a document without the field at all.
                    if (slots != null) {
                        doc.add(new Field(FIELD, encode(slots), type));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReaderContext leaf = reader.leaves().get(0);
                assertThat("the field is a column", leaf.reader().getBinaryDocValues(FIELD), instanceOf(StringColumnSource.class));
                final var loader = loaders.apply(FIELD);
                final TestBlock block = (TestBlock) loader.reader(NOOP, leaf).read(TestBlock.factory(), docs(0, docs.length), 0, false);
                assertEquals("positions", docs.length, block.size());
                for (int d = 0; d < docs.length; d++) {
                    assertEquals("document " + d + " of " + Arrays.toString(docs[d]), expected.get(d), block.get(d));
                }
            }
        }
    }

    /**
     * As {@link #assertLoaderMatches}, but each document holds its one value's own bytes, written through a codec told
     * the column is single-valued, as the mapper's options tell it for a {@code multi_value: false} field.
     */
    private void assertSingleValuedLoaderMatches(
        String[][] docs,
        Function<String, BlockDocValuesReader.DocValuesBlockLoader> loaders,
        List<Object> expected
    ) throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(columnarCodec(true, false)))) {
                for (String[] slots : docs) {
                    final Document doc = new Document();
                    if (slots != null) {
                        doc.add(new BinaryDocValuesField(FIELD, new BytesRef(slots[0])));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReaderContext leaf = reader.leaves().get(0);
                assertThat("the field is a column", leaf.reader().getBinaryDocValues(FIELD), instanceOf(StringColumnSource.class));
                final var loader = loaders.apply(FIELD);
                final TestBlock block = (TestBlock) loader.reader(NOOP, leaf).read(TestBlock.factory(), docs(0, docs.length), 0, false);
                assertEquals("positions", docs.length, block.size());
                for (int d = 0; d < docs.length; d++) {
                    assertEquals(loader + " document " + d + " of " + Arrays.toString(docs[d]), expected.get(d), block.get(d));
                }
            }
        }
    }

    private static BlockLoader.Docs docs(int from, int count) {
        return new BlockLoader.Docs() {
            @Override
            public int count() {
                return count;
            }

            @Override
            public int get(int i) {
                return from + i;
            }

            @Override
            public boolean mayContainDuplicates() {
                return false;
            }
        };
    }

    private static boolean holdsNullSlots(String[][] docs) {
        return Arrays.stream(docs).anyMatch(slots -> slots != null && Arrays.stream(slots).anyMatch(Objects::isNull));
    }

    /**
     * Every doc-values field through the columnar format, which is what makes the field a column. Written in the current
     * version, or in {@link FormatVersion#VERSION_VALUES_LENGTH}, the last version with null slots, where they hold some.
     */
    private static Codec columnarCodec(boolean singleValued, boolean nullSlots) {
        final Codec base = TestUtil.getDefaultCodec();
        final DocValuesFormat columnar = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(StringColumnOptions.DEFAULT.withSingleValued(singleValued)),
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

    private static FieldType columnarBinaryFieldType() {
        final FieldType type = new FieldType();
        type.setDocValuesType(DocValuesType.BINARY);
        type.freeze();
        return type;
    }

    private static BytesRef encode(String[] slots) {
        final List<BytesRef> refs = new ArrayList<>(slots.length);
        for (String slot : slots) {
            refs.add(slot == null ? null : new BytesRef(slot));
        }
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(refs));
    }
}
