/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.FilterCodec;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.columnar.numeric.NumericColumnMetadata;
import org.elasticsearch.columnar.numeric.NumericColumnValues;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.substrate.ColumnarCodecUtil;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static com.carrotsearch.randomizedtesting.RandomizedTest.randomIntBetween;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Shared test helpers for ColumNAR unit tests. */
public final class ColumnarTestUtils {

    private ColumnarTestUtils() {}

    /** The last format version with null slots. Readers still decode them, so a test of null slots writes in this version. */
    public static final FormatVersion LAST_VERSION_WITH_NULL_SLOTS = FormatVersion.VERSION_VALUES_LENGTH;

    /** The current version, or {@link #LAST_VERSION_WITH_NULL_SLOTS} for a column with null slots. */
    public static FormatVersion writeVersionFor(final boolean holdsNullSlots) {
        return holdsNullSlots ? LAST_VERSION_WITH_NULL_SLOTS : FormatVersion.CURRENT;
    }

    /** The default format, written in {@link #writeVersionFor} the given null slots. */
    public static ColumNARDocValuesFormat formatFor(final ColumnarFieldTypeSelector typeSelector, final boolean holdsNullSlots) {
        return new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            typeSelector,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(
                StringColumnOptions.DEFAULT.withPolicies(
                    ColumNARDocValuesFormat.DEFAULT_DICTIONARY_POLICY,
                    ColumNARDocValuesFormat.DEFAULT_SUMMARY_POLICY
                )
            ),
            writeVersionFor(holdsNullSlots)
        );
    }

    /** Returns a random valid block size: a power of 2 in [{@code 128}, {@code 8192}]. */
    public static int randomValidBlockSize() {
        return 128 << randomIntBetween(0, 6);
    }

    /**
     * Returns a single-valued cursor over {@code values}. Each document holds exactly one value;
     * {@link NumericColumnValues#advance} is fully implemented.
     */
    public static NumericColumnValues singleValuedCursor(final long[] values) {
        return new NumericColumnValues() {
            private int doc = -1;

            @Override
            public int valueCount() {
                return 1;
            }

            @Override
            public long nextValue() {
                return values[doc];
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                return advance(doc + 1);
            }

            @Override
            public int advance(int target) {
                return doc = target >= values.length ? DocIdSetIterator.NO_MORE_DOCS : target;
            }

            @Override
            public long cost() {
                return values.length;
            }
        };
    }

    /**
     * Returns a single-valued cursor over {@code values} where a {@code null} entry means the document
     * has no value, producing a sparse column. Documents that do have one hold exactly one.
     */
    public static NumericColumnValues sparseSingleValuedCursor(final Long[] values) {
        return new NumericColumnValues() {
            private int doc = -1;

            @Override
            public int valueCount() {
                return 1;
            }

            @Override
            public long nextValue() {
                return values[doc];
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                return advance(doc + 1);
            }

            @Override
            public int advance(int target) {
                for (doc = target; doc < values.length; doc++) {
                    if (values[doc] != null) {
                        return doc;
                    }
                }
                return doc = DocIdSetIterator.NO_MORE_DOCS;
            }

            @Override
            public long cost() {
                return values.length;
            }
        };
    }

    /**
     * Returns a cursor over each document's values, in array order, where a {@code null} or empty entry means the document
     * has no value. {@link NumericColumnValues#advance} is not supported.
     */
    public static NumericColumnValues multiValuedCursor(final long[][] docValues) {
        return new NumericColumnValues() {
            private int doc = -1;
            private int valueIndex;

            @Override
            public int valueCount() {
                return docValues[doc].length;
            }

            @Override
            public long nextValue() {
                return docValues[doc][valueIndex++];
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                for (doc = doc + 1; doc < docValues.length; doc++) {
                    if (docValues[doc] != null && docValues[doc].length > 0) {
                        valueIndex = 0;
                        return doc;
                    }
                }
                return doc = DocIdSetIterator.NO_MORE_DOCS;
            }

            @Override
            public int advance(int target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long cost() {
                return docValues.length;
            }
        };
    }

    /** Records every temporary file the columnar writers ask the directory for, by suffix. */
    public static final class TempOutputRecorder extends FilterDirectory {
        public final Set<String> columnarSuffixes = ConcurrentHashMap.newKeySet();

        public TempOutputRecorder(Directory in) {
            super(in);
        }

        @Override
        public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException {
            if (suffix.startsWith("columnar")) {
                columnarSuffixes.add(suffix);
            }
            return super.createTempOutput(prefix, suffix, context);
        }
    }

    /**
     * Returns a {@link Codec} that routes all doc-values fields through a {@link ColumNARDocValuesFormat}
     * whose columns are all of {@code type}.
     */
    public static Codec columnarCodec(final ColumnarFieldType type) {
        return columnarCodec(new ColumNARDocValuesFormat(field -> type));
    }

    /**
     * The columnar format for {@code field} and the default for everything else, for a test that needs a
     * companion field the columnar format does not write, such as one to sort the index on.
     */
    public static Codec columnarCodecForField(final String field, final ColumnarFieldType type) {
        return columnarCodecForField(field, new ColumNARDocValuesFormat(f -> type));
    }

    /** As above, with {@code columnar} as the format {@code field} is written in, for a test that configures or wraps it. */
    public static Codec columnarCodecForField(final String field, final DocValuesFormat columnar) {
        final Codec base = TestUtil.getDefaultCodec();
        final DocValuesFormat fallback = new Lucene90DocValuesFormat();
        return new FilterCodec(base.getName(), base) {
            private final DocValuesFormat perField = new PerFieldDocValuesFormat() {
                @Override
                public DocValuesFormat getDocValuesFormatForField(String name) {
                    return name.equals(field) ? columnar : fallback;
                }
            };

            @Override
            public DocValuesFormat docValuesFormat() {
                return perField;
            }
        };
    }

    /** Returns a {@link Codec} that routes all doc-values fields through {@code fmt}. */
    public static Codec columnarCodec(final DocValuesFormat fmt) {
        final Codec base = TestUtil.getDefaultCodec();
        return new FilterCodec(base.getName(), base) {
            private final DocValuesFormat perField = new PerFieldDocValuesFormat() {
                @Override
                public DocValuesFormat getDocValuesFormatForField(String field) {
                    return fmt;
                }
            };

            @Override
            public DocValuesFormat docValuesFormat() {
                return perField;
            }
        };
    }

    /** Returns a frozen {@link FieldType} for a {@code BINARY} doc-values field. The column type comes from the format's selector. */
    public static FieldType columnarBinaryFieldType() {
        final FieldType type = new FieldType();
        type.setDocValuesType(DocValuesType.BINARY);
        type.freeze();
        return type;
    }

    public static Codec singleValuedStringCodec() {
        return columnarCodec(
            new ColumNARDocValuesFormat(
                (fieldName, type) -> NumericPipeline::defaultPipeline,
                field -> ColumnarFieldType.STRING,
                ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
                StringColumnOptionsSelector.always(StringColumnOptions.DEFAULT.withSingleValued(true)),
                FormatVersion.CURRENT
            )
        );
    }

    /**
     * One value as the {@link StringBinaryPayload} a string field is written as. The surface carries slots
     * rather than bare bytes — the count travels with them, so a document holding several is not a document
     * holding one long one — so a test building documents encodes even a single value the same way.
     */
    public static BytesRef stringPayload(final String value) {
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(List.of(new BytesRef(value))));
    }

    /**
     * Opens {@code fileName} from {@code dir}, reads and validates the ColumNAR meta header, reads
     * the {@link NumericColumnMetadata}, validates the footer, and returns the metadata.
     */
    public static NumericColumnMetadata readNumericMeta(
        final Directory dir,
        final String fileName,
        final byte[] segmentId,
        final int maxDoc
    ) throws IOException {
        try (ChecksumIndexInput meta = dir.openChecksumInput(fileName)) {
            final FormatVersion version = ColumnarCodecUtil.checkHeader(meta, ColumNARDocValuesFormat.META_CODEC, segmentId, "");
            final NumericColumnMetadata metadata = NumericColumnMetadata.readFrom(meta, maxDoc, version);
            ColumnarCodecUtil.checkFooter(meta);
            return metadata;
        }
    }

    /**
     * Hides the columnar instance behind a plain {@link BinaryDocValues}, leaving only the surface every
     * binary doc values has. Each leaf answers from its own values, the leaf and reader cache helpers are
     * disabled, and a reopened reader is wrapped the same way.
     */
    public static DirectoryReader hideTheColumn(DirectoryReader in) throws IOException {
        return filterBinaryDocValues(in, (leaf, name) -> {
            final BinaryDocValues values = leaf.getBinaryDocValues(name);
            return values == null ? null : new BinaryDocValues() {
                @Override
                public BytesRef binaryValue() throws IOException {
                    return values.binaryValue();
                }

                @Override
                public boolean advanceExact(int target) throws IOException {
                    return values.advanceExact(target);
                }

                @Override
                public int docID() {
                    return values.docID();
                }

                @Override
                public int nextDoc() throws IOException {
                    return values.nextDoc();
                }

                @Override
                public int advance(int target) throws IOException {
                    return values.advance(target);
                }

                @Override
                public long cost() {
                    return values.cost();
                }
            };
        });
    }

    /**
     * Hides the values of every binary doc values field in every leaf while keeping the field infos, so the
     * fields still report {@link DocValuesType#BINARY} but {@code getBinaryDocValues} returns {@code null}.
     */
    public static DirectoryReader dropTheColumn(DirectoryReader in) throws IOException {
        return filterBinaryDocValues(in, (leaf, name) -> null);
    }

    public static void assertBinaryFieldWithoutValues(final DirectoryReader reader, final String field) throws IOException {
        for (final LeafReaderContext leaf : reader.leaves()) {
            final FieldInfo info = leaf.reader().getFieldInfos().fieldInfo(field);
            assertNotNull(field + " is not in the field infos", info);
            assertEquals(DocValuesType.BINARY, info.getDocValuesType());
            assertNull(field + " has values", leaf.reader().getBinaryDocValues(field));
        }
    }

    /**
     * The payload of one document holding {@code slots} in order. No slots at all is a document with an empty
     * array.
     */
    public static BytesRef slotsPayload(final BytesRef... slots) {
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(Arrays.asList(slots)));
    }

    private interface BinaryDocValuesOf {
        BinaryDocValues of(LeafReader leaf, String name) throws IOException;
    }

    private static DirectoryReader filterBinaryDocValues(final DirectoryReader in, final BinaryDocValuesOf of) throws IOException {
        return new FilterDirectoryReader(in, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader leaf) {
                return new FilterLeafReader(leaf) {
                    @Override
                    public BinaryDocValues getBinaryDocValues(String name) throws IOException {
                        return of.of(leaf, name);
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return null;
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader reader) throws IOException {
                return filterBinaryDocValues(reader, of);
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return null;
            }
        };
    }

    /** Supplies a fresh iterator over the same matches, one per pass. */
    public interface Matches {
        DocIdSetIterator get() throws IOException;
    }

    /**
     * The {@code docIDRunEnd} contract bulk scorers rely on, checked the way Lucene's doc-values format tests
     * check it. For a two-phase iterator, asked on every document of the approximation, first before
     * {@code matches()} has confirmed anything and then after: the run end lies in {@code [doc, maxDoc]}, asking
     * does not move the approximation, every document in {@code [doc, runEnd)} truly matches, and where no run
     * is claimed {@code matches()} agrees with {@code expected}. For a plain iterator every document it lands on
     * matches, so it must report a run past it.
     */
    public static void assertDocIDRunEndContract(String label, Matches matches, FixedBitSet expected, int maxDoc) throws IOException {
        for (boolean confirmFirst : new boolean[] { false, true }) {
            final DocIdSetIterator iterator = matches.get();
            final TwoPhaseIterator twoPhase = TwoPhaseIterator.unwrap(iterator);
            final DocIdSetIterator approximation = twoPhase == null ? iterator : twoPhase.approximation();
            final String pass = label + (confirmFirst ? " (confirmed first)" : " (unconfirmed)");
            for (int doc = approximation.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS;) {
                if (twoPhase != null && confirmFirst) {
                    assertEquals(pass + " matches() at doc " + doc, expected.get(doc), twoPhase.matches());
                }
                final int runEnd = twoPhase == null ? iterator.docIDRunEnd() : twoPhase.docIDRunEnd();
                assertEquals(pass + " docIDRunEnd() moved the iterator at doc " + doc, doc, approximation.docID());
                assertTrue(pass + " docIDRunEnd() " + runEnd + " is below doc " + doc, runEnd >= doc);
                assertTrue(pass + " docIDRunEnd() " + runEnd + " is beyond maxDoc " + maxDoc, runEnd <= maxDoc);
                if (twoPhase == null) {
                    assertTrue(pass + " a plain iterator's run from " + doc + " ends at " + runEnd, runEnd > doc);
                }
                for (int d = doc; d < runEnd; d++) {
                    assertTrue(pass + " doc " + d + " in the run [" + doc + ", " + runEnd + ") does not match", expected.get(d));
                }
                if (runEnd > doc) {
                    doc = runEnd < maxDoc ? approximation.advance(runEnd) : DocIdSetIterator.NO_MORE_DOCS;
                } else {
                    if (confirmFirst == false) {
                        assertEquals(pass + " matches() at doc " + doc, expected.get(doc), twoPhase.matches());
                    }
                    doc = approximation.nextDoc();
                }
            }
        }
    }
}
