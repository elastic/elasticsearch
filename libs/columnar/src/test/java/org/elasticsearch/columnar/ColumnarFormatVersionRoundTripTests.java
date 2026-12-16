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
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.Version;
import org.elasticsearch.columnar.numeric.ColumnarNumericBinaryDocValues;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.DictionaryStringColumnReader;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Writes one segment in every format version a reader accepts and reads it back, so a version that can no longer be written or
 * read fails here. {@link #stringSlots} and {@link #longValue} define the documents. The segment holds a plain column, a sorted
 * plain column whose skipper spans many chunks, a dictionary column with an ordinal skip index, and a numeric column with a skip
 * index; range queries read every skip index back.
 *
 * <p>A roundtrip only shows that today's writer and reader agree. It does not catch a change to an existing version's layout made
 * on both sides; {@link ColumnarFrozenIdsTests} pins the ids such a layout records.
 */
public class ColumnarFormatVersionRoundTripTests extends ESTestCase {

    /** Every version a reader accepts, so a new version is covered as soon as it exists. */
    private static final FormatVersion[] VERSIONS = IntStream.rangeClosed(FormatVersion.BASELINE.version(), FormatVersion.CURRENT.version())
        .mapToObj(FormatVersion::new)
        .toArray(FormatVersion[]::new);

    private static final String SEGMENT = "_0";
    private static final byte[] SEGMENT_ID = "columnar-bwc-seg".getBytes(StandardCharsets.US_ASCII);
    /** Enough documents for several numeric and ordinal skip intervals. */
    private static final int MAX_DOC = 10_000;
    private static final String[] EXTENSIONS = {
        ColumNARDocValuesFormat.META_EXTENSION,
        ColumNARDocValuesFormat.DATA_EXTENSION,
        ColumNARDocValuesFormat.ADDRESSING_EXTENSION,
        ColumNARDocValuesFormat.LENGTHS_EXTENSION,
        ColumNARDocValuesFormat.NAVIGATION_EXTENSION,
        ColumNARDocValuesFormat.SKIP_EXTENSION };

    private static final String PLAIN = "plain";
    private static final String PLAIN_SKIP = "plain_skip";
    private static final String DICTIONARY = "dictionary";
    private static final String LONG = "long";
    private static final String[] STRING_FIELDS = { PLAIN, PLAIN_SKIP, DICTIONARY };
    private static final String[] TERMS = { "", "a", "b", "value-0", "value-1", "value-2", "value-3", "value-4", "x", "y" };

    public void testEveryVersionReadsBack() throws IOException {
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = newDirectory()) {
                write(dir, version, true);
                try (DocValuesProducer producer = producer(dir)) {
                    for (String field : STRING_FIELDS) {
                        assertStrings(version, field, producer.getBinary(fieldInfos().fieldInfo(field)));
                    }
                    assertLongs(version, producer.getBinary(fieldInfos().fieldInfo(LONG)));
                }
            }
        }
    }

    public void testEveryFileIsStampedWithItsVersion() throws IOException {
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = newDirectory()) {
                write(dir, version, true);
                for (String extension : EXTENSIONS) {
                    try (var in = dir.openInput(IndexFileNames.segmentFileName(SEGMENT, "", extension), IOContext.READONCE)) {
                        CodecUtil.readBEInt(in);
                        in.readString();
                        assertEquals(extension, version.version(), CodecUtil.readBEInt(in));
                    }
                }
            }
        }
    }

    /** The same segment with and without the plain skipper: only a version with room for one writes more skip bytes. */
    public void testThePlainSkipperIsWrittenWhereTheVersionHasOne() throws IOException {
        final String skipFile = IndexFileNames.segmentFileName(SEGMENT, "", ColumNARDocValuesFormat.SKIP_EXTENSION);
        for (FormatVersion version : VERSIONS) {
            try (Directory with = newDirectory(); Directory without = newDirectory()) {
                write(with, version, true);
                write(without, version, false);
                if (version.onOrAfter(FormatVersion.VERSION_SKIP_INDEX_PLAIN)) {
                    assertThat(label(version), with.fileLength(skipFile), greaterThan(without.fileLength(skipFile)));
                } else {
                    assertEquals(label(version), without.fileLength(skipFile), with.fileLength(skipFile));
                }
            }
        }
    }

    /** Range queries over every column read back its skip index, against the values themselves. */
    public void testRangeQueriesReadEverySkipIndex() throws IOException {
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = newDirectory()) {
                write(dir, version, true);
                try (DocValuesProducer producer = producer(dir)) {
                    final StringColumnReader sorted = stringColumn(producer, PLAIN_SKIP);
                    assertTrue("the sorted path is taken", sorted.valuesSorted() && sorted.hasValueAddresses() == false);
                    for (int i = 0; i < 50; i++) {
                        assertStringRange(version, sorted, PLAIN_SKIP, sortedValue(between(0, MAX_DOC)), sortedValue(between(0, MAX_DOC)));
                    }

                    final StringColumnReader dictionary = stringColumn(producer, DICTIONARY);
                    assertThat(dictionary, instanceOf(DictionaryStringColumnReader.class));
                    // A dictionary column keeps an ordinal skip index only when nothing escaped it.
                    assertEquals(0, ((DictionaryStringColumnReader) dictionary).escapeCount());
                    for (int i = 0; i < 50; i++) {
                        assertStringRange(
                            version,
                            dictionary,
                            DICTIONARY,
                            new BytesRef(randomFrom(TERMS)),
                            new BytesRef(randomFrom(TERMS))
                        );
                    }

                    final var numbers = (ColumnarNumericBinaryDocValues) producer.getBinary(fieldInfos().fieldInfo(LONG));
                    assertThat(label(version), numbers.skipper(), notNullValue());
                    for (int i = 0; i < 50; i++) {
                        assertLongRange(version, producer, randomLongBetween(-10, MAX_DOC * 3L), randomLongBetween(-10, MAX_DOC * 3L));
                    }
                }
            }
        }
    }

    private static void assertStringRange(FormatVersion version, StringColumnReader column, String field, BytesRef low, BytesRef high)
        throws IOException {
        final BytesRef lower = randomBoolean() ? null : low;
        final BytesRef upper = randomBoolean() ? null : high;
        final boolean includeLower = randomBoolean();
        final boolean includeUpper = randomBoolean();
        final Predicate<String> inRange = value -> {
            final BytesRef bytes = new BytesRef(value);
            if (lower != null) {
                final int cmp = bytes.compareTo(lower);
                if (cmp < 0 || (cmp == 0 && includeLower == false)) {
                    return false;
                }
            }
            if (upper != null) {
                final int cmp = bytes.compareTo(upper);
                return cmp < 0 || (cmp == 0 && includeUpper);
            }
            return true;
        };
        final List<Integer> expected = new ArrayList<>();
        for (int doc = 0; doc < MAX_DOC; doc++) {
            final List<String> slots = stringSlots(version, field, doc);
            if (slots != null && slots.stream().anyMatch(s -> s != null && inRange.test(s))) {
                expected.add(doc);
            }
        }
        final String range = (includeLower ? "[" : "(") + lower + ", " + upper + (includeUpper ? "]" : ")");
        assertEquals(
            label(version) + " " + field + " " + range,
            expected,
            docs(column.matchRange(lower, includeLower, upper, includeUpper))
        );
    }

    private static void assertLongRange(FormatVersion version, DocValuesProducer producer, long lower, long upper) throws IOException {
        final var numbers = (ColumnarNumericBinaryDocValues) producer.getBinary(fieldInfos().fieldInfo(LONG));
        final List<Integer> expected = new ArrayList<>();
        for (int doc = 0; doc < MAX_DOC; doc++) {
            final Long value = longValue(doc);
            if (value != null && value >= lower && value <= upper) {
                expected.add(doc);
            }
        }
        assertEquals(label(version) + " [" + lower + ", " + upper + "]", expected, docs(numbers.rangeIterator(lower, upper)));
    }

    private static List<Integer> docs(DocIdSetIterator iterator) throws IOException {
        final List<Integer> docs = new ArrayList<>();
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            docs.add(doc);
        }
        return docs;
    }

    private static StringColumnReader stringColumn(DocValuesProducer producer, String field) throws IOException {
        return ((ColumnarStringBinaryDocValues) producer.getBinary(fieldInfos().fieldInfo(field))).reader();
    }

    private static void write(Directory dir, FormatVersion version, boolean plainSkipper) throws IOException {
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (field, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.equals(LONG) ? ColumnarFieldType.LONG : ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            (field, type) -> switch (field) {
                case PLAIN -> StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE).withPlainSkipIndex(false);
                case PLAIN_SKIP -> StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
                    .withSizes(smallPlainChunks())
                    .withPlainSkipIndex(plainSkipper);
                case DICTIONARY -> StringColumnOptions.DEFAULT.withPolicies(
                    new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE),
                    StringColumnOptions.DEFAULT_SUMMARY
                );
                default -> throw new IllegalArgumentException("not a string field [" + field + "]");
            },
            version
        );
        final SegmentWriteState state = new SegmentWriteState(
            InfoStream.NO_OUTPUT,
            dir,
            segmentInfo(dir),
            fieldInfos(),
            null,
            IOContext.DEFAULT
        );
        try (DocValuesConsumer consumer = format.fieldsConsumer(state)) {
            for (String field : STRING_FIELDS) {
                consumer.addBinaryField(fieldInfos().fieldInfo(field), payloads(doc -> stringPayload(stringSlots(version, field, doc))));
            }
            consumer.addBinaryField(fieldInfos().fieldInfo(LONG), payloads(ColumnarFormatVersionRoundTripTests::longPayload));
        }
    }

    /** Chunks of a few values, so the plain skipper bounds many of them. */
    private static StringColumnOptions.Sizes smallPlainChunks() {
        final StringColumnOptions.Sizes defaults = StringColumnOptions.DEFAULT_SIZES;
        return new StringColumnOptions.Sizes(
            defaults.valuesPerBlock(),
            new ChunkBounds(64, 4),
            defaults.escapeChunks(),
            defaults.packedOrdinalBlockSize(),
            defaults.compressedOrdinalBlockSize(),
            defaults.escapeRankBlockSize(),
            defaults.slotCountsBlockSize(),
            defaults.lengthBlockSize()
        );
    }

    /**
     * The slots of string document {@code doc} in {@code version}, or null for no value. Without null slots, the nulls are
     * dropped, and a document of only nulls or an empty array has no value.
     */
    private static List<String> stringSlots(FormatVersion version, String field, int doc) {
        final boolean nullSlots = ColumnarTestUtils.LAST_VERSION_WITH_NULL_SLOTS.onOrAfter(version);
        return switch (field) {
            // One value a document in ascending order, so the column is read on its sorted path.
            case PLAIN_SKIP -> doc % 4 == 0 ? null : List.of(sortedValue(doc).utf8ToString());
            // Every value is a term, so nothing escapes the dictionary.
            case DICTIONARY -> switch (doc % 8) {
                case 0 -> null;
                case 1 -> List.of("value-" + doc % 5);
                case 2 -> List.of("");
                case 3 -> nullSlots ? List.of() : null;
                case 4 -> List.of("b", "a", "b");
                case 5 -> nullSlots ? Arrays.asList((String) null) : null;
                case 6 -> nullSlots ? Arrays.asList("x", null, "", "y") : List.of("x", "", "y");
                default -> List.of("value-" + (doc + 1) % 5);
            };
            case PLAIN -> switch (doc % 8) {
                case 0 -> null;
                case 1 -> List.of("value-" + doc % 5);
                case 2 -> List.of("");
                case 3 -> nullSlots ? List.of() : null;
                case 4 -> List.of("b", "a", "b");
                case 5 -> nullSlots ? Arrays.asList((String) null) : null;
                case 6 -> nullSlots ? Arrays.asList("x", null, "", "y") : List.of("x", "", "y");
                default -> List.of("a-longer-value-" + doc);
            };
            default -> throw new IllegalArgumentException("not a string field [" + field + "]");
        };
    }

    private static BytesRef sortedValue(int doc) {
        return new BytesRef(String.format(Locale.ROOT, "sorted-%05d", doc));
    }

    /** The value of numeric document {@code doc}, or null where the document has no value. */
    private static Long longValue(int doc) {
        return doc % 3 == 0 ? null : doc * 3L - 7;
    }

    private static BytesRef stringPayload(List<String> slots) {
        if (slots == null) {
            return null;
        }
        final List<BytesRef> refs = new ArrayList<>();
        for (String slot : slots) {
            refs.add(slot == null ? null : new BytesRef(slot));
        }
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(refs));
    }

    private static BytesRef longPayload(int doc) {
        final Long value = longValue(doc);
        return value == null ? null : BytesRef.deepCopyOf(NumericBinaryPayload.encode(new long[] { value }, 1, new BytesRefBuilder()));
    }

    private static void assertStrings(FormatVersion version, String field, BinaryDocValues values) throws IOException {
        final StringBinaryPayload.Decoder decoder = new StringBinaryPayload.Decoder();
        final Map<Integer, List<String>> actual = new HashMap<>();
        for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
            final List<String> slots = new ArrayList<>();
            for (int slot = decoder.reset(values.binaryValue()); slot > 0; slot--) {
                final BytesRef value = decoder.next();
                slots.add(value == null ? null : value.utf8ToString());
            }
            actual.put(doc, slots);
        }
        final Map<Integer, List<String>> expected = new HashMap<>();
        for (int doc = 0; doc < MAX_DOC; doc++) {
            final List<String> slots = stringSlots(version, field, doc);
            if (slots != null) {
                expected.put(doc, slots);
            }
        }
        assertEquals(label(version) + " " + field, expected, actual);
    }

    private static void assertLongs(FormatVersion version, BinaryDocValues values) throws IOException {
        final long[][] buffer = { new long[1] };
        final Map<Integer, Long> actual = new HashMap<>();
        for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
            assertEquals(label(version) + " doc " + doc, 1, NumericBinaryPayload.decode(values.binaryValue(), buffer));
            actual.put(doc, buffer[0][0]);
        }
        final Map<Integer, Long> expected = new HashMap<>();
        for (int doc = 0; doc < MAX_DOC; doc++) {
            if (longValue(doc) != null) {
                expected.put(doc, longValue(doc));
            }
        }
        assertEquals(label(version), expected, actual);
    }

    private static String label(FormatVersion version) {
        return "v" + version.version();
    }

    private static DocValuesProducer producer(Directory dir) throws IOException {
        return new ColumNARDocValuesFormat().fieldsProducer(new SegmentReadState(dir, segmentInfo(dir), fieldInfos(), IOContext.DEFAULT));
    }

    private static SegmentInfo segmentInfo(Directory dir) {
        return new SegmentInfo(
            dir,
            Version.LATEST,
            Version.LATEST,
            SEGMENT,
            MAX_DOC,
            false,
            false,
            Codec.getDefault(),
            Map.of(),
            SEGMENT_ID,
            Map.of(),
            null
        );
    }

    private static FieldInfos fieldInfos() {
        final String[] names = { PLAIN, PLAIN_SKIP, DICTIONARY, LONG };
        final FieldInfo[] infos = new FieldInfo[names.length];
        for (int i = 0; i < names.length; i++) {
            infos[i] = new FieldInfo(
                names[i],
                i,
                false,
                true,
                false,
                IndexOptions.NONE,
                DocValuesType.BINARY,
                DocValuesSkipIndexType.NONE,
                -1,
                new HashMap<>(),
                0,
                0,
                0,
                0,
                VectorEncoding.FLOAT32,
                VectorSimilarityFunction.EUCLIDEAN,
                false,
                false
            );
        }
        return new FieldInfos(infos);
    }

    /** Hands the consumer one field's documents, as a flush would: a fresh iterator each time it asks. */
    private static DocValuesProducer payloads(IntFunction<BytesRef> payloads) {
        return new DocValuesProducer() {
            @Override
            public BinaryDocValues getBinary(FieldInfo field) {
                return new BinaryDocValues() {
                    private int doc = -1;

                    @Override
                    public BytesRef binaryValue() {
                        return payloads.apply(doc);
                    }

                    @Override
                    public boolean advanceExact(int target) {
                        doc = target;
                        return payloads.apply(target) != null;
                    }

                    @Override
                    public int docID() {
                        return doc;
                    }

                    @Override
                    public int nextDoc() {
                        for (doc++; doc < MAX_DOC; doc++) {
                            if (payloads.apply(doc) != null) {
                                return doc;
                            }
                        }
                        return doc = NO_MORE_DOCS;
                    }

                    @Override
                    public int advance(int target) {
                        doc = target - 1;
                        return nextDoc();
                    }

                    @Override
                    public long cost() {
                        return MAX_DOC;
                    }
                };
            }

            @Override
            public NumericDocValues getNumeric(FieldInfo field) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SortedDocValues getSorted(FieldInfo field) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SortedNumericDocValues getSortedNumeric(FieldInfo field) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SortedSetDocValues getSortedSet(FieldInfo field) {
                throw new UnsupportedOperationException();
            }

            @Override
            public DocValuesSkipper getSkipper(FieldInfo field) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void checkIntegrity(org.apache.lucene.index.MergePolicy.OneMerge merge) {}

            @Override
            public void close() {}
        };
    }
}
