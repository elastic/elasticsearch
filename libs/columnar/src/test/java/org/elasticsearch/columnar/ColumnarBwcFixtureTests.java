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
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.InfoStream;
import org.apache.lucene.util.Version;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.PlainStringColumnReader;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.instanceOf;

/**
 * Reads segments that earlier format versions wrote, from files committed under {@code bwc/}, so a reader change that breaks an
 * older version fails here.
 *
 * <p>Each fixture holds only the ColumNAR files of one segment, so a Lucene upgrade does not touch them. The test supplies the
 * segment's name, id and fields. {@link #stringSlots} and {@link #longValues} define the documents.
 *
 * <p>A new format version fails here until its fixtures are committed. To write them, run
 * {@code ./gradlew :libs:columnar:test --tests org.elasticsearch.columnar.ColumnarBwcFixtureTests.testGenerateFixtures
 * -Dtests.columnar.bwc.fixtures=true -Dtests.leaveTemporary=true}. It writes every version's fixtures into a
 * {@code columnar-bwc-*} directory under {@code libs/columnar/build/testrun/test/temp}. Copy only the new version's directory
 * into {@code bwc/}; a released version's fixtures are never regenerated.
 */
public class ColumnarBwcFixtureTests extends ESTestCase {

    /** Every version a reader accepts, so a new version without fixtures fails here. */
    private static final FormatVersion[] VERSIONS = IntStream.rangeClosed(FormatVersion.BASELINE.version(), FormatVersion.CURRENT.version())
        .mapToObj(FormatVersion::new)
        .toArray(FormatVersion[]::new);

    private static final String GENERATE_PROPERTY = "tests.columnar.bwc.fixtures";
    private static final String SEGMENT = "_0";
    private static final byte[] SEGMENT_ID = "columnar-bwc-fix".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_DOC = 64;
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

    public void testEveryVersionReadsBack() throws IOException {
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = newDirectory()) {
                copyFixture(version, dir);
                try (DocValuesProducer producer = new ColumNARDocValuesFormat().fieldsProducer(readState(dir))) {
                    for (String field : STRING_FIELDS) {
                        assertStrings(version, field, producer.getBinary(fieldInfos().fieldInfo(field)));
                    }
                    assertLongs(version, producer.getBinary(fieldInfos().fieldInfo(LONG)));
                }
            }
        }
    }

    /** Each fixture's header names the version of its directory. */
    public void testEveryFixtureIsStampedWithItsVersion() throws IOException {
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = newDirectory()) {
                copyFixture(version, dir);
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

    /** Range queries on the sorted plain column read its skipper in every version that writes one. */
    public void testRangeQueriesReadThePlainSkipper() throws IOException {
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = newDirectory()) {
                copyFixture(version, dir);
                try (DocValuesProducer producer = new ColumNARDocValuesFormat().fieldsProducer(readState(dir))) {
                    final BinaryDocValues values = producer.getBinary(fieldInfos().fieldInfo(PLAIN_SKIP));
                    final StringColumnReader column = ((ColumnarStringBinaryDocValues) values).reader();
                    assertThat(column, instanceOf(PlainStringColumnReader.class));
                    final boolean shouldHaveSkipper = version.onOrAfter(FormatVersion.VERSION_SKIP_INDEX_PLAIN);
                    assertEquals(directoryName(version), shouldHaveSkipper, ((PlainStringColumnReader) column).hasSkipper());
                    for (int i = 0; i < 50; i++) {
                        assertRange(version, column);
                    }
                }
            }
        }
    }

    private static void assertRange(FormatVersion version, StringColumnReader column) throws IOException {
        final BytesRef lower = randomBoolean() ? null : sortedValue(between(0, MAX_DOC));
        final BytesRef upper = randomBoolean() ? null : sortedValue(between(0, MAX_DOC));
        final boolean includeLower = randomBoolean();
        final boolean includeUpper = randomBoolean();
        final List<Integer> expected = new ArrayList<>();
        for (int doc = 0; doc < MAX_DOC; doc++) {
            final List<String> slots = stringSlots(PLAIN_SKIP, doc);
            if (slots != null
                && slots.stream().anyMatch(s -> s != null && inRange(new BytesRef(s), lower, includeLower, upper, includeUpper))) {
                expected.add(doc);
            }
        }
        final List<Integer> actual = new ArrayList<>();
        final DocIdSetIterator matches = column.matchRange(lower, includeLower, upper, includeUpper);
        for (int doc = matches.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = matches.nextDoc()) {
            actual.add(doc);
        }
        final String range = (includeLower ? "[" : "(") + lower + ", " + upper + (includeUpper ? "]" : ")");
        assertEquals(directoryName(version) + " " + range, expected, actual);
    }

    private static boolean inRange(BytesRef value, BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) {
        if (lower != null) {
            final int cmp = value.compareTo(lower);
            if (cmp < 0 || (cmp == 0 && includeLower == false)) {
                return false;
            }
        }
        if (upper != null) {
            final int cmp = value.compareTo(upper);
            return cmp < 0 || (cmp == 0 && includeUpper);
        }
        return true;
    }

    private static BytesRef sortedValue(int doc) {
        return new BytesRef(String.format(Locale.ROOT, "sorted-%03d", doc));
    }

    /**
     * Writes every version's fixtures into a temporary directory and logs where. Runs only with the system property set.
     * Entitlements limit a test to its temporary directories, so copy the fixtures from there by hand.
     */
    public void testGenerateFixtures() throws IOException {
        assumeTrue("generates fixtures only when -D" + GENERATE_PROPERTY + "=true", Boolean.getBoolean(GENERATE_PROPERTY));
        final Path target = createTempDir("columnar-bwc");
        logger.info("writing ColumNAR BWC fixtures to [{}]", target);
        for (FormatVersion version : VERSIONS) {
            try (Directory dir = FSDirectory.open(target.resolve(directoryName(version)))) {
                write(dir, version);
            }
        }
    }

    private static void write(Directory dir, FormatVersion version) throws IOException {
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (field, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.equals(LONG) ? ColumnarFieldType.LONG : ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            (field, type) -> switch (field) {
                case PLAIN -> StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE).withPlainSkipIndex(false);
                case PLAIN_SKIP -> StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
                    .withPlainSkipIndex(true);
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
                consumer.addBinaryField(fieldInfos().fieldInfo(field), producer(doc -> stringPayload(stringSlots(field, doc))));
            }
            consumer.addBinaryField(fieldInfos().fieldInfo(LONG), producer(ColumnarBwcFixtureTests::longPayload));
        }
    }

    /** The slots of string document {@code doc}, or null for no value. */
    private static List<String> stringSlots(String field, int doc) {
        if (field.equals(PLAIN_SKIP)) {
            // In ascending order, which is the only order a plain column keeps a skipper for.
            final String value = sortedValue(doc).utf8ToString();
            return switch (doc % 4) {
                case 0 -> null;
                case 1 -> List.of(value);
                case 2 -> List.of(value, value);
                default -> Arrays.asList(value, null);
            };
        }
        return switch (doc % 8) {
            case 0 -> null;
            case 1 -> List.of("value-" + doc % 5);
            case 2 -> List.of("");
            case 3 -> List.of();
            case 4 -> List.of("b", "a", "b");
            case 5 -> Arrays.asList((String) null);
            case 6 -> Arrays.asList("x", null, "", "y");
            default -> List.of("a-longer-value-" + doc);
        };
    }

    /** The values of numeric document {@code doc}, or null where the document has no value. */
    private static long[] longValues(int doc) {
        if (doc % 3 == 0) {
            return null;
        }
        return doc % 5 == 0 ? new long[] { doc, -doc } : new long[] { doc * 3L - 7 };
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
        final long[] values = longValues(doc);
        return values == null ? null : BytesRef.deepCopyOf(NumericBinaryPayload.encode(values, values.length, new BytesRefBuilder()));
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
            final List<String> slots = stringSlots(field, doc);
            if (slots != null) {
                expected.put(doc, slots);
            }
        }
        assertEquals(directoryName(version) + " " + field, expected, actual);
    }

    private static void assertLongs(FormatVersion version, BinaryDocValues values) throws IOException {
        final long[][] buffer = { new long[4] };
        int expectedDoc = -1;
        for (int doc = values.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = values.nextDoc()) {
            for (expectedDoc++; longValues(expectedDoc) == null; expectedDoc++) {
                // a document without a value
            }
            assertEquals(directoryName(version), expectedDoc, doc);
            final int count = NumericBinaryPayload.decode(values.binaryValue(), buffer);
            assertArrayEquals(directoryName(version) + " doc " + doc, longValues(doc), Arrays.copyOf(buffer[0], count));
        }
        for (expectedDoc++; expectedDoc < MAX_DOC; expectedDoc++) {
            assertNull("doc " + expectedDoc, longValues(expectedDoc));
        }
    }

    private static void copyFixture(FormatVersion version, Directory dir) throws IOException {
        for (String extension : EXTENSIONS) {
            final String file = IndexFileNames.segmentFileName(SEGMENT, "", extension);
            final String resource = "bwc/" + directoryName(version) + "/" + file;
            try (InputStream in = ColumnarBwcFixtureTests.class.getResourceAsStream(resource)) {
                assertNotNull("missing fixture [" + resource + "]", in);
                try (IndexOutput out = dir.createOutput(file, IOContext.DEFAULT)) {
                    final byte[] bytes = in.readAllBytes();
                    out.writeBytes(bytes, bytes.length);
                }
            }
        }
    }

    private static String directoryName(FormatVersion version) {
        return "v" + version.version();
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

    private static SegmentReadState readState(Directory dir) {
        return new SegmentReadState(dir, segmentInfo(dir), fieldInfos(), IOContext.DEFAULT);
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
    private static DocValuesProducer producer(IntFunction<BytesRef> payloads) {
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
            public void checkIntegrity() {}

            @Override
            public void close() {}
        };
    }
}
