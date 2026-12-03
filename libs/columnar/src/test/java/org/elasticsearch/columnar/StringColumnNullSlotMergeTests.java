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
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SlowCodecReaderWrapper;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Merges across {@link FormatVersion#VERSION_NO_NULL_SLOTS}. A merge into an older version keeps every null slot. A merge into
 * {@link FormatVersion#VERSION_NO_NULL_SLOTS} drops them, keeps the order and repeats of the values left, and skips a document
 * left with no value, whether it held only nulls or was an empty array.
 *
 * <p>Each segment has its own writer, so one merge can take inputs of different versions.
 */
public class StringColumnNullSlotMergeTests extends ESTestCase {

    private static final String FIELD = "keyword";
    private static final String ID = "id";
    private static final FormatVersion[] LEGACY = {
        FormatVersion.BASELINE,
        FormatVersion.VERSION_SKIP_INDEX_PLAIN,
        FormatVersion.VERSION_VALUES_LENGTH };

    public void testALegacyMergeKeepsNullSlots() throws IOException {
        final String[][] values = randomValues(between(200, 1500), true);
        final boolean[] deleted = randomDeletions(values.length);
        final FormatVersion target = randomFrom(LEGACY);
        try (Directory dir = newDirectory()) {
            writeSegments(dir, values, i -> randomFrom(LEGACY));
            merge(dir, target, deleted);
            assertHeaderVersions(dir, target);
            assertMerged(dir, expectedKeepingNulls(values, deleted));
        }
    }

    public void testANoNullSlotsMergeOfNoNullSlotsSegments() throws IOException {
        final String[][] values = randomValues(between(200, 1500), false);
        final boolean[] deleted = randomDeletions(values.length);
        try (Directory dir = newDirectory()) {
            writeSegments(dir, values, i -> FormatVersion.VERSION_NO_NULL_SLOTS);
            merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, deleted);
            assertHeaderVersions(dir, FormatVersion.VERSION_NO_NULL_SLOTS);
            assertMerged(dir, expectedDroppingNulls(values, deleted));
        }
    }

    public void testALegacyMergeIntoNoNullSlotsDropsThem() throws IOException {
        final String[][] values = randomValues(between(200, 1500), true);
        final boolean[] deleted = randomDeletions(values.length);
        try (Directory dir = newDirectory()) {
            writeSegments(dir, values, i -> randomFrom(LEGACY));
            merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, deleted);
            assertHeaderVersions(dir, FormatVersion.VERSION_NO_NULL_SLOTS);
            assertMerged(dir, expectedDroppingNulls(values, deleted));
        }
    }

    /** Inputs of every version in one merge. Only the legacy segments hold nulls, since only an older writer writes them. */
    public void testMixedVersionInputsMergeIntoNoNullSlots() throws IOException {
        final String[][] legacyValues = randomValues(between(200, 1000), true);
        final String[][] currentValues = randomValues(between(100, 500), false);
        final String[][] values = new String[legacyValues.length + currentValues.length][];
        System.arraycopy(legacyValues, 0, values, 0, legacyValues.length);
        System.arraycopy(currentValues, 0, values, legacyValues.length, currentValues.length);
        final boolean[] deleted = randomDeletions(values.length);
        try (Directory dir = newDirectory()) {
            final int half = legacyValues.length / 2;
            writeSegment(dir, values, 0, half, FormatVersion.BASELINE);
            writeSegment(dir, values, half, legacyValues.length, FormatVersion.VERSION_VALUES_LENGTH);
            writeSegment(dir, values, legacyValues.length, values.length, FormatVersion.VERSION_NO_NULL_SLOTS);
            merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, deleted);
            assertHeaderVersions(dir, FormatVersion.VERSION_NO_NULL_SLOTS);
            assertMerged(dir, expectedDroppingNulls(values, deleted));
        }
    }

    /** A legacy column of only nulls and empty arrays merges into no column. */
    public void testALegacyColumnOfOnlyNullsMergesIntoNoDocuments() throws IOException {
        final String[][] values = new String[between(50, 500)][];
        for (int d = 0; d < values.length; d++) {
            values[d] = randomBoolean() ? null : new String[between(0, 4)];
        }
        values[0] = new String[] { null };
        try (Directory dir = newDirectory()) {
            writeSegments(dir, values, i -> randomFrom(LEGACY));
            merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, new boolean[values.length]);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(Set.of(), readByDoc(reader.leaves().get(0).reader()).keySet());
            }
        }
    }

    /** A merge decodes a foreign input from its payloads and drops their null slots too. */
    public void testAForeignInputMergesIntoNoNullSlots() throws IOException {
        final String[][] foreignValues = randomValues(between(50, 300), true);
        final String[][] ownValues = randomValues(between(50, 300), false);
        final String[][] values = new String[foreignValues.length + ownValues.length][];
        System.arraycopy(foreignValues, 0, values, 0, foreignValues.length);
        System.arraycopy(ownValues, 0, values, foreignValues.length, ownValues.length);
        try (Directory foreign = newDirectory(); Directory dir = newDirectory()) {
            final int half = foreignValues.length;
            writeSegment(foreign, values, 0, half, randomFrom(LEGACY));
            writeSegment(dir, values, half, values.length, FormatVersion.VERSION_NO_NULL_SLOTS);
            try (IndexWriter writer = new IndexWriter(dir, config(NoMergePolicy.INSTANCE, FormatVersion.VERSION_NO_NULL_SLOTS))) {
                try (DirectoryReader source = ColumnarTestUtils.hideTheColumn(DirectoryReader.open(foreign))) {
                    final List<CodecReader> readers = new ArrayList<>();
                    for (var leaf : source.leaves()) {
                        readers.add(SlowCodecReaderWrapper.wrap(leaf.reader()));
                    }
                    writer.addIndexes(readers.toArray(new CodecReader[0]));
                }
            }
            merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, new boolean[values.length]);
            // addIndexes appends, so the foreign half lands after the half written here.
            final String[][] merged = new String[values.length][];
            System.arraycopy(values, half, merged, 0, values.length - half);
            System.arraycopy(values, 0, merged, values.length - half, half);
            assertMerged(dir, expectedDroppingNulls(merged, new boolean[values.length]));
        }
    }

    /** Documents of every shape a segment holds. Only a legacy segment, with {@code legacy} set, holds nulls and empty arrays. */
    private static String[][] randomValues(int numDocs, boolean legacy) {
        final String[] terms = { "nginx", "apache", "", "kafka" };
        final String[][] values = new String[numDocs][];
        for (int d = 0; d < numDocs; d++) {
            final int shape = legacy ? d % 6 : d % 3;
            values[d] = switch (shape) {
                // No value for the field.
                case 0 -> null;
                case 1 -> new String[] { randomFrom(terms) };
                case 2 -> {
                    final String[] slots = new String[between(2, 5)];
                    for (int s = 0; s < slots.length; s++) {
                        slots[s] = randomBoolean() ? randomFrom(terms) : "term-" + d + "-" + s;
                    }
                    yield slots;
                }
                // An empty array: present, holding no slot.
                case 3 -> new String[0];
                // Values and nulls interleaved, with repeats.
                case 4 -> new String[] { null, "a-" + (d % 7), null, "", "a-" + (d % 7), null };
                // Nothing but nulls.
                default -> new String[between(1, 3)];
            };
        }
        return values;
    }

    private static boolean[] randomDeletions(int numDocs) {
        final boolean[] deleted = new boolean[numDocs];
        if (randomBoolean()) {
            for (int d = 0; d < numDocs; d++) {
                deleted[d] = randomInt(9) == 0;
            }
        }
        return deleted;
    }

    @FunctionalInterface
    private interface SegmentVersions {
        FormatVersion forSegment(int segment);
    }

    private static void writeSegments(Directory dir, String[][] values, SegmentVersions versions) throws IOException {
        final int segments = between(2, 5);
        final int size = values.length / segments;
        for (int segment = 0; segment < segments; segment++) {
            final int end = segment == segments - 1 ? values.length : (segment + 1) * size;
            writeSegment(dir, values, segment * size, end, versions.forSegment(segment));
        }
    }

    private static void writeSegment(Directory dir, String[][] values, int from, int to, FormatVersion version) throws IOException {
        try (IndexWriter writer = new IndexWriter(dir, config(NoMergePolicy.INSTANCE, version))) {
            for (int d = from; d < to; d++) {
                final Document doc = new Document();
                doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                if (values[d] != null) {
                    doc.add(new Field(FIELD, encode(values[d]), columnarBinaryFieldType()));
                }
                writer.addDocument(doc);
            }
        }
    }

    private static void merge(Directory dir, FormatVersion version, boolean[] deleted) throws IOException {
        final LogDocMergePolicy policy = new LogDocMergePolicy();
        policy.setNoCFSRatio(0.0);
        try (IndexWriter writer = new IndexWriter(dir, config(policy, version))) {
            for (int d = 0; d < deleted.length; d++) {
                if (deleted[d]) {
                    writer.deleteDocuments(new Term(ID, Integer.toString(d)));
                }
            }
            writer.forceMerge(1);
        }
    }

    private static IndexWriterConfig config(MergePolicy mergePolicy, FormatVersion version) {
        final StringColumnOptions options = randomBoolean()
            ? StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            : StringColumnOptions.DEFAULT.withPolicies(new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE), SummaryPolicy.NONE);
        final Codec codec = columnarCodec(
            new ColumNARDocValuesFormat(
                (fieldName, type) -> NumericPipeline::defaultPipeline,
                field -> ColumnarFieldType.STRING,
                ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
                StringColumnOptionsSelector.always(options.withPlainSkipIndex(randomBoolean())),
                version
            )
        );
        return new IndexWriterConfig().setCodec(codec).setUseCompoundFile(false).setMergePolicy(mergePolicy);
    }

    /** The surviving documents, by their merged doc id, as an older version keeps them. */
    private static TreeMap<Integer, List<String>> expectedKeepingNulls(String[][] values, boolean[] deleted) {
        final TreeMap<Integer, List<String>> expected = new TreeMap<>();
        int docId = 0;
        for (int d = 0; d < values.length; d++) {
            if (deleted[d]) {
                continue;
            }
            if (values[d] != null) {
                expected.put(docId, Arrays.asList(values[d]));
            }
            docId++;
        }
        return expected;
    }

    /** The surviving documents, by their merged doc id, as the new version keeps them: no null slot, no document without a value. */
    private static TreeMap<Integer, List<String>> expectedDroppingNulls(String[][] values, boolean[] deleted) {
        final TreeMap<Integer, List<String>> expected = new TreeMap<>();
        int docId = 0;
        for (int d = 0; d < values.length; d++) {
            if (deleted[d]) {
                continue;
            }
            if (values[d] != null) {
                final List<String> kept = new ArrayList<>();
                for (String slot : values[d]) {
                    if (slot != null) {
                        kept.add(slot);
                    }
                }
                if (kept.isEmpty() == false) {
                    expected.put(docId, kept);
                }
            }
            docId++;
        }
        return expected;
    }

    private static void assertMerged(Directory dir, TreeMap<Integer, List<String>> expected) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            assertEquals("force-merged to one segment", 1, reader.leaves().size());
            final LeafReader leaf = reader.leaves().get(0).reader();
            assertEquals(expected, readByDoc(leaf));
            if (expected.isEmpty()) {
                return;
            }
            // The totals match the values, whether summed from the inputs or recounted.
            final StringColumnReader column = ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).reader();
            long numValues = 0;
            long numNullSlots = 0;
            for (List<String> slots : expected.values()) {
                numValues += slots.size();
                numNullSlots += slots.stream().filter(s -> s == null).count();
            }
            assertEquals("numDocsWithField", expected.size(), column.numDocsWithField());
            assertEquals("numValues", numValues, column.numValues());
            assertEquals("numNullSlots", numNullSlots, column.numNullSlots());
        }
    }

    private static TreeMap<Integer, List<String>> readByDoc(LeafReader leaf) throws IOException {
        final TreeMap<Integer, List<String>> byDoc = new TreeMap<>();
        final BinaryDocValues dv = leaf.getBinaryDocValues(FIELD);
        if (dv == null) {
            return byDoc;
        }
        final StringBinaryPayload.Decoder decoder = new StringBinaryPayload.Decoder();
        for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
            final List<String> slots = new ArrayList<>();
            for (int slot = decoder.reset(dv.binaryValue()); slot > 0; slot--) {
                final BytesRef value = decoder.next();
                slots.add(value == null ? null : value.utf8ToString());
            }
            byDoc.put(doc, slots);
        }
        return byDoc;
    }

    private static void assertHeaderVersions(Directory dir, FormatVersion expected) throws IOException {
        int checked = 0;
        for (String file : dir.listAll()) {
            final String extension = IndexFileNames.getExtension(file);
            if (extension != null && Set.of("cnd", "cna", "cnl", "cnn", "cnm", "cns").contains(extension)) {
                try (IndexInput in = dir.openInput(file, IOContext.READONCE)) {
                    CodecUtil.readBEInt(in);
                    in.readString();
                    assertEquals(file, expected.version(), CodecUtil.readBEInt(in));
                    checked++;
                }
            }
        }
        assertThat("the files of the merged segment were checked", checked, greaterThan(0));
    }

    private static BytesRef encode(String[] slots) {
        final List<BytesRef> refs = new ArrayList<>(slots.length);
        for (String slot : slots) {
            refs.add(slot == null ? null : new BytesRef(slot));
        }
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(refs));
    }
}
