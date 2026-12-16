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
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SerialMergeScheduler;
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
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Merges of columns with null slots. A merge into a version before {@link FormatVersion#VERSION_NO_NULL_SLOTS} keeps every null
 * slot. An index writes every segment in one version, so a merge into {@link FormatVersion#VERSION_NO_NULL_SLOTS} takes no input
 * with null slots, and fails on one rather than write it.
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
            assertMerged(dir, expected(values, deleted));
        }
    }

    public void testANoNullSlotsMergeOfNoNullSlotsSegments() throws IOException {
        final String[][] values = randomValues(between(200, 1500), false);
        final boolean[] deleted = randomDeletions(values.length);
        try (Directory dir = newDirectory()) {
            writeSegments(dir, values, i -> FormatVersion.VERSION_NO_NULL_SLOTS);
            merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, deleted);
            assertHeaderVersions(dir, FormatVersion.VERSION_NO_NULL_SLOTS);
            assertMerged(dir, expected(values, deleted));
        }
    }

    public void testANullSlotFailsAMergeIntoNoNullSlots() throws IOException {
        final String[][] values = randomValues(between(200, 1500), true);
        try (Directory dir = newDirectory()) {
            writeSegments(dir, values, i -> randomFrom(LEGACY));
            final Exception e = expectThrows(Exception.class, () -> merge(dir, FormatVersion.VERSION_NO_NULL_SLOTS, new boolean[0]));
            Throwable cause = e;
            while (cause instanceof IllegalStateException == false && cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertThat(cause, instanceOf(IllegalStateException.class));
            assertThat(
                cause.getMessage(),
                containsString("null slots, which format version [" + FormatVersion.VERSION_NO_NULL_SLOTS.version() + "] cannot write")
            );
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
        // Merges in this thread, so a failed merge is thrown here.
        try (IndexWriter writer = new IndexWriter(dir, config(policy, version).setMergeScheduler(new SerialMergeScheduler()))) {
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
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codec).setUseCompoundFile(false).setMergePolicy(mergePolicy);
        // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
        // forceMerge may pack .cfs under Lucene's 64MB default; need a 0-byte CompoundFormat cutoff
        iwc.getCodec().compoundFormat().setShouldUseCompoundFile(false);
        return iwc;
    }

    /** The surviving documents, by their merged doc id. */
    private static TreeMap<Integer, List<String>> expected(String[][] values, boolean[] deleted) {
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
