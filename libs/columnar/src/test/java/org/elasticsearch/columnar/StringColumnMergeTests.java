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
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.SlowCodecReaderWrapper;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.elasticsearch.columnar.ColumnarTestUtils.formatFor;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * Drives string columns through the real Lucene write path — {@link IndexWriter}, several segments, deletions,
 * then a force-merge — so both the ingest path (payloads from the mapper) and the merge path (slots read in
 * bulk off a source segment via the column's own reader) are exercised end to end at the {@code BINARY}
 * surface. {@code StringColumnTests} covers the writer and reader directly against a {@code Directory}; this is
 * the same column driven by Lucene, and the counterpart of {@link NumericColumnMergeTests}.
 *
 * <p>Run over repeated and over all-distinct values: the two compress very differently, and a merge unions
 * whatever the flushed segments held.
 */
public class StringColumnMergeTests extends ESTestCase {

    private static final String FIELD = "keyword";
    private static final String ID = "id";

    /** A handful of terms repeated across every segment, including the empty value. */
    public void testRepeatedValuesRoundTripAndMerge() throws IOException {
        String[] terms = { "nginx", "apache", "kafka", "elasticsearch", "" };
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                values[d] = new String[] { randomFrom(terms) };
            }
            return values;
        });
    }

    /**
     * A head of repeated terms over a tail seen once each, so every segment carries a dictionary that let
     * values escape. The union of those dictionaries cannot stand for the merged column — it would not name
     * the escaped values — so the merge surveys instead of carrying ordinals over.
     */
    public void testDictionaryWithEscapesRoundTripsAndMerges() throws IOException {
        String[] head = { "GET", "POST", "PUT", "DELETE" };
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                values[d] = new String[] { rarely() ? "rare-" + d + "-" + randomAlphaOfLength(between(1, 12)) : randomFrom(head) };
            }
            return values;
        });
    }

    /**
     * Terms that differ between segments, so the merged vocabulary is a union of dictionaries none of which
     * holds it all, and each segment's ordinals mean something different in the merged column.
     */
    public void testDisjointDictionariesMerge() throws IOException {
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                // Terms drift as documents are added, so segments flushed at different times disagree.
                int band = d / Math.max(1, numDocs / 4);
                values[d] = new String[] { "band" + band + "-" + (d % 3) };
            }
            return values;
        });
    }

    /**
     * Segments of shapes chosen at random, so the merge meets combinations nobody named: a dictionary
     * segment beside a plain one, segments whose dictionaries overlap partly or not at all, and segments
     * that escaped different amounts. Every one of those picks a different path through the merge.
     */
    public void testRandomShapesMerge() throws IOException {
        assertRoundTripAndMerge(numDocs -> {
            final String[][] values = new String[numDocs][];
            final boolean nulls = randomBoolean();
            // The shape changes part way through, so segments flushed at different times disagree.
            final int shapes = between(2, 5);
            final int span = Math.max(1, numDocs / shapes);
            for (int d = 0; d < numDocs; d++) {
                final String value = switch ((d / span) % 4) {
                    // Nothing repeats: this stretch stays plain.
                    case 0 -> "u-" + d + "-" + randomAlphaOfLength(between(1, 10));
                    // A few terms: a dictionary that names everything.
                    case 1 -> "t" + (d % between(2, 6));
                    // A head over a tail: a dictionary that lets values escape.
                    case 2 -> rarely() ? "rare-" + d : "h" + (d % 4);
                    // Terms shared with the stretch above, so the union overlaps rather than being disjoint.
                    default -> "h" + (d % 8);
                };
                // A slot count that varies with the shape, so the merge meets multi-valued documents beside
                // single-valued ones under every layout above.
                if (d % 7 != 2) {
                    values[d] = new String[] { value };
                } else if (nulls) {
                    values[d] = new String[] { value, value + "-b", null };
                } else {
                    values[d] = new String[] { value, value + "-b" };
                }
            }
            return values;
        });
    }

    /** Every value distinct, so nothing repeats within or across segments. */
    public void testDistinctValuesRoundTripAndMerge() throws IOException {
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                values[d] = new String[] { "term-" + d + "-" + randomAlphaOfLength(between(1, 20)) };
            }
            return values;
        });
    }

    /** A spread of slot counts, so the merged column carries a value-address table the sources may not have. */
    public void testMultiValuedRoundTripAndMerge() throws IOException {
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                values[d] = new String[between(1, 6)];
                for (int s = 0; s < values[d].length; s++) {
                    values[d][s] = randomFrom("nginx", "apache", "", "term-" + d + "-" + s);
                }
            }
            return values;
        });
    }

    /**
     * Null slots among the values. Most documents hold none, so a segment may well have no null table at all
     * while the segment it merges with does.
     */
    public void testNullSlotsRoundTripAndMerge() throws IOException {
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                if (rarely()) {
                    // A document dense with nulls, which still has to keep its one value.
                    values[d] = new String[] { null, null, "kept-" + d, null };
                    continue;
                }
                values[d] = new String[between(1, 5)];
                for (int s = 0; s < values[d].length; s++) {
                    if (values[d].length > 1 && randomBoolean()) {
                        continue;
                    }
                    values[d][s] = randomFrom("nginx", "", "term-" + d + "-" + s);
                }
            }
            return values;
        });
    }

    /**
     * Documents whose only slot is null, mixed with documents holding one value. The mapper writes a payload
     * for an all-null array, so this is a shape the codec really sees, and it is the one where the slots stay
     * in step with the documents while not every slot holds a value — so the column carries no addressing
     * table and its nulls are recorded by the layout alone. The empty string is among the values, which is
     * the thing a null must not be merged into.
     */
    public void testLoneNullSlotsRoundTripAndMerge() throws IOException {
        assertRoundTripAndMerge(numDocs -> {
            String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                values[d] = new String[] { random().nextDouble() < 0.3 ? null : randomFrom("nginx", "", "term-" + d % 50) };
            }
            return values;
        });
    }

    /**
     * What the merged column recorded, against a count of the documents that survived. A merge of our own
     * columns takes these from what each input recorded instead of walking every cursor to re-derive them,
     * and a merge that cannot — a deleted document means a segment's totals over-state what the merge takes
     * from it — falls back to counting. Both have to arrive at the same three numbers, and the round-trip
     * assertions elsewhere would not notice if they did not: a column can hold the right slots and still
     * describe itself wrongly.
     */
    public void testMergedTotalsMatchTheDocumentsThatSurvived() throws IOException {
        for (boolean deleting : new boolean[] { false, true }) {
            // Deterministic, so the expected totals are arithmetic rather than a second implementation:
            // 300 documents, every third holding two slots, every fifth of those slots null when nulls are written.
            final boolean nulls = randomBoolean();
            final int numDocs = 300;
            final String[][] values = new String[numDocs][];
            for (int d = 0; d < numDocs; d++) {
                final String first = nulls && d % 5 == 0 ? null : "term-" + (d % 7);
                values[d] = d % 3 == 0 ? new String[] { first, "second-" + (d % 4) } : new String[] { first };
            }
            // Every seventh document, so both a single- and a multi-slot document are removed.
            final boolean[] deleted = new boolean[numDocs];
            if (deleting) {
                for (int d = 0; d < numDocs; d += 7) {
                    deleted[d] = true;
                }
            }

            int expectedDocs = 0;
            long expectedValues = 0;
            long expectedNulls = 0;
            for (int d = 0; d < numDocs; d++) {
                if (deleted[d]) {
                    continue;
                }
                expectedDocs++;
                expectedValues += values[d].length;
                for (String slot : values[d]) {
                    if (slot == null) {
                        expectedNulls++;
                    }
                }
            }

            final FieldType type = columnarBinaryFieldType();
            try (Directory dir = newDirectory()) {
                final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(stringCodec(nulls)).setMergePolicy(new LogDocMergePolicy());
                try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                    for (int d = 0; d < numDocs; d++) {
                        final Document doc = new Document();
                        doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                        doc.add(new Field(FIELD, encode(values[d]), type));
                        writer.addDocument(doc);
                        if ((d + 1) % 60 == 0) {
                            writer.commit(); // five segments, so the merge has several inputs to sum
                        }
                    }
                    for (int d = 0; d < numDocs; d++) {
                        if (deleted[d]) {
                            writer.deleteDocuments(new Term(ID, Integer.toString(d)));
                        }
                    }
                    writer.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertEquals("force-merged to one segment", 1, reader.leaves().size());
                    final StringColumnReader column = columnOf(reader.leaves().get(0).reader());
                    final String what = deleting ? "with deletions (counted)" : "no deletions (recorded)";
                    assertEquals(what + ": numDocsWithField", expectedDocs, column.numDocsWithField());
                    assertEquals(what + ": numValues", expectedValues, column.numValues());
                    assertEquals(what + ": numNullSlots", expectedNulls, column.numNullSlots());
                }
            }
        }
    }

    /**
     * A plain column is written without a temporary file, on flush and on merge alike. Documents of several slots,
     * sometimes with nulls among them, so slot counts and null lengths are written too.
     */
    public void testAPlainColumnWritesNoTemporaryFile() throws IOException {
        final boolean nulls = randomBoolean();
        final int numDocs = 300;
        final String[][] values = new String[numDocs][];
        for (int d = 0; d < numDocs; d++) {
            if (d % 5 != 0) {
                values[d] = new String[] { "value-" + d + "-" + randomAlphaOfLength(8) };
            } else if (nulls) {
                values[d] = new String[] { "distinct-" + d, null };
            } else {
                values[d] = new String[] { "distinct-" + d, "second-" + d };
            }
        }
        final FieldType type = columnarBinaryFieldType();
        try (Directory real = newDirectory()) {
            final ColumnarTestUtils.TempOutputRecorder dir = new ColumnarTestUtils.TempOutputRecorder(real);
            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(stringCodec(nulls)).setMergePolicy(new LogDocMergePolicy());
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int d = 0; d < numDocs; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                    doc.add(new Field(FIELD, encode(values[d]), type));
                    writer.addDocument(doc);
                    if ((d + 1) % 100 == 0) {
                        writer.commit();
                    }
                }
                writer.forceMerge(1);
            }
            assertEquals("temporary files asked for", Set.of(), dir.columnarSuffixes);
            try (DirectoryReader reader = DirectoryReader.open(real)) {
                final StringColumnReader column = columnOf(reader.leaves().get(0).reader());
                assertFalse("distinct values make a plain column", column.hasDictionary());
                assertEquals("slots", numDocs + numDocs / 5, column.numValues());
                assertEquals("nulls", nulls ? numDocs / 5 : 0, column.numNullSlots());
            }
        }
    }

    /**
     * A merge whose inputs are not all our own columns. Reading a foreign segment means decoding its payloads
     * rather than its slots, and it also puts the merge on the counting pass, since there is nothing recorded
     * to sum. Both halves are otherwise unexercised: every other merge here writes all of its inputs with the
     * columnar codec.
     */
    public void testMergeWithAForeignSegment() throws IOException {
        final boolean nulls = randomBoolean();
        final int numDocs = 200;
        final String[][] values = new String[numDocs][];
        for (int d = 0; d < numDocs; d++) {
            values[d] = switch (d % 4) {
                case 0 -> nulls ? new String[] { "nginx", null, "kafka" } : new String[] { "nginx", "kafka" };
                case 1 -> new String[] { nulls ? null : "apache" };
                case 2 -> new String[] { "" };
                default -> new String[] { "term-" + (d % 9) };
            };
        }
        final FieldType type = columnarBinaryFieldType();
        try (Directory foreign = newDirectory(); Directory dir = newDirectory()) {
            // Written with the columnar codec, then handed over with the column hidden, so the merge meets it
            // as a plain BinaryDocValues carrying payloads and has to decode them.
            try (IndexWriter writer = new IndexWriter(foreign, new IndexWriterConfig().setCodec(stringCodec(nulls)))) {
                for (int d = 0; d < numDocs / 2; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                    doc.add(new Field(FIELD, encode(values[d]), type));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }

            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(stringCodec(nulls)).setMergePolicy(new LogDocMergePolicy());
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int d = numDocs / 2; d < numDocs; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                    doc.add(new Field(FIELD, encode(values[d]), type));
                    writer.addDocument(doc);
                }
                writer.commit();
                try (DirectoryReader source = ColumnarTestUtils.hideTheColumn(DirectoryReader.open(foreign))) {
                    final List<CodecReader> readers = new ArrayList<>();
                    for (var leaf : source.leaves()) {
                        readers.add(SlowCodecReaderWrapper.wrap(leaf.reader()));
                    }
                    writer.addIndexes(readers.toArray(new CodecReader[0]));
                }
                writer.forceMerge(1);
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals("force-merged to one segment", 1, reader.leaves().size());
                // addIndexes appends, so the foreign half lands after the half written here.
                final List<List<String>> expected = new ArrayList<>();
                for (int d = numDocs / 2; d < numDocs; d++) {
                    expected.add(Arrays.asList(values[d]));
                }
                for (int d = 0; d < numDocs / 2; d++) {
                    expected.add(Arrays.asList(values[d]));
                }
                assertSlots(expected, readBlobs(reader.leaves().get(0).reader(), FIELD));
            }
        }
    }

    /**
     * Values of one length stay a column of one length through a merge: taken from what the segments recorded
     * when nothing is deleted, and counted from the lengths when something is. Either way the merged column
     * keeps no lengths. Segments of different lengths merge into a column that keeps them.
     */
    public void testALengthSharedByEverySegmentSurvivesAMerge() throws IOException {
        for (boolean deleting : new boolean[] { false, true }) {
            for (boolean sameLength : new boolean[] { true, false }) {
                final int numDocs = 900;
                final String[][] values = new String[numDocs][];
                for (int d = 0; d < numDocs; d++) {
                    // A segment of 300 documents apiece; the last one a byte longer unless every one shares the length.
                    final int length = sameLength || d < 600 ? 16 : 17;
                    values[d] = randomBoolean()
                        ? new String[] { randomAlphaOfLength(length) }
                        : new String[] { randomAlphaOfLength(length), randomAlphaOfLength(length) };
                }
                final boolean[] deleted = new boolean[numDocs];
                final FieldType type = columnarBinaryFieldType();
                try (Directory dir = newDirectory()) {
                    final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(stringCodec(false))
                        .setMergePolicy(new LogDocMergePolicy())
                        .setUseCompoundFile(false);
                    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
                    // forceMerge may pack .cfs under Lucene's 64MB default; need a 0-byte CompoundFormat cutoff
                    iwc.getCodec().compoundFormat().setShouldUseCompoundFile(false);
                    try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                        for (int d = 0; d < numDocs; d++) {
                            final Document doc = new Document();
                            doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                            doc.add(new Field(FIELD, encode(values[d]), type));
                            writer.addDocument(doc);
                            if ((d + 1) % 300 == 0) {
                                writer.commit();
                            }
                        }
                        if (deleting) {
                            for (int d = 0; d < numDocs; d += 7) {
                                writer.deleteDocuments(new Term(ID, Integer.toString(d)));
                                deleted[d] = true;
                            }
                        }
                        writer.forceMerge(1);
                    }
                    long lengthsBytes = 0;
                    long emptyLengthsBytes = 0;
                    for (String file : dir.listAll()) {
                        if (file.endsWith(".cnl")) {
                            lengthsBytes += dir.fileLength(file);
                            final String suffix = IndexFileNames.stripExtension(file)
                                .substring(IndexFileNames.parseSegmentName(file).length() + 1);
                            emptyLengthsBytes += CodecUtil.indexHeaderLength("ColumNARLengths", suffix) + CodecUtil.footerLength();
                        }
                    }
                    final String what = (deleting ? "counted" : "recorded") + (sameLength ? ", one length" : ", two lengths");
                    try (DirectoryReader reader = DirectoryReader.open(dir)) {
                        assertEquals(1, reader.leaves().size());
                        final StringColumnReader column = columnOf(reader.leaves().get(0).reader());
                        assertFalse(what + ": distinct values make a plain column", column.hasDictionary());
                        assertEquals(what + ": shortest", 16, column.minLength());
                        assertEquals(what + ": longest", sameLength ? 16 : 17, column.maxLength());
                        assertSlots(expected(values, deleted), readBlobs(reader.leaves().get(0).reader(), FIELD));
                    }
                    // The lengths file holds its header and footer and nothing else when no lengths are kept.
                    if (sameLength) {
                        assertEquals(what + ": lengths file", emptyLengthsBytes, lengthsBytes);
                    } else {
                        assertThat(what + ": lengths file", lengthsBytes, greaterThan(emptyLengthsBytes));
                    }
                }
            }
        }
    }

    /**
     * A single-valued column, whose blobs are each document's one value rather than a payload, through several segments,
     * deletions and a merge. The shape changes part way through - repeated terms, a head over an escaping tail, nothing
     * repeating - so the merge meets a union of dictionaries, a survey, and a plain column beside a dictionary one. Some
     * documents lack the field. The merged segment has to keep the attribute, or it would read its own values as payloads.
     */
    public void testSingleValuedRoundTripAndMerge() throws IOException {
        for (int iter = 0; iter < 4; iter++) {
            final int numDocs = between(200, 3000);
            final String[] values = new String[numDocs];
            final int span = Math.max(1, numDocs / between(2, 5));
            for (int d = 0; d < numDocs; d++) {
                if (random().nextInt(10) == 0) {
                    continue;
                }
                values[d] = switch ((d / span) % 3) {
                    case 0 -> randomFrom("nginx", "apache", "kafka", "");
                    case 1 -> rarely() ? "rare-" + d : "h" + (d % 4);
                    default -> "u-" + d + "-" + randomAlphaOfLength(between(1, 10));
                };
            }
            final boolean[] deleted = new boolean[numDocs];
            final FieldType type = columnarBinaryFieldType();

            try (Directory dir = newDirectory()) {
                final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(ColumnarTestUtils.singleValuedStringCodec())
                    .setMergePolicy(new LogDocMergePolicy());
                final int batch = Math.max(1, numDocs / between(2, 6));
                try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                    for (int d = 0; d < numDocs; d++) {
                        final Document doc = new Document();
                        doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                        if (values[d] != null) {
                            doc.add(new Field(FIELD, new BytesRef(values[d]), type));
                        }
                        writer.addDocument(doc);
                        if ((d + 1) % batch == 0) {
                            writer.commit();
                        }
                    }

                    try (DirectoryReader reader = DirectoryReader.open(writer)) {
                        assertThat("segments to merge", reader.leaves().size(), greaterThan(1));
                        final List<BytesRef> blobs = new ArrayList<>();
                        for (var leaf : reader.leaves()) {
                            // The tail after the last commit may be a few documents, none of them holding the field.
                            if (leaf.reader().getBinaryDocValues(FIELD) != null) {
                                blobs.addAll(readBlobs(leaf.reader(), FIELD));
                            }
                        }
                        assertRawValues(expectedRaw(values, new boolean[numDocs]), blobs);
                    }

                    if (randomBoolean()) {
                        for (int d = 0; d < numDocs; d++) {
                            if (random().nextInt(6) == 0) {
                                writer.deleteDocuments(new Term(ID, Integer.toString(d)));
                                deleted[d] = true;
                            }
                        }
                    }
                    writer.forceMerge(1);
                }

                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertEquals("force-merged to one segment", 1, reader.leaves().size());
                    final LeafReader leaf = reader.leaves().get(0).reader();
                    assertEquals("no null slots", 0L, columnOf(leaf).numNullSlots());
                    assertRawValues(expectedRaw(values, deleted), readBlobs(leaf, FIELD));
                }
            }
        }
    }

    /**
     * A single-valued merge whose inputs are not all our own columns, so the foreign segment's blobs are read as the bare
     * values they are rather than split as payloads.
     */
    public void testSingleValuedMergeWithAForeignSegment() throws IOException {
        final int numDocs = 200;
        final String[] values = new String[numDocs];
        for (int d = 0; d < numDocs; d++) {
            values[d] = switch (d % 4) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "nginx";
                default -> "term-" + (d % 9);
            };
        }
        final FieldType type = columnarBinaryFieldType();
        try (Directory foreign = newDirectory(); Directory dir = newDirectory()) {
            try (
                IndexWriter writer = new IndexWriter(foreign, new IndexWriterConfig().setCodec(ColumnarTestUtils.singleValuedStringCodec()))
            ) {
                for (int d = 0; d < numDocs / 2; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                    if (values[d] != null) {
                        doc.add(new Field(FIELD, new BytesRef(values[d]), type));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }

            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(ColumnarTestUtils.singleValuedStringCodec())
                .setMergePolicy(new LogDocMergePolicy());
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int d = numDocs / 2; d < numDocs; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                    if (values[d] != null) {
                        doc.add(new Field(FIELD, new BytesRef(values[d]), type));
                    }
                    writer.addDocument(doc);
                }
                writer.commit();
                try (DirectoryReader source = ColumnarTestUtils.hideTheColumn(DirectoryReader.open(foreign))) {
                    final List<CodecReader> readers = new ArrayList<>();
                    for (var leaf : source.leaves()) {
                        readers.add(SlowCodecReaderWrapper.wrap(leaf.reader()));
                    }
                    writer.addIndexes(readers.toArray(new CodecReader[0]));
                }
                writer.forceMerge(1);
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals("force-merged to one segment", 1, reader.leaves().size());
                final LeafReader leaf = reader.leaves().get(0).reader();
                // addIndexes appends, so the foreign half lands after the half written here.
                final List<String> expected = new ArrayList<>();
                for (int d = numDocs / 2; d < numDocs; d++) {
                    if (values[d] != null) {
                        expected.add(values[d]);
                    }
                }
                for (int d = 0; d < numDocs / 2; d++) {
                    if (values[d] != null) {
                        expected.add(values[d]);
                    }
                }
                assertRawValues(expected, readBlobs(leaf, FIELD));
            }
        }
    }

    public void testSingleValuedAndPayloadFieldsShareSegmentsThroughFlushAndMerge() throws IOException {
        final String singleValuedField = "single";
        final StringColumnOptionsSelector selector = (fieldName, type) -> fieldName.equals(singleValuedField)
            ? StringColumnOptions.DEFAULT.withSingleValued(true)
            : StringColumnOptions.DEFAULT;
        final boolean nulls = randomBoolean();
        final Codec codec = columnarCodec(
            new ColumNARDocValuesFormat(
                (fieldName, type) -> NumericPipeline::defaultPipeline,
                field -> ColumnarFieldType.STRING,
                ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
                selector,
                ColumnarTestUtils.writeVersionFor(nulls)
            )
        );
        final int numDocs = between(200, 2000);
        final String[] single = new String[numDocs];
        final String[][] payloads = new String[numDocs][];
        for (int d = 0; d < numDocs; d++) {
            single[d] = randomBoolean() ? randomFrom("nginx", "apache", "") : randomAlphaOfLength(between(1, 12));
            payloads[d] = new String[between(1, 3)];
            for (int slot = 0; slot < payloads[d].length; slot++) {
                payloads[d][slot] = nulls && rarely() ? null : randomFrom("GET", "POST", "") + slot;
            }
        }
        final FieldType type = columnarBinaryFieldType();
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codec).setMergePolicy(new LogDocMergePolicy());
            final int batch = Math.max(1, numDocs / between(2, 6));
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int d = 0; d < numDocs; d++) {
                    final Document doc = new Document();
                    doc.add(new Field(singleValuedField, new BytesRef(single[d]), type));
                    doc.add(new Field(FIELD, encode(payloads[d]), type));
                    writer.addDocument(doc);
                    if ((d + 1) % batch == 0) {
                        writer.commit();
                    }
                }
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    assertThat("segments to merge", reader.leaves().size(), greaterThan(1));
                    final List<BytesRef> singleBlobs = new ArrayList<>();
                    final List<BytesRef> payloadBlobs = new ArrayList<>();
                    for (LeafReaderContext leaf : reader.leaves()) {
                        singleBlobs.addAll(readBlobs(leaf.reader(), singleValuedField));
                        payloadBlobs.addAll(readBlobs(leaf.reader(), FIELD));
                    }
                    assertRawValues(Arrays.asList(single), singleBlobs);
                    assertSlots(expected(payloads, new boolean[numDocs]), payloadBlobs);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals("force-merged to one segment", 1, reader.leaves().size());
                final LeafReader leaf = reader.leaves().get(0).reader();
                assertRawValues(Arrays.asList(single), readBlobs(leaf, singleValuedField));
                assertSlots(expected(payloads, new boolean[numDocs]), readBlobs(leaf, FIELD));
            }
        }
    }

    public void testMembershipFiltersSurviveFlushAndMerge() throws IOException {
        assertMembershipFiltersRoundTrip(DictionaryPolicy.NONE, FormatVersion.CURRENT, true);
    }

    public void testFiltersOfEscapedValuesSurviveFlushAndMerge() throws IOException {
        assertMembershipFiltersRoundTrip(new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE), FormatVersion.CURRENT, true);
    }

    public void testAnOlderFormatVersionWritesNoFilters() throws IOException {
        final DictionaryPolicy policy = randomBoolean() ? DictionaryPolicy.NONE : new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE);
        assertMembershipFiltersRoundTrip(policy, randomFrom(FormatVersion.BASELINE, FormatVersion.VERSION_SKIP_INDEX_PLAIN), false);
    }

    private void assertMembershipFiltersRoundTrip(DictionaryPolicy dictionaryPolicy, FormatVersion writeVersion, boolean expectFilters)
        throws IOException {
        final StringColumnOptions.Sizes defaults = StringColumnOptions.DEFAULT_SIZES;
        final StringColumnOptions.Sizes sizes = new StringColumnOptions.Sizes(
            defaults.valuesPerBlock(),
            new ChunkBounds(between(512, 4096), between(32, 256)),
            defaults.escapeChunks(),
            defaults.packedOrdinalBlockSize(),
            defaults.compressedOrdinalBlockSize(),
            defaults.escapeRankBlockSize(),
            defaults.slotCountsBlockSize(),
            defaults.lengthBlockSize()
        );
        final StringColumnOptions options = StringColumnOptions.DEFAULT.withPolicies(dictionaryPolicy, SummaryPolicy.NONE)
            .withSizes(sizes)
            .withMembershipFilter(between(4, 32));
        final Codec codec = columnarCodec(
            new ColumNARDocValuesFormat(
                (fieldName, type) -> NumericPipeline::defaultPipeline,
                field -> ColumnarFieldType.STRING,
                ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
                (fieldName, type) -> options,
                writeVersion
            )
        );
        final int numDocs = between(500, 3000);
        final String[][] values = new String[numDocs][];
        for (int d = 0; d < numDocs; d++) {
            values[d] = switch (between(0, 4)) {
                case 0 -> new String[] { "v" + randomIntBetween(0, 50), "w" + d };
                case 1 -> new String[] { "v" + randomIntBetween(0, 50) };
                default -> new String[] { "u-" + d + "-" + randomAlphaOfLength(between(1, 12)) };
            };
        }
        final boolean[] deleted = new boolean[numDocs];
        final FieldType type = columnarBinaryFieldType();
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codec).setMergePolicy(new LogDocMergePolicy());
            // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
            // forceMerge may pack .cfs under Lucene's 64MB default; need a 0-byte CompoundFormat cutoff
            iwc.getCodec().compoundFormat().setShouldUseCompoundFile(false);
            final int batch = Math.max(1, numDocs / between(2, 6));
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int d = 0; d < numDocs; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                    doc.add(new Field(FIELD, encode(values[d]), type));
                    writer.addDocument(doc);
                    if ((d + 1) % batch == 0) {
                        writer.commit();
                    }
                }
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    int first = 0;
                    for (LeafReaderContext leaf : reader.leaves()) {
                        assertTermQueries(columnOf(leaf.reader()), values, new boolean[numDocs], first, leaf.reader().maxDoc());
                        first += leaf.reader().maxDoc();
                    }
                }
                if (randomBoolean()) {
                    for (int d = 0; d < numDocs; d++) {
                        if (random().nextInt(6) == 0) {
                            writer.deleteDocuments(new Term(ID, Integer.toString(d)));
                            deleted[d] = true;
                        }
                    }
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals("force-merged to one segment", 1, reader.leaves().size());
                final LeafReader leaf = reader.leaves().get(0).reader();
                assertTermQueries(columnOf(leaf), values, deleted, 0, leaf.maxDoc());
                long skipBytes = 0;
                for (String file : dir.listAll()) {
                    if (file.endsWith("." + ColumNARDocValuesFormat.SKIP_EXTENSION)) {
                        skipBytes += dir.fileLength(file);
                    }
                }
                // A header and a footer alone take well under a filter of 32 bytes and an entry header.
                if (expectFilters) {
                    assertThat("the merged column holds filters", skipBytes, greaterThan(100L));
                } else {
                    assertThat("a format that has none writes none", skipBytes, lessThan(100L));
                }
            }
        }
    }

    /** Checks terms present and absent against the documents {@code [first, first + maxDoc)} that survived. */
    private static void assertTermQueries(StringColumnReader column, String[][] values, boolean[] deleted, int first, int maxDoc)
        throws IOException {
        final List<Integer> survivors = new ArrayList<>();
        for (int d = first; survivors.size() < maxDoc && d < values.length; d++) {
            if (deleted[d] == false) {
                survivors.add(d);
            }
        }
        assertEquals(maxDoc, survivors.size());
        final List<String> terms = new ArrayList<>(List.of("absent", "u-0-nothing", "v-1"));
        for (int i = 0; i < 20; i++) {
            final String[] slots = values[randomFrom(survivors)];
            terms.add(randomFrom(Arrays.stream(slots).filter(Objects::nonNull).toList()));
        }
        for (String term : terms) {
            final List<Integer> expected = new ArrayList<>();
            for (int doc = 0; doc < survivors.size(); doc++) {
                if (Arrays.asList(values[survivors.get(doc)]).contains(term)) {
                    expected.add(doc);
                }
            }
            final DocIdSetIterator matches = column.matchTerm(new BytesRef(term));
            final List<Integer> actual = new ArrayList<>();
            for (int doc = matches.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = matches.nextDoc()) {
                actual.add(doc);
            }
            assertEquals("term [" + term + "]", expected, actual);
        }
    }

    public void testSegmentsOfOneFieldInBothFramingsMergeIntoEitherFraming() throws IOException {
        final int numDocs = between(200, 1500);
        final int split = between(1, numDocs - 1);
        final String[] values = randomValuesWithAValueOnEachSideOf(split, numDocs);
        for (boolean mergedSingleValued : new boolean[] { false, true }) {
            final boolean firstSingleValued = randomBoolean();
            try (Directory dir = newDirectory()) {
                writeSegment(dir, firstSingleValued, values, 0, split);
                writeSegment(dir, firstSingleValued == false, values, split, numDocs);
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertEquals("one segment a framing", 2, reader.leaves().size());
                    final List<String> firstHalf = Arrays.asList(values).subList(0, split);
                    final List<String> secondHalf = Arrays.asList(values).subList(split, numDocs);
                    assertSegmentValues(reader.leaves().get(0).reader(), firstSingleValued, firstHalf);
                    assertSegmentValues(reader.leaves().get(1).reader(), firstSingleValued == false, secondHalf);
                }
                final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codecFor(mergedSingleValued))
                    .setMergePolicy(new LogDocMergePolicy());
                try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                    writer.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertEquals("force-merged to one segment", 1, reader.leaves().size());
                    assertSegmentValues(reader.leaves().get(0).reader(), mergedSingleValued, Arrays.asList(values));
                }
            }
        }
    }

    public void testSegmentWithoutTheFieldMergesIntoEitherFraming() throws IOException {
        final int numEmpty = between(1, 200);
        final int numValued = between(1, 200);
        final int numDocs = numEmpty + numValued;
        for (boolean emptyFirst : new boolean[] { false, true }) {
            final int valuedFrom = emptyFirst ? numEmpty : 0;
            final int valuedTo = valuedFrom + numValued;
            final int split = emptyFirst ? numEmpty : numValued;
            final String[] values = new String[numDocs];
            for (int d = valuedFrom; d < valuedTo; d++) {
                values[d] = rarely() ? "rare-" + d : randomFrom("nginx", "apache", "kafka", "");
            }
            for (boolean valuedSingleValued : new boolean[] { false, true }) {
                for (boolean mergedSingleValued : new boolean[] { false, true }) {
                    try (Directory dir = newDirectory()) {
                        writeSegment(dir, valuedSingleValued, values, 0, split);
                        writeSegment(dir, valuedSingleValued, values, split, numDocs);
                        try (DirectoryReader reader = DirectoryReader.open(dir)) {
                            assertEquals("two segments", 2, reader.leaves().size());
                            assertSegmentValues(
                                reader.leaves().get(0).reader(),
                                valuedSingleValued,
                                Arrays.asList(values).subList(0, split)
                            );
                            assertSegmentValues(
                                reader.leaves().get(1).reader(),
                                valuedSingleValued,
                                Arrays.asList(values).subList(split, numDocs)
                            );
                        }
                        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codecFor(mergedSingleValued))
                            .setMergePolicy(new LogDocMergePolicy());
                        try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                            writer.forceMerge(1);
                        }
                        try (DirectoryReader reader = DirectoryReader.open(dir)) {
                            assertEquals("force-merged to one segment", 1, reader.leaves().size());
                            final LeafReader leaf = reader.leaves().get(0).reader();
                            assertEquals("every document survives", numDocs, leaf.maxDoc());
                            assertSegmentValues(leaf, mergedSingleValued, Arrays.asList(values));
                        }
                    }
                }
            }
        }
    }

    private static String[] randomValuesWithAValueOnEachSideOf(int split, int numDocs) {
        final String[] values = new String[numDocs];
        final int valuedBeforeSplit = between(0, split - 1);
        final int valuedAfterSplit = between(split, numDocs - 1);
        for (int d = 0; d < numDocs; d++) {
            if (d == valuedBeforeSplit || d == valuedAfterSplit || random().nextInt(10) != 0) {
                values[d] = rarely() ? "rare-" + d : randomFrom("nginx", "apache", "kafka", "");
            }
        }
        return values;
    }

    private static Codec codecFor(boolean singleValued) {
        return singleValued ? ColumnarTestUtils.singleValuedStringCodec() : stringCodec(false);
    }

    /** A string column codec in the version that can hold the data: the current one, unless it holds null slots. */
    private static Codec stringCodec(boolean nulls) {
        return columnarCodec(formatFor(field -> ColumnarFieldType.STRING, nulls));
    }

    private static boolean holdsNulls(String[][] values) {
        return Arrays.stream(values).anyMatch(slots -> slots != null && Arrays.stream(slots).anyMatch(Objects::isNull));
    }

    private static void writeSegment(Directory dir, boolean singleValued, String[] values, int from, int to) throws IOException {
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codecFor(singleValued)).setMergePolicy(new LogDocMergePolicy());
        try (IndexWriter writer = new IndexWriter(dir, iwc)) {
            for (int d = from; d < to; d++) {
                final Document doc = new Document();
                if (values[d] != null) {
                    final BytesRef blob = singleValued ? new BytesRef(values[d]) : encode(new String[] { values[d] });
                    doc.add(new Field(FIELD, blob, columnarBinaryFieldType()));
                }
                writer.addDocument(doc);
            }
            writer.commit();
        }
    }

    private static void assertSegmentValues(LeafReader leaf, boolean singleValued, List<String> values) throws IOException {
        final List<String> present = values.stream().filter(value -> value != null).toList();
        final List<BytesRef> blobs = readBlobs(leaf, FIELD);
        if (singleValued) {
            assertRawValues(present, blobs);
        } else {
            assertSlots(present.stream().map(List::of).toList(), blobs);
        }
    }

    /** The values of the documents that hold one and survived, in doc order; a null is a document without the field. */
    private static List<String> expectedRaw(String[] values, boolean[] deleted) {
        final List<String> expected = new ArrayList<>();
        for (int d = 0; d < values.length; d++) {
            if (deleted[d] == false && values[d] != null) {
                expected.add(values[d]);
            }
        }
        return expected;
    }

    /** Each blob is the document's value as it was written, with nothing framing it. */
    private static void assertRawValues(List<String> expected, List<BytesRef> blobs) {
        assertEquals("documents with a value", expected.size(), blobs.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals("document " + i, new BytesRef(expected.get(i)), blobs.get(i));
        }
    }

    /** The merged leaf's column, so a test can read what it recorded rather than what it holds. */
    private static StringColumnReader columnOf(LeafReader leaf) throws IOException {
        final BinaryDocValues values = leaf.getBinaryDocValues(FIELD);
        assertTrue("expected a columnar column, got " + values, values instanceof ColumnarStringBinaryDocValues);
        return ((ColumnarStringBinaryDocValues) values).reader();
    }

    private interface ValueGenerator {
        String[][] generate(int numDocs);
    }

    private void assertRoundTripAndMerge(ValueGenerator generator) throws IOException {
        for (int iter = 0; iter < 4; iter++) {
            final int numDocs = between(200, 3000);
            final String[][] values = generator.generate(numDocs);
            final boolean[] deleted = new boolean[numDocs];
            // Some runs delete nothing, so the merge also meets segments that give up every document they
            // hold — which is what lets it take their totals from what they recorded instead of counting.
            final boolean deleting = randomBoolean();
            final FieldType type = columnarBinaryFieldType();

            try (Directory dir = newDirectory()) {
                // LogDocMergePolicy merges adjacent segments, so the merged order stays insertion order and the
                // ordered check below also verifies per-document association.
                final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(stringCodec(holdsNulls(values)))
                    .setMergePolicy(new LogDocMergePolicy());
                final int batch = Math.max(1, numDocs / between(2, 6));
                try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                    for (int d = 0; d < numDocs; d++) {
                        final Document doc = new Document();
                        doc.add(new StringField(ID, Integer.toString(d), Field.Store.NO));
                        doc.add(new Field(FIELD, encode(values[d]), type));
                        writer.addDocument(doc);
                        if ((d + 1) % batch == 0) {
                            writer.commit(); // force a segment boundary so the merge has real work
                        }
                    }

                    // Read the values back before merging, so the per-segment ingest path is checked too.
                    try (DirectoryReader reader = DirectoryReader.open(writer)) {
                        final List<BytesRef> blobs = new ArrayList<>();
                        for (var leaf : reader.leaves()) {
                            blobs.addAll(readBlobs(leaf.reader(), FIELD));
                        }
                        assertSlots(expected(values, new boolean[numDocs]), blobs);
                    }

                    if (deleting) {
                        for (int d = 0; d < numDocs; d++) {
                            if (random().nextInt(6) == 0) {
                                writer.deleteDocuments(new Term(ID, Integer.toString(d)));
                                deleted[d] = true;
                            }
                        }
                    }
                    writer.forceMerge(1);
                }

                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertEquals("force-merged to one segment", 1, reader.leaves().size());
                    assertSlots(expected(values, deleted), readBlobs(reader.leaves().get(0).reader(), FIELD));
                }
            }
        }
    }

    private static List<List<String>> expected(String[][] values, boolean[] deleted) {
        final List<List<String>> expected = new ArrayList<>();
        for (int d = 0; d < values.length; d++) {
            if (deleted[d] == false) {
                expected.add(Arrays.asList(values[d]));
            }
        }
        return expected;
    }

    /** Every document's blob, in doc order. Decoding needs a slot count, which the caller supplies. */
    private static List<BytesRef> readBlobs(LeafReader leaf, String field) throws IOException {
        final BinaryDocValues dv = leaf.getBinaryDocValues(field);
        if (dv == null) {
            return List.of();
        }
        final List<BytesRef> blobs = new ArrayList<>();
        for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
            blobs.add(BytesRef.deepCopyOf(dv.binaryValue()));
        }
        return blobs;
    }

    /** Decodes each blob back into the slots it was built from. */
    private static void assertSlots(List<List<String>> expected, List<BytesRef> blobs) throws IOException {
        assertEquals("documents with a value", expected.size(), blobs.size());
        final StringBinaryPayload.Decoder decoder = new StringBinaryPayload.Decoder();
        for (int i = 0; i < expected.size(); i++) {
            final List<String> slots = new ArrayList<>();
            for (int slot = decoder.reset(blobs.get(i)); slot > 0; slot--) {
                final BytesRef value = decoder.next();
                slots.add(value == null ? null : value.utf8ToString());
            }
            assertEquals("document " + i, expected.get(i), slots);
        }
    }

    /** Through a builder of its own, deep-copied, so the payload owns its bytes once handed to the document. */
    private static BytesRef encode(String[] slots) {
        final List<BytesRef> refs = new ArrayList<>(slots.length);
        for (String slot : slots) {
            refs.add(slot == null ? null : new BytesRef(slot));
        }
        return BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(refs));
    }
}
