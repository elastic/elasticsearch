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
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.indexed.ColumnarIndexedBinaryDocValues;
import org.elasticsearch.columnar.indexed.IndexedColumnReader;
import org.elasticsearch.columnar.indexed.IndexedColumnSource;
import org.elasticsearch.columnar.string.StringColumnSource;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.IntFunction;

import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.found;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodecForField;
import static org.elasticsearch.columnar.ColumnarTestUtils.slotsPayload;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

public class IndexedColumnTests extends ESTestCase {

    private static final String FIELD = "kw";
    private static final String[] FEW_TERMS = { "alpha", "alpine", "bravo", "charlie", "delta", "" };

    // ---- what is written is what is read, by value and by term

    public void testLowCardinality() throws IOException {
        assertFlushed(randomDocs(between(50, 1200), d -> FEW_TERMS[d % FEW_TERMS.length], FEW_TERMS.length));
    }

    public void testHighCardinality() throws IOException {
        assertFlushed(randomDocs(between(50, 1200), d -> "id-" + d, 100_000));
    }

    /** Terms held by more documents than a block of postings holds, so the doc lists span blocks. */
    public void testLongDocLists() throws IOException {
        assertFlushed(randomDocs(between(1500, 4000), d -> FEW_TERMS[d % 3], 3));
    }

    public void testUniqueTermsInTheOrderOfTheDocuments() throws IOException {
        assertFlushed(uniqueTerms(between(200, 1500), 1, "id-%06d"));
    }

    public void testUniqueTermsAStrideApartInTheDocuments() throws IOException {
        assertFlushed(uniqueTerms(1021, between(2, 1020), "id-%06d"));
    }

    public void testUniqueTermsInRandomOrder() throws IOException {
        final List<String[]> docs = uniqueTerms(between(200, 1500), 1, "id-%06d");
        Collections.shuffle(docs, random());
        assertFlushed(docs);
    }

    public void testUniqueTermsThatShareLongPrefixes() throws IOException {
        assertFlushed(uniqueTerms(between(200, 1500), 1, "a-long-shared-prefix-%06d"));
    }

    public void testUniqueTermsOfDifferentLengths() throws IOException {
        final List<String[]> docs = uniqueTerms(between(200, 1500), 1, "id-%06d");
        for (int d = 0; d < docs.size(); d++) {
            docs.get(d)[0] += "x".repeat(randomInt(3));
        }
        assertFlushed(docs);
    }

    public void testBinaryTerms() throws IOException {
        final byte[][] terms = new byte[20][];
        for (int i = 0; i < terms.length; i++) {
            terms[i] = randomByteArrayOfLength(between(0, 12));
        }
        final List<BytesRef[]> docs = new ArrayList<>();
        for (int d = 0; d < between(50, 300); d++) {
            final BytesRef[] slots = new BytesRef[between(1, 3)];
            for (int s = 0; s < slots.length; s++) {
                slots[s] = new BytesRef(terms[randomInt(terms.length - 1)]);
            }
            docs.add(slots);
        }
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)))) {
                for (BytesRef[] slots : docs) {
                    final Document doc = new Document();
                    doc.add(new Field(FIELD, slotsPayload(slots), columnarBinaryFieldType()));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final Map<BytesRef, TreeSet<Integer>> expected = new TreeMap<>();
                for (int d = 0; d < docs.size(); d++) {
                    for (BytesRef slot : docs.get(d)) {
                        expected.computeIfAbsent(slot, k -> new TreeSet<>()).add(d);
                    }
                }
                assertIndex(indexOf(reader.leaves().get(0).reader()), expected, docs.size());
            }
        }
    }

    public void testNoDocumentHasTheField() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)))) {
                for (int d = 0; d < 20; d++) {
                    final Document doc = new Document();
                    doc.add(new StringField("id", Integer.toString(d), Field.Store.NO));
                    writer.addDocument(doc);
                }
                // A segment with the field and one without it, merged.
                writer.flush();
                final Document doc = new Document();
                doc.add(new Field(FIELD, slotsPayload(new BytesRef("a")), columnarBinaryFieldType()));
                writer.addDocument(doc);
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexedColumnReader index = indexOf(reader.leaves().get(0).reader());
                assertEquals(1, index.numTerms());
                assertEquals(1, index.docCount());
            }
        }
    }

    public void testANullSlotCannotBeIndexed() throws IOException {
        try (Directory dir = newDirectory()) {
            final IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)));
            try {
                final Document doc = new Document();
                doc.add(new Field(FIELD, slotsPayload(new BytesRef("a"), null), columnarBinaryFieldType()));
                writer.addDocument(doc);
                Throwable cause = expectThrows(Exception.class, writer::commit);
                while (cause.getCause() != null) {
                    cause = cause.getCause();
                }
                assertThat(cause.getMessage(), containsString("null slot"));
            } finally {
                // The failed flush may have closed the writer already, which a rollback allows.
                writer.rollback();
            }
        }
    }

    // ---- merges

    /** Several flushed segments with deletions, merged into one: terms and doc lists are those of the survivors. */
    public void testMergeWithDeletions() throws IOException {
        final List<String[]> docs = randomDocs(between(200, 1500), d -> "t" + (d % 40), 40);
        final Set<Integer> deleted = new HashSet<>();
        for (int d = 0; d < docs.size(); d++) {
            // Whole terms disappear when every document of one is deleted, which the survivors' oracle also drops.
            if (randomInt(4) == 0 || (docs.get(d) != null && Arrays.asList(docs.get(d)).contains("t7") && randomBoolean())) {
                deleted.add(d);
            }
        }
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.INDEXED), docs, between(30, 200), deleted, true);
            final List<String[]> survivors = new ArrayList<>();
            for (int d = 0; d < docs.size(); d++) {
                if (deleted.contains(d) == false) {
                    survivors.add(docs.get(d));
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                assertLeaf(reader.leaves().get(0).reader(), survivors);
            }
        }
    }

    public void testMergeWithoutDeletions() throws IOException {
        final List<String[]> docs = randomDocs(between(200, 1500), d -> "t" + (d % 300), 300);
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.INDEXED), docs, between(30, 200), Set.of(), true);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                assertLeaf(reader.leaves().get(0).reader(), docs);
            }
        }
    }

    /** Merged documents in an order of their own, so a doc list of the merge is not the concatenation of its inputs'. */
    public void testMergeWithIndexSort() throws IOException {
        final List<String[]> docs = randomDocs(between(200, 1000), d -> "t" + (d % 25), 25);
        final List<Integer> order = new ArrayList<>();
        for (int d = 0; d < docs.size(); d++) {
            order.add(d);
        }
        Collections.shuffle(order, random());
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCodec(columnarCodecForField(FIELD, ColumnarFieldType.INDEXED))
                .setMergePolicy(new LogDocMergePolicy())
                .setIndexSort(new Sort(new SortField("order", SortField.Type.LONG)));
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int d = 0; d < docs.size(); d++) {
                    final Document doc = document(d, docs.get(d));
                    doc.add(new NumericDocValuesField("order", order.get(d)));
                    writer.addDocument(doc);
                    if (d % 97 == 96) {
                        writer.flush();
                    }
                }
                writer.forceMerge(1);
            }
            final List<String[]> sorted = new ArrayList<>(Collections.nCopies(docs.size(), null));
            for (int d = 0; d < docs.size(); d++) {
                sorted.set(order.get(d), docs.get(d));
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                assertLeaf(reader.leaves().get(0).reader(), sorted);
            }
        }
    }

    /** Segments that hold the field as a string column have no index to merge, so the merge builds one. */
    public void testMergeOfStringColumnsIsInverted() throws IOException {
        final List<String[]> first = randomDocs(between(50, 400), d -> "s" + (d % 30), 30);
        final List<String[]> second = randomDocs(between(50, 400), d -> "s" + (d % 50), 50);
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.STRING)))) {
                for (int d = 0; d < first.size(); d++) {
                    writer.addDocument(document(d, first.get(d)));
                }
                writer.flush();
            }
            // The field is indexed from here on: one segment is a string column, the other is indexed.
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)))) {
                for (int d = 0; d < second.size(); d++) {
                    writer.addDocument(document(first.size() + d, second.get(d)));
                }
                writer.flush();
                writer.forceMerge(1);
            }
            final List<String[]> all = new ArrayList<>(first);
            all.addAll(second);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                assertLeaf(reader.leaves().get(0).reader(), all);
            }
        }
    }

    /** An indexed column is a string column to everything that merges one. */
    public void testMergeIntoAStringColumn() throws IOException {
        final List<String[]> docs = randomDocs(between(50, 400), d -> "s" + (d % 30), 30);
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)))) {
                for (int d = 0; d < docs.size(); d++) {
                    writer.addDocument(document(d, docs.get(d)));
                    if (d % 60 == 59) {
                        writer.flush();
                    }
                }
                writer.flush();
            }
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.STRING)))) {
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().get(0).reader();
                final BinaryDocValues values = leaf.getBinaryDocValues(FIELD);
                assertThat(values, instanceOf(StringColumnSource.class));
                assertThat(values, not(instanceOf(IndexedColumnSource.class)));
                assertValues(values, docs);
            }
        }
    }

    // ---- the term query

    public void testTermQuery() throws IOException {
        final List<String[]> docs = randomDocs(between(200, 1500), d -> "t" + (d % 60), 60);
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.INDEXED), docs, between(50, 300), Set.of(), false);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertTermQueries(new IndexSearcher(reader), docs, Set.of());
            }
        }
    }

    /** With deleted documents the segment's counts no longer say what a search would find. */
    public void testTermQueryWithDeletions() throws IOException {
        final List<String[]> docs = randomDocs(between(200, 1500), d -> "t" + (d % 60), 60);
        final Set<Integer> deleted = new HashSet<>();
        for (int d = 0; d < docs.size(); d++) {
            if (randomInt(3) == 0) {
                deleted.add(d);
            }
        }
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.INDEXED), docs, between(50, 300), deleted, false);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertTermQueries(new IndexSearcher(reader), docs, deleted);
            }
        }
    }

    /** A segment written before the field was indexed is a string column, which the same query matches by value. */
    public void testTermQueryOverAStringColumn() throws IOException {
        final List<String[]> docs = randomDocs(between(100, 600), d -> "t" + (d % 20), 20);
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.STRING), docs, between(50, 300), Set.of(), false);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertTermQueries(new IndexSearcher(reader), docs, Set.of());
            }
        }
    }

    public void testTermQueryEqualsAndToString() {
        final Query query = new ColumnarIndexedTermQuery(FIELD, new BytesRef("a"), false, ScanBudget.UNLIMITED);
        assertEquals(query, new ColumnarIndexedTermQuery(FIELD, new BytesRef("a"), false, ScanBudget.UNLIMITED));
        assertNotEquals(query, new ColumnarIndexedTermQuery(FIELD, new BytesRef("b"), false, ScanBudget.UNLIMITED));
        assertNotEquals(query, ColumnarStringTermQuery.term(FIELD, new BytesRef("a"), false, ScanBudget.UNLIMITED));
        assertEquals(FIELD + ":a", query.toString());
    }

    // ---- files

    public void testASegmentWithoutAnIndexedColumnHasNoTermsFile() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.STRING), randomDocs(100, d -> "t" + (d % 5), 5), 50, Set.of(), true);
            for (String file : dir.listAll()) {
                assertFalse(file, file.endsWith("." + ColumNARDocValuesFormat.TERMS_EXTENSION) || isPostings(file));
            }
        }
    }

    public void testASegmentWithAnIndexedColumnHasTheTermsAndPostingsFiles() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.INDEXED), randomDocs(100, d -> "t" + (d % 5), 5), 50, Set.of(), true);
            boolean terms = false;
            boolean postings = false;
            for (String file : dir.listAll()) {
                terms |= file.endsWith("." + ColumNARDocValuesFormat.TERMS_EXTENSION);
                postings |= isPostings(file);
            }
            assertTrue("terms file", terms);
            assertTrue("postings file", postings);
        }
    }

    public void testACorruptByteInTheTermsOrPostingsIsReported() throws IOException {
        try (Directory written = new ByteBuffersDirectory()) {
            index(written, columnarCodec(ColumnarFieldType.INDEXED), randomDocs(300, d -> "t" + (d % 7), 7), 100, Set.of(), true);
            final List<String> victims = new ArrayList<>();
            for (String file : written.listAll()) {
                if (file.endsWith("." + ColumNARDocValuesFormat.TERMS_EXTENSION) || isPostings(file)) {
                    victims.add(file);
                }
            }
            assertEquals(victims.toString(), 2, victims.size());
            for (String victim : victims) {
                try (Directory copy = new ByteBuffersDirectory()) {
                    for (String file : written.listAll()) {
                        copy.copyFrom(written, file, file, IOContext.DEFAULT);
                    }
                    flipAByte(copy, victim);
                    final Exception e = expectThrows(Exception.class, () -> {
                        try (DirectoryReader reader = DirectoryReader.open(copy)) {
                            for (LeafReaderContext leaf : reader.leaves()) {
                                ((CodecReader) leaf.reader()).checkIntegrity();
                            }
                        }
                    });
                    assertTrue(victim + " reported as " + e, e instanceof CorruptIndexException);
                }
            }
        }
    }

    public void testAProducerOfOneFieldHoldsOnlyThatField() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)))) {
                for (int d = 0; d < 100; d++) {
                    final Document doc = new Document();
                    doc.add(new Field("f1", slotsPayload(new BytesRef("a" + d % 7)), columnarBinaryFieldType()));
                    doc.add(new Field("f2", slotsPayload(new BytesRef("b" + d % 3)), columnarBinaryFieldType()));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final SegmentReader segment = (SegmentReader) reader.leaves().get(0).reader();
                final String suffix = ColumnarFormat.NAME
                    + "_"
                    + segment.getFieldInfos().fieldInfo("f1").getAttribute(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
                final FieldInfo f1 = segment.getFieldInfos().fieldInfo("f1");
                final FieldInfo f2 = segment.getFieldInfos().fieldInfo("f2");
                try (
                    DocValuesProducer producer = new ColumNARDocValuesFormat().fieldsProducer(
                        new SegmentReadState(
                            dir,
                            segment.getSegmentInfo().info,
                            new FieldInfos(new FieldInfo[] { f1 }),
                            IOContext.DEFAULT,
                            suffix
                        )
                    )
                ) {
                    final IndexedColumnReader index = ((IndexedColumnSource) producer.getBinary(f1)).indexed();
                    assertEquals(7, index.numTerms());
                    expectThrows(IllegalStateException.class, () -> producer.getBinary(f2));
                }
            }
        }
    }

    /** What each indexed field reports is its own: the ranges of the shared postings file do not overlap. */
    public void testDiskUsageOfSeveralIndexedFields() throws IOException {
        final String[] fields = { "f1", "f2", "f3" };
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, config(columnarCodec(ColumnarFieldType.INDEXED)))) {
                for (int d = 0; d < 2000; d++) {
                    final Document doc = new Document();
                    for (int f = 0; f < fields.length; f++) {
                        // Terms of more than one document, as a term of one is kept in the term states.
                        doc.add(new Field(fields[f], slotsPayload(new BytesRef("t" + (d % (5 + 30 * f)))), columnarBinaryFieldType()));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final SegmentReader segment = (SegmentReader) reader.leaves().get(0).reader();
                final String suffix = ColumnarFormat.NAME
                    + "_"
                    + segment.getFieldInfos().fieldInfo(fields[0]).getAttribute(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
                long postings = 0;
                try (
                    DocValuesProducer producer = new ColumNARDocValuesFormat().fieldsProducer(
                        new SegmentReadState(dir, segment.getSegmentInfo().info, segment.getFieldInfos(), IOContext.DEFAULT, suffix)
                    )
                ) {
                    assertThat(producer, instanceOf(DocValuesDiskUsage.class));
                    for (String name : fields) {
                        final Map<String, Long> components = new HashMap<>();
                        final FieldInfo info = segment.getFieldInfos().fieldInfo(name);
                        assertTrue(((DocValuesDiskUsage) producer).visitDiskUsage(info, new DocValuesDiskUsage.Visitor() {
                            @Override
                            public void docValuesData(String component, long bytes) {
                                components.merge(component, bytes, Long::sum);
                            }

                            @Override
                            public void docValuesMetadata(long bytes) {}

                            @Override
                            public void docValuesSkipperData(long bytes) {}
                        }));
                        assertThat(name, components.get("terms"), greaterThan(0L));
                        assertThat(name, components.get("postings"), greaterThan(0L));
                        postings += components.get("postings");
                    }
                }
                long docFile = -1;
                for (String file : dir.listAll()) {
                    if (isPostings(file)) {
                        docFile = dir.fileLength(file);
                    }
                }
                // What is left of the file is its header and footer, which belong to no field.
                assertThat(docFile - postings, greaterThan(0L));
                assertThat("the ranges overlap or leave out postings", docFile - postings, lessThan(256L));
            }
        }
    }

    // ---- helpers

    /** A document's slots, or null for a document without the field. */
    private static List<String[]> randomDocs(int numDocs, IntFunction<String> term, int vocabulary) {
        final List<String[]> docs = new ArrayList<>(numDocs);
        for (int d = 0; d < numDocs; d++) {
            if (randomInt(9) == 0) {
                docs.add(null);
                continue;
            }
            final String[] slots = new String[randomInt(5) == 0 ? between(2, 5) : 1];
            for (int s = 0; s < slots.length; s++) {
                slots[s] = term.apply(randomInt(vocabulary - 1));
            }
            docs.add(slots);
        }
        return docs;
    }

    /** A document for each of {@code count} terms, {@code stride} apart in term order; the stride is bumped until it is a permutation. */
    private static List<String[]> uniqueTerms(int count, int stride, String format) {
        int step = stride % count;
        while (BigInteger.valueOf(step).gcd(BigInteger.valueOf(count)).intValue() != 1) {
            step++;
        }
        final List<String[]> docs = new ArrayList<>(count);
        for (int d = 0; d < count; d++) {
            docs.add(new String[] { String.format(Locale.ROOT, format, (int) ((long) d * step % count)) });
        }
        return docs;
    }

    private static IndexWriterConfig config(Codec codec) {
        return new IndexWriterConfig().setCodec(codec).setMergePolicy(new LogDocMergePolicy());
    }

    private static Document document(int id, String[] slots) {
        final Document doc = new Document();
        doc.add(new StringField("id", Integer.toString(id), Field.Store.NO));
        if (slots != null) {
            doc.add(
                new Field(FIELD, slotsPayload(Arrays.stream(slots).map(BytesRef::new).toArray(BytesRef[]::new)), columnarBinaryFieldType())
            );
        }
        return doc;
    }

    /** Writes {@code docs}, a segment every {@code flushEvery}, with {@code deleted} deleted, and merged to one if asked. */
    private static void index(Directory dir, Codec codec, List<String[]> docs, int flushEvery, Set<Integer> deleted, boolean merge)
        throws IOException {
        final IndexWriterConfig config = new IndexWriterConfig().setCodec(codec)
            .setMergePolicy(merge ? new LogDocMergePolicy() : NoMergePolicy.INSTANCE);
        try (IndexWriter writer = new IndexWriter(dir, config)) {
            for (int d = 0; d < docs.size(); d++) {
                writer.addDocument(document(d, docs.get(d)));
                if (d % flushEvery == flushEvery - 1) {
                    writer.flush();
                }
            }
            writer.flush();
            for (int d : deleted) {
                writer.deleteDocuments(new Term("id", Integer.toString(d)));
            }
            writer.commit();
            if (merge) {
                writer.forceMerge(1);
            }
        }
    }

    private static IndexedColumnReader indexOf(LeafReader leaf) throws IOException {
        final BinaryDocValues values = leaf.getBinaryDocValues(FIELD);
        assertThat(values, instanceOf(ColumnarIndexedBinaryDocValues.class));
        return ((IndexedColumnSource) values).indexed();
    }

    /** Flushed into segments of random size and not merged, so each segment is checked on its own. */
    private void assertFlushed(List<String[]> docs) throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, columnarCodec(ColumnarFieldType.INDEXED), docs, between(30, 400), Set.of(), false);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                for (LeafReaderContext leaf : reader.leaves()) {
                    assertLeaf(leaf.reader(), docs.subList(leaf.docBase, leaf.docBase + leaf.reader().maxDoc()));
                }
            }
        }
    }

    /** The segment holds exactly {@code docs}, in order, as values and as an index of them. */
    private static void assertLeaf(LeafReader leaf, List<String[]> docs) throws IOException {
        assertEquals(docs.size(), leaf.maxDoc());
        final Map<BytesRef, TreeSet<Integer>> expected = new TreeMap<>();
        int withField = 0;
        for (int d = 0; d < docs.size(); d++) {
            if (docs.get(d) != null) {
                withField++;
                for (String slot : docs.get(d)) {
                    expected.computeIfAbsent(new BytesRef(slot), k -> new TreeSet<>()).add(d);
                }
            }
        }
        if (withField == 0) {
            return;
        }
        assertIndex(indexOf(leaf), expected, withField);
        assertValues(leaf.getBinaryDocValues(FIELD), docs);
    }

    private static void assertIndex(IndexedColumnReader index, Map<BytesRef, TreeSet<Integer>> expected, int docCount) throws IOException {
        assertEquals(expected.size(), index.numTerms());
        assertEquals(docCount, index.docCount());
        long sumDocFreq = 0;
        int ord = 0;
        final BytesRef term = new BytesRef();
        PostingsEnum reuse = null;
        for (Map.Entry<BytesRef, TreeSet<Integer>> entry : expected.entrySet()) {
            assertEquals(entry.getKey(), index.term(ord, term));
            assertEquals(ord, index.ordinalOf(entry.getKey()));
            assertEquals(entry.getValue().size(), index.docFreq(ord));
            reuse = index.postings(ord, reuse);
            final List<Integer> docs = new ArrayList<>();
            for (int doc = reuse.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = reuse.nextDoc()) {
                docs.add(doc);
            }
            assertEquals("term " + entry.getKey(), new ArrayList<>(entry.getValue()), docs);
            sumDocFreq += docs.size();
            ord++;
        }
        assertEquals(sumDocFreq, index.sumDocFreq());
        // Out of order, as a query asks.
        final List<Map.Entry<BytesRef, TreeSet<Integer>>> entries = new ArrayList<>(expected.entrySet());
        for (int i = 0; i < Math.min(50, entries.size()); i++) {
            final int at = randomInt(entries.size() - 1);
            assertEquals(at, index.ordinalOf(entries.get(at).getKey()));
            assertEquals(entries.get(at).getValue().size(), index.docFreq(at));
            reuse = index.postings(at, reuse);
            assertEquals(entries.get(at).getValue().first().intValue(), reuse.nextDoc());
        }
        assertEquals(-1, index.ordinalOf(new BytesRef("\u00ff-no-such-term")));
        assertEquals(-1, index.ordinalOf(new BytesRef("a-no-such-term")));
        // The first term at or after a target, for present and absent targets.
        final List<BytesRef> sorted = new ArrayList<>(expected.keySet());
        for (int i = 0; i < Math.min(50, sorted.size()); i++) {
            final BytesRef present = sorted.get(randomInt(sorted.size() - 1));
            assertEquals(sorted.indexOf(present), index.ceilingOrdinal(present));
            final BytesRef target = randomBoolean()
                ? new BytesRef(Arrays.copyOf(BytesRef.deepCopyOf(present).bytes, present.length + 1))
                : new BytesRef(randomByteArrayOfLength(between(0, 4)));
            int expectedOrd = 0;
            while (expectedOrd < sorted.size() && sorted.get(expectedOrd).compareTo(target) < 0) {
                expectedOrd++;
            }
            assertEquals(expectedOrd, index.ceilingOrdinal(target));
        }
        final byte[] beyond = new byte[40];
        Arrays.fill(beyond, (byte) 0xff);
        assertEquals(sorted.size(), index.ceilingOrdinal(new BytesRef(beyond)));
    }

    private static void assertValues(BinaryDocValues values, List<String[]> docs) throws IOException {
        int doc = values.nextDoc();
        for (int d = 0; d < docs.size(); d++) {
            if (docs.get(d) == null) {
                continue;
            }
            assertEquals(d, doc);
            final BytesRef[] slots = Arrays.stream(docs.get(d)).map(BytesRef::new).toArray(BytesRef[]::new);
            assertEquals("doc " + d, slotsPayload(slots), values.binaryValue());
            doc = values.nextDoc();
        }
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, doc);
    }

    private void assertTermQueries(IndexSearcher searcher, List<String[]> docs, Set<Integer> deleted) throws IOException {
        final Set<String> terms = new TreeSet<>();
        for (String[] slots : docs) {
            if (slots != null) {
                terms.addAll(Arrays.asList(slots));
            }
        }
        terms.add("no-such-term");
        for (String term : terms) {
            final List<Integer> expected = new ArrayList<>();
            for (int d = 0; d < docs.size(); d++) {
                if (deleted.contains(d) == false && docs.get(d) != null && Arrays.asList(docs.get(d)).contains(term)) {
                    expected.add(d);
                }
            }
            final Query indexed = new ColumnarIndexedTermQuery(FIELD, new BytesRef(term), false, ScanBudget.UNLIMITED);
            assertEquals(term, expected, found(searcher, indexed));
            assertEquals(term, expected.size(), searcher.count(indexed));
            assertEquals(
                term,
                expected,
                found(searcher, ColumnarStringTermQuery.term(FIELD, new BytesRef(term), false, ScanBudget.UNLIMITED))
            );
        }
    }

    /** The doc lists of the indexed columns, apart from those of the postings of the fields the test indexes besides. */
    private static boolean isPostings(String file) {
        return file.contains(ColumnarFormat.NAME) && file.endsWith(".doc");
    }

    private static void flipAByte(Directory dir, String file) throws IOException {
        final byte[] bytes;
        try (IndexInput in = dir.openInput(file, IOContext.READONCE)) {
            bytes = new byte[(int) in.length()];
            in.readBytes(bytes, 0, bytes.length);
        }
        // The last bytes of the body: the header and the footer are checked by the open, not by the checksum.
        bytes[bytes.length - 17 - randomInt(7)] ^= (byte) (1 << randomInt(7));
        dir.deleteFile(file);
        try (IndexOutput out = dir.createOutput(file, IOContext.DEFAULT)) {
            out.writeBytes(bytes, 0, bytes.length);
        }
    }
}
