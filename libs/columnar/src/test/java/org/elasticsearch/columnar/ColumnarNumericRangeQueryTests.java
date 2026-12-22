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
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.search.FixedBitSetCollector;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;

/**
 * Drives {@link ColumnarNumericRangeQuery} through a real {@link IndexSearcher} over a ColumNAR-coded
 * index and checks the matches against a brute-force scan, over several data shapes, segment sizes and
 * selectivities. The numeric values are written as {@link NumericBinaryPayload} on a tagged binary
 * field — the library's real surface — so the query's vectorized, skipper-aware fast path is exercised.
 */
public class ColumnarNumericRangeQueryTests extends ESTestCase {

    private static final String FIELD = "value";
    private static final String TAG = "tag";
    private static final String RARE = "rare";

    public void testRangeQueryMatchesBruteForce() throws IOException {
        for (int iter = 0; iter < 12; iter++) {
            final int numDocs = randomFrom(50, 500, between(2000, 9000));
            final long[] values = new long[numDocs];
            if (randomBoolean()) {
                long base = randomLong() >> 20;
                for (int d = 0; d < numDocs; d++) {
                    base += between(0, 25);
                    values[d] = base;
                }
            } else {
                for (int d = 0; d < numDocs; d++) {
                    values[d] = between(0, 4000);
                }
            }

            try (Directory dir = newDirectory()) {
                indexColumnar(dir, values);
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    IndexSearcher searcher = newSearcher(reader);
                    for (int q = 0; q < 6; q++) {
                        final long lo;
                        final long hi;
                        switch (between(0, 2)) {
                            case 0 -> {
                                lo = Long.MIN_VALUE;
                                hi = Long.MAX_VALUE; // full domain
                            }
                            case 1 -> {
                                lo = Long.MAX_VALUE;
                                hi = Long.MIN_VALUE; // empty (lo > hi)
                            }
                            default -> {
                                long pivot = values[between(0, numDocs - 1)];
                                int half = between(0, 800);
                                lo = pivot - half;
                                hi = pivot + between(0, half + 1);
                            }
                        }

                        final FixedBitSet expected = new FixedBitSet(numDocs);
                        if (lo <= hi) {
                            for (int d = 0; d < numDocs; d++) {
                                if (values[d] >= lo && values[d] <= hi) {
                                    expected.set(d);
                                }
                            }
                        }

                        final Query query = new ColumnarNumericRangeQuery(FIELD, lo, hi);
                        final FixedBitSet actual = searcher.search(query, FixedBitSetCollector.createManager(reader.maxDoc()));
                        final String msg = "numDocs=" + numDocs + " [" + lo + "," + hi + "]";
                        assertEquals(msg, expected, actual);
                        assertEquals(msg + " count", expected.cardinality(), searcher.count(query));
                    }
                }
            }
        }
    }

    /**
     * The skip index lives in its own {@code .cns} file: a segment writes one of each file, and the
     * skip file grows with the number of documents in the column.
     */
    public void testSkipIndexLivesInItsOwnFile() throws IOException {
        final long[] small = new long[200];
        final long[] large = new long[5_000];
        for (int i = 0; i < small.length; i++) {
            small[i] = i;
        }
        for (int i = 0; i < large.length; i++) {
            large[i] = i;
        }

        try (Directory smallDir = newDirectory(); Directory largeDir = newDirectory()) {
            indexColumnar(smallDir, small, false);
            indexColumnar(largeDir, large, false);

            assertEquals("one metadata file per segment", 1, countFiles(smallDir, ".cnm"));
            assertEquals("one data file per segment", 1, countFiles(smallDir, ".cnd"));
            assertEquals("one skip-index file per segment", 1, countFiles(smallDir, ".cns"));

            final long smallSkip = totalSize(smallDir, ".cns");
            final long largeSkip = totalSize(largeDir, ".cns");
            assertTrue("the skip index must grow with the column, saw " + smallSkip + " then " + largeSkip, largeSkip > smallSkip);
        }
    }

    private static int countFiles(Directory dir, String extension) throws IOException {
        int count = 0;
        for (String file : dir.listAll()) {
            if (file.endsWith(extension)) {
                count++;
            }
        }
        return count;
    }

    private static long totalSize(Directory dir, String extension) throws IOException {
        long total = 0;
        for (String file : dir.listAll()) {
            if (file.endsWith(extension)) {
                total += dir.fileLength(file);
            }
        }
        return total;
    }

    /**
     * A document with several values matches if any one of them is in the range, whichever of them
     * it is and however many follow it, so the values are tested off the column and the test stops
     * at a match.
     *
     * <p>The segments are not merged and differ in shape, so each leaf chooses its own way to
     * answer: multi-valued, with and without documents that lack the field, single-valued
     * likewise, and one holding no value for the field at all. The ranges include the extremes of
     * {@code long} and an empty one. Each runs on its own and as a filter that a selective clause
     * leads, so the column is advanced past documents and tested only on the ones left.
     */
    public void testMultiValuedDocumentsMatchOnAnyValue() throws IOException {
        final List<long[][]> segments = new ArrayList<>();
        segments.add(randomDocs(between(50, 600), true, 0f));
        segments.add(randomDocs(between(50, 600), true, 0.5f));
        segments.add(randomDocs(between(50, 600), false, 0f));
        segments.add(randomDocs(between(50, 600), false, 0.5f));
        segments.add(randomDocs(between(10, 100), true, 1f));
        Collections.shuffle(segments, random());

        final List<long[]> docs = new ArrayList<>();
        segments.forEach(segment -> docs.addAll(Arrays.asList(segment)));
        final boolean[] tagged = new boolean[docs.size()];
        for (int d = 0; d < tagged.length; d++) {
            tagged[d] = rarely();
        }
        tagged[between(0, tagged.length - 1)] = true;

        try (Directory dir = newDirectory()) {
            indexSegments(dir, segments, tagged);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals("each segment stays a leaf of its own", segments.size(), reader.leaves().size());
                final IndexSearcher searcher = newSearcher(reader);
                for (long[] range : ranges(docs)) {
                    final long lo = range[0];
                    final long hi = range[1];
                    final FixedBitSet expected = new FixedBitSet(docs.size());
                    final FixedBitSet expectedFiltered = new FixedBitSet(docs.size());
                    for (int d = 0; d < docs.size(); d++) {
                        if (anyValueIn(docs.get(d), lo, hi)) {
                            expected.set(d);
                            if (tagged[d]) {
                                expectedFiltered.set(d);
                            }
                        }
                    }
                    final Query query = new ColumnarNumericRangeQuery(FIELD, lo, hi);
                    final String msg = "[" + lo + "," + hi + "]";
                    assertEquals(msg, expected, searcher.search(query, FixedBitSetCollector.createManager(reader.maxDoc())));
                    assertEquals(msg + " count", expected.cardinality(), searcher.count(query));

                    final Query filtered = new BooleanQuery.Builder().add(new TermQuery(new Term(TAG, RARE)), BooleanClause.Occur.FILTER)
                        .add(query, BooleanClause.Occur.FILTER)
                        .build();
                    assertEquals(
                        msg + " behind a selective clause",
                        expectedFiltered,
                        searcher.search(filtered, FixedBitSetCollector.createManager(reader.maxDoc()))
                    );
                }
            }
        }
    }

    private static boolean anyValueIn(long[] docValues, long lo, long hi) {
        if (docValues != null) {
            for (long value : docValues) {
                if (value >= lo && value <= hi) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * The ranges to try: random ones, a single value, each extreme, the whole domain and an empty
     * one.
     */
    private static List<long[]> ranges(List<long[]> docs) {
        final List<long[]> ranges = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            final long lo = between(0, 4000);
            ranges.add(new long[] { lo, lo + between(0, 300) });
        }
        final long[] some = randomFrom(docs.stream().filter(doc -> doc != null).toList());
        final long pinned = randomFrom(some[0], some[some.length - 1]);
        ranges.add(new long[] { pinned, pinned });
        ranges.add(new long[] { Long.MIN_VALUE, Long.MIN_VALUE });
        ranges.add(new long[] { Long.MAX_VALUE, Long.MAX_VALUE });
        ranges.add(new long[] { Long.MIN_VALUE, between(0, 4000) });
        ranges.add(new long[] { between(0, 4000), Long.MAX_VALUE });
        ranges.add(new long[] { Long.MIN_VALUE, Long.MAX_VALUE });
        ranges.add(new long[] { 5, 4 });
        return ranges;
    }

    /**
     * Values for {@code numDocs} documents, where a {@code null} entry is a document without the
     * field. A multi-valued document holds up to a dozen values and a single-valued one holds
     * exactly one.
     */
    private static long[][] randomDocs(int numDocs, boolean multiValued, float missing) {
        final long[][] docs = new long[numDocs][];
        for (int d = 0; d < numDocs; d++) {
            if (random().nextFloat() < missing) {
                continue;
            }
            docs[d] = new long[multiValued ? between(2, 12) : 1];
            for (int i = 0; i < docs[d].length; i++) {
                docs[d][i] = rarely() ? randomFrom(Long.MIN_VALUE, Long.MAX_VALUE) : between(0, 4000);
            }
        }
        return docs;
    }

    /**
     * Writes each of {@code segments} as a segment of its own, tagging the documents marked in
     * {@code tagged}.
     */
    private void indexSegments(Directory dir, List<long[][]> segments, boolean[] tagged) throws IOException {
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(columnarCodec(ColumnarFieldType.LONG))
            .setMergePolicy(NoMergePolicy.INSTANCE);
        final FieldType type = columnarBinaryFieldType();
        final BytesRefBuilder builder = new BytesRefBuilder();
        try (IndexWriter writer = new IndexWriter(dir, iwc)) {
            int global = 0;
            for (long[][] segment : segments) {
                for (long[] docValues : segment) {
                    final Document doc = new Document();
                    if (docValues != null) {
                        final BytesRef payload = BytesRef.deepCopyOf(NumericBinaryPayload.encode(docValues, docValues.length, builder));
                        doc.add(new Field(FIELD, payload, type));
                    }
                    if (tagged[global++]) {
                        doc.add(new StringField(TAG, RARE, Field.Store.NO));
                    }
                    writer.addDocument(doc);
                }
                writer.flush();
            }
        }
    }

    private void indexColumnar(Directory dir, long[] values) throws IOException {
        indexColumnar(dir, values, true);
    }

    private void indexColumnar(Directory dir, long[] values, boolean compoundFile) throws IOException {
        final Codec codec = columnarCodec(ColumnarFieldType.LONG);
        final FieldType type = columnarBinaryFieldType();
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codec).setUseCompoundFile(compoundFile);
        if (compoundFile == false) {
            // The per-file assertions need the codec's own files, not a packed .cfs.
            iwc.getMergePolicy().setNoCFSRatio(0.0);
        }
        final BytesRefBuilder builder = new BytesRefBuilder();
        try (IndexWriter writer = new IndexWriter(dir, iwc)) {
            for (long value : values) {
                final BytesRef payload = BytesRef.deepCopyOf(NumericBinaryPayload.encode(new long[] { value }, 1, builder));
                final Document doc = new Document();
                doc.add(new Field(FIELD, payload, type));
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
        }
    }
}
