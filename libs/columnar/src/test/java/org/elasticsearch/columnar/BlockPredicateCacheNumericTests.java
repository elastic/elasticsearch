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
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericColumnSource;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.columnar.predicatecache.BlockStates;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.found;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarBinaryFieldType;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.elasticsearch.columnar.ColumnarTestUtils.hideTheColumn;

/**
 * The block predicate cache over a numeric column, checked against brute force over every value of every document. A
 * numeric range query returns the column's own two-phase iterator, which has every document with a value as a candidate
 * and reads the value in {@code matches}, so what is cached is what that read decides. Values come in the shapes that
 * decide how the blocks fall: runs, a trend, and noise, with documents that hold no value or several.
 */
public class BlockPredicateCacheNumericTests extends ESTestCase {

    private static final String FIELD = "value";

    /** What a document holds: no value at all ({@code null}), or one or more. */
    private record Docs(long[][] values) {
        int size() {
            return values.length;
        }
    }

    private enum Shape {
        /** Values in runs that stay inside or outside of a band, so blocks hold all of it or none. */
        RUNS,
        /** A rising trend with noise, which a skip index prunes and a block rarely holds all or none of. */
        TREND,
        /** Independent noise, so nearly every block holds a mixture. */
        NOISE
    }

    private static Docs docs(Shape shape, int count, boolean sparse, boolean multiValued, Random random) {
        final long[][] values = new long[count][];
        long walk = 0;
        int d = 0;
        while (d < count) {
            final int run = 20 + random.nextInt(2500);
            final boolean inBand = random.nextBoolean();
            for (int i = 0; i < run && d < count; i++, d++) {
                final long value = switch (shape) {
                    case RUNS -> inBand
                        ? 1000 + random.nextInt(100)
                        : (random.nextBoolean() ? random.nextInt(900) : 1200 + random.nextInt(900));
                    case TREND -> {
                        walk += random.nextInt(6);
                        yield walk;
                    }
                    case NOISE -> random.nextInt(2000);
                };
                if (sparse && random.nextInt(7) == 0) {
                    values[d] = null;
                } else if (multiValued && random.nextInt(4) == 0) {
                    values[d] = new long[] { value, value + random.nextInt(50), random.nextInt(2000) };
                } else {
                    values[d] = new long[] { value };
                }
            }
        }
        return new Docs(values);
    }

    private static List<Integer> expected(Docs docs, long lo, long hi) {
        final List<Integer> matching = new ArrayList<>();
        for (int d = 0; d < docs.size(); d++) {
            if (docs.values()[d] == null) {
                continue;
            }
            for (long value : docs.values()[d]) {
                if (value >= lo && value <= hi) {
                    matching.add(d);
                    break;
                }
            }
        }
        return matching;
    }

    private static void index(Directory dir, Docs docs) throws IOException {
        final Codec codec = columnarCodec(ColumnarFieldType.LONG);
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codec);
        final BytesRefBuilder builder = new BytesRefBuilder();
        try (IndexWriter writer = new IndexWriter(dir, iwc)) {
            for (long[] values : docs.values()) {
                final Document doc = new Document();
                if (values != null) {
                    doc.add(
                        new Field(
                            FIELD,
                            BytesRef.deepCopyOf(NumericBinaryPayload.encode(values, values.length, builder)),
                            columnarBinaryFieldType()
                        )
                    );
                }
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
        }
    }

    private static BlockPredicateCache cacheOf(DirectoryReader reader) throws IOException {
        final LeafReader leaf = reader.leaves().get(0).reader();
        return ((NumericColumnSource) leaf.getBinaryDocValues(FIELD)).predicateCache();
    }

    private static void assertDocs(String message, List<Integer> expected, List<Integer> actual) {
        if (expected.equals(actual)) {
            return;
        }
        int at = 0;
        while (at < expected.size() && at < actual.size() && expected.get(at).equals(actual.get(at))) {
            at++;
        }
        fail(
            message
                + ": expected "
                + expected.size()
                + " documents, found "
                + actual.size()
                + "; first difference at index "
                + at
                + " (expected "
                + (at < expected.size() ? expected.get(at) : "end")
                + ", found "
                + (at < actual.size() ? actual.get(at) : "end")
                + ")"
        );
    }

    /** The ranges asked of a shape: a point, bands that fall inside and across the runs, everything, and nothing. */
    private static long[][] ranges() {
        return new long[][] {
            { 1000, 1099 },
            { 1050, 1050 },
            { 0, 899 },
            { 900, 1199 },
            { 1200, 2100 },
            { 500, 1500 },
            { 300, 305 },
            { Long.MIN_VALUE, Long.MAX_VALUE },
            { Long.MAX_VALUE, Long.MIN_VALUE },
            { 10_000, 12_000 } };
    }

    /** Every shape and layout, each query run several times against one cache, and every recorded state checked to be a fact. */
    public void testEveryShapeAndLayoutAgainstBruteForce() throws IOException {
        for (Shape shape : Shape.values()) {
            for (boolean sparse : new boolean[] { false, true }) {
                for (boolean multiValued : new boolean[] { false, true }) {
                    final Docs docs = docs(shape, between(9000, 20000), sparse, multiValued, new Random(randomLong()));
                    try (Directory dir = newDirectory()) {
                        index(dir, docs);
                        try (DirectoryReader reader = DirectoryReader.open(dir)) {
                            final IndexSearcher searcher = new IndexSearcher(reader);
                            searcher.setQueryCache(null);
                            final BlockPredicateCache cache = cacheOf(reader);
                            assertNotNull("the cache is on for a numeric column", cache);
                            for (int run = 0; run < 3; run++) {
                                for (long[] range : ranges()) {
                                    final String name = shape
                                        + " sparse="
                                        + sparse
                                        + " multi="
                                        + multiValued
                                        + " "
                                        + range[0]
                                        + ".."
                                        + range[1]
                                        + " run "
                                        + run;
                                    assertDocs(
                                        name,
                                        expected(docs, range[0], range[1]),
                                        found(searcher, new ColumnarNumericRangeQuery(FIELD, range[0], range[1]))
                                    );
                                }
                            }
                            for (long[] range : ranges()) {
                                assertStatesAreTrue(
                                    cache.states(new ColumnarNumericRangeQuery(FIELD, range[0], range[1])),
                                    docs,
                                    range[0],
                                    range[1]
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /** Whatever was recorded is a fact about the segment: no match in a none block, a match in every document of an all block. */
    private static void assertStatesAreTrue(BlockStates states, Docs docs, long lo, long hi) {
        final boolean[] matches = new boolean[docs.size()];
        for (int d : expected(docs, lo, hi)) {
            matches[d] = true;
        }
        for (int block = 0; block < states.blockCount(); block++) {
            final int from = block << states.shift();
            final int to = Math.min((block + 1) << states.shift(), docs.size());
            int count = 0;
            for (int d = from; d < to; d++) {
                count += matches[d] ? 1 : 0;
            }
            switch (states.get(block)) {
                case BlockStates.UNKNOWN -> {
                }
                case BlockStates.NONE -> assertEquals("block " + block + " is none", 0, count);
                case BlockStates.ALL -> assertEquals("block " + block + " is all", to - from, count);
                case BlockStates.MIXED -> assertTrue("block " + block + " is mixed", count > 0 && count < to - from);
                default -> throw new AssertionError();
            }
        }
    }

    /** Ranges that differ in either bound get separate entries, and equal ones share an entry. */
    public void testBoundsAreTheKey() throws IOException {
        final Docs docs = docs(Shape.RUNS, between(9000, 20000), false, false, new Random(randomLong()));
        // Two stretches laid down whatever the runs came out as: one inside the band the first range asks for and one far
        // outside it, so that there are blocks that hold all of a range and blocks that hold none of it.
        for (int d = 2000; d < 4000; d++) {
            docs.values()[d] = new long[] { 1000 + d % 100 };
        }
        for (int d = 6000; d < 8000; d++) {
            docs.values()[d] = new long[] { 5 };
        }
        try (Directory dir = newDirectory()) {
            index(dir, docs);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                final BlockPredicateCache cache = cacheOf(reader);
                for (int run = 0; run < 2; run++) {
                    for (long[] range : ranges()) {
                        assertDocs(
                            range[0] + ".." + range[1],
                            expected(docs, range[0], range[1]),
                            found(searcher, new ColumnarNumericRangeQuery(FIELD, range[0], range[1]))
                        );
                    }
                }
                // An empty range, with the lower bound above the upper, is answered with no scorer and so takes no entry.
                final int entries = ranges().length - 1;
                assertEquals("one entry for each distinct range", entries, cache.size());
                int none = 0;
                int all = 0;
                for (long[] range : ranges()) {
                    if (range[0] <= range[1]) {
                        final int[] histogram = cache.states(new ColumnarNumericRangeQuery(FIELD, range[0], range[1])).histogram();
                        none += histogram[BlockStates.NONE];
                        all += histogram[BlockStates.ALL];
                    }
                }
                assertTrue("runs of values leave blocks that match nothing", none > 0);
                assertTrue("and blocks that match everything", all > 0);
                // A bound moved by one is another query, with another answer.
                assertDocs("moved bound", expected(docs, 1000, 1098), found(searcher, new ColumnarNumericRangeQuery(FIELD, 1000, 1098)));
                assertDocs("moved bound", expected(docs, 1001, 1099), found(searcher, new ColumnarNumericRangeQuery(FIELD, 1001, 1099)));
                assertEquals(entries + 2, cache.size());
            }
        }
    }

    /** Ranges led by another range, so each is advanced over blocks it never reads, and run by several threads together. */
    public void testLedRangesAndConcurrentSearches() throws IOException {
        final Docs docs = docs(Shape.RUNS, between(9000, 20000), randomBoolean(), randomBoolean(), new Random(randomLong()));
        try (Directory dir = newDirectory()) {
            index(dir, docs);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                final long[][] ranges = ranges();
                final long[] seeds = new long[between(3, 8)];
                for (int i = 0; i < seeds.length; i++) {
                    seeds[i] = randomLong();
                }
                startInParallel(seeds.length, t -> {
                    final Random random = new Random(seeds[t]);
                    try {
                        for (int i = 0; i < 40; i++) {
                            final long[] one = ranges[random.nextInt(ranges.length)];
                            final long[] other = ranges[random.nextInt(ranges.length)];
                            final Query both = new BooleanQuery.Builder().add(
                                new ColumnarNumericRangeQuery(FIELD, one[0], one[1]),
                                BooleanClause.Occur.MUST
                            ).add(new ColumnarNumericRangeQuery(FIELD, other[0], other[1]), BooleanClause.Occur.FILTER).build();
                            final List<Integer> want = new ArrayList<>(expected(docs, one[0], one[1]));
                            want.retainAll(expected(docs, other[0], other[1]));
                            assertDocs(one[0] + ".." + one[1] + " and " + other[0] + ".." + other[1], want, found(searcher, both));
                        }
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                });
            }
        }
    }

    /** An overlay of layers is no column, so it takes no entry and is scanned a document at a time. */
    public void testOverlayTakesNoEntry() throws IOException {
        final Docs docs = docs(Shape.RUNS, between(9000, 20000), false, randomBoolean(), new Random(randomLong()));
        try (Directory dir = newDirectory()) {
            index(dir, docs);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final BlockPredicateCache cache = cacheOf(reader);
                final IndexSearcher overlay = new IndexSearcher(hideTheColumn(reader));
                overlay.setQueryCache(null);
                for (long[] range : ranges()) {
                    assertDocs(
                        range[0] + ".." + range[1],
                        expected(docs, range[0], range[1]),
                        found(overlay, new ColumnarNumericRangeQuery(FIELD, range[0], range[1]))
                    );
                }
                assertEquals(0, cache.size());
            }
        }
    }
}
